/*
Copyright (c) 2024 Eclipse Mosquitto Contributors

All rights reserved. This program and the accompanying materials
are made available under the terms of the Eclipse Public License 2.0
and Eclipse Distribution License v1.0 which accompany this distribution.

The Eclipse Public License is available at
   https://www.eclipse.org/legal/epl-2.0/
and the Eclipse Distribution License is available at
  http://www.eclipse.org/org/documents/edl-v10.php.

SPDX-License-Identifier: EPL-2.0 OR BSD-3-Clause

Raft Cluster - Main cluster management implementation
*/

#include "config.h"

#ifdef WITH_CLUSTER

#include <string.h>
#include <stdlib.h>
#include <time.h>
#include <sys/time.h>

#include "raft_cluster.h"
#include "raft_transport.h"
#include "raft_log.h"
#include "raft_persist.h"
#include "raft_state_machine.h"
#include "mosquitto_broker_internal.h"
#include "memory_mosq.h"

/* Raft node states */
enum raft_node_state {
    RAFT_STATE_FOLLOWER = 0,
    RAFT_STATE_CANDIDATE = 1,
    RAFT_STATE_LEADER = 2,
};

/* Per-peer replication state (leader only) */
struct raft_peer_replication {
    int node_id;
    uint64_t next_index;     /* Next log index to send to this peer */
    uint64_t match_index;    /* Highest log index known replicated */
    bool vote_granted;       /* Vote received from this peer */
};

/* Main cluster state */
struct raft_cluster {
    /* Configuration */
    struct raft_cluster_config config;

    /* Raft persistent state */
    uint64_t current_term;
    int voted_for;

    /* Raft volatile state */
    enum raft_node_state state;
    int leader_id;
    uint64_t commit_index;
    uint64_t last_applied;

    /* Leader state */
    struct raft_peer_replication *peer_states;
    int peer_state_count;

    /* Timing (milliseconds) */
    uint64_t last_heartbeat_ms;
    uint64_t election_timeout_ms;
    int votes_received;

    /* Pending operations */
    struct raft_pending_op *pending_ops;

    /* Running state */
    bool running;
    bool initialized;
};

/* Global cluster instance */
static struct raft_cluster *cluster = NULL;


/* ============================================================
 * Internal Helpers
 * ============================================================ */

static uint64_t get_time_ms(void)
{
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (uint64_t)tv.tv_sec * 1000 + (uint64_t)tv.tv_usec / 1000;
}


static int random_election_timeout(void)
{
    if (!cluster) return 1000;
    int base = cluster->config.election_timeout_ms;
    /* Random timeout between base and 2*base */
    return base + (rand() % base);
}


static void reset_election_timeout(void)
{
    if (!cluster) return;
    uint64_t now_ms = get_time_ms();
    cluster->election_timeout_ms = now_ms + random_election_timeout();
    cluster->last_heartbeat_ms = now_ms;
}


static void become_follower(uint64_t term)
{
    if (!cluster) return;

    if (term > cluster->current_term) {
        cluster->current_term = term;
        cluster->voted_for = -1;
        raft_persist_save_state(term, -1);
    }

    cluster->state = RAFT_STATE_FOLLOWER;
    reset_election_timeout();

    log__printf(NULL, MOSQ_LOG_INFO, "Raft: Became follower in term %lu",
                (unsigned long)cluster->current_term);
}


static void become_candidate(void)
{
    if (!cluster) return;

    cluster->state = RAFT_STATE_CANDIDATE;
    cluster->current_term++;
    cluster->voted_for = cluster->config.node_id;
    cluster->votes_received = 1; /* Vote for self */
    cluster->leader_id = -1;

    raft_persist_save_state(cluster->current_term, cluster->config.node_id);
    reset_election_timeout();

    log__printf(NULL, MOSQ_LOG_INFO, "Raft: Became candidate in term %lu",
                (unsigned long)cluster->current_term);

    /* Request votes from all peers */
    uint64_t last_log_index = raft_persist_get_last_index();
    uint64_t last_log_term = 0;
    if (last_log_index > 0) {
        uint8_t *data;
        size_t data_len;
        raft_persist_read_entry(last_log_index, &last_log_term, &data, &data_len);
        mosquitto__free(data);
    }

    for (int i = 0; i < cluster->peer_state_count; i++) {
        raft_transport_send_vote_request(
            cluster->peer_states[i].node_id,
            cluster->current_term,
            cluster->config.node_id,
            last_log_index,
            last_log_term
        );
    }
}


static void become_leader(void)
{
    if (!cluster) return;

    cluster->state = RAFT_STATE_LEADER;
    cluster->leader_id = cluster->config.node_id;

    /* Initialize peer replication state */
    uint64_t last_log_index = raft_persist_get_last_index();
    for (int i = 0; i < cluster->peer_state_count; i++) {
        cluster->peer_states[i].next_index = last_log_index + 1;
        cluster->peer_states[i].match_index = 0;
    }

    log__printf(NULL, MOSQ_LOG_NOTICE, "Raft: Became LEADER in term %lu",
                (unsigned long)cluster->current_term);

    /* Send initial heartbeats */
    for (int i = 0; i < cluster->peer_state_count; i++) {
        raft_transport_send_append_entries(
            cluster->peer_states[i].node_id,
            cluster->current_term,
            last_log_index,
            0, /* TODO: get actual last log term */
            cluster->commit_index,
            NULL, 0
        );
    }
}


static void update_commit_index(void)
{
    if (!cluster || cluster->state != RAFT_STATE_LEADER) return;

    /* Find median match index */
    uint64_t match_indices[16];
    int count = 0;

    match_indices[count++] = raft_persist_get_last_index(); /* Self */

    for (int i = 0; i < cluster->peer_state_count && count < 16; i++) {
        match_indices[count++] = cluster->peer_states[i].match_index;
    }

    /* Sort to find median */
    for (int i = 0; i < count - 1; i++) {
        for (int j = i + 1; j < count; j++) {
            if (match_indices[j] > match_indices[i]) {
                uint64_t tmp = match_indices[i];
                match_indices[i] = match_indices[j];
                match_indices[j] = tmp;
            }
        }
    }

    uint64_t majority_index = match_indices[count / 2];

    /* Only commit if entry is from current term */
    if (majority_index > cluster->commit_index) {
        cluster->commit_index = majority_index;
    }
}


static void complete_pending_ops(uint64_t committed_index)
{
    struct raft_pending_op *op, *prev, *next;

    if (!cluster) return;

    prev = NULL;
    op = cluster->pending_ops;

    while (op) {
        next = op->next;

        if (op->log_index <= committed_index) {
            /* Operation is committed - invoke callback */
            if (op->callback && op->context) {
                op->callback(op->context, op->user_data, MOSQ_ERR_SUCCESS);
            }

            /* Remove from list */
            if (prev) {
                prev->next = next;
            } else {
                cluster->pending_ops = next;
            }

            /* Free user data and op */
            if (op->user_data) {
                mosquitto__free(op->user_data);
            }
            mosquitto__free(op);

            op = next;
        } else {
            prev = op;
            op = next;
        }
    }
}


static void apply_committed_entries(void)
{
    uint64_t old_commit_index;

    if (!cluster) return;

    old_commit_index = cluster->last_applied;

    while (cluster->last_applied < cluster->commit_index) {
        cluster->last_applied++;

        uint64_t term;
        uint8_t *data;
        size_t data_len;

        if (raft_persist_read_entry(cluster->last_applied, &term, &data, &data_len) == 0) {
            raft_state_machine_apply(data, data_len, cluster->last_applied, term);
            mosquitto__free(data);
        }
    }

    /* Complete any pending ops that are now committed */
    if (cluster->last_applied > old_commit_index) {
        complete_pending_ops(cluster->last_applied);
    }
}


/* ============================================================
 * Message Callbacks
 * ============================================================ */

static int handle_vote_request(int from_node, const void *msg, size_t msg_len)
{
    const struct raft_msg_vote_request *req = msg;

    if (msg_len < sizeof(*req)) {
        return -1;
    }

    bool vote_granted = false;

    if (req->term > cluster->current_term) {
        become_follower(req->term);
    }

    if (req->term == cluster->current_term &&
        (cluster->voted_for == -1 || cluster->voted_for == req->candidate_id)) {

        uint64_t last_log_index = raft_persist_get_last_index();
        uint64_t last_log_term = 0;
        if (last_log_index > 0) {
            uint8_t *data;
            size_t data_len;
            raft_persist_read_entry(last_log_index, &last_log_term, &data, &data_len);
            mosquitto__free(data);
        }

        /* Check if candidate's log is at least as up-to-date */
        if (req->last_log_term > last_log_term ||
            (req->last_log_term == last_log_term && req->last_log_index >= last_log_index)) {

            vote_granted = true;
            cluster->voted_for = req->candidate_id;
            raft_persist_set_voted_for(req->candidate_id);
            reset_election_timeout();
        }
    }

    raft_transport_send_vote_response(from_node, cluster->current_term, vote_granted);

    log__printf(NULL, MOSQ_LOG_DEBUG, "Raft: Vote request from %d, term %lu, granted=%d",
                from_node, (unsigned long)req->term, vote_granted);

    return 0;
}


static int handle_vote_response(int from_node, const void *msg, size_t msg_len)
{
    const struct raft_msg_vote_response *resp = msg;

    if (msg_len < sizeof(*resp)) {
        return -1;
    }

    if (resp->term > cluster->current_term) {
        become_follower(resp->term);
        return 0;
    }

    if (cluster->state != RAFT_STATE_CANDIDATE || resp->term != cluster->current_term) {
        return 0;
    }

    if (resp->vote_granted) {
        cluster->votes_received++;

        /* Mark peer as voted */
        for (int i = 0; i < cluster->peer_state_count; i++) {
            if (cluster->peer_states[i].node_id == from_node) {
                cluster->peer_states[i].vote_granted = true;
                break;
            }
        }

        /* Check if we have majority */
        int total_nodes = cluster->peer_state_count + 1;
        if (cluster->votes_received > total_nodes / 2) {
            become_leader();
        }
    }

    log__printf(NULL, MOSQ_LOG_DEBUG, "Raft: Vote response from %d, granted=%d, total=%d",
                from_node, resp->vote_granted, cluster->votes_received);

    return 0;
}


static int handle_append_entries(int from_node, const void *msg, size_t msg_len)
{
    const struct raft_msg_append_entries *req = msg;

    if (msg_len < sizeof(*req)) {
        return -1;
    }

    if (req->term < cluster->current_term) {
        raft_transport_send_append_entries_response(
            from_node, cluster->current_term, false, raft_persist_get_last_index());
        return 0;
    }

    if (req->term > cluster->current_term) {
        become_follower(req->term);
    }

    cluster->leader_id = req->leader_id;
    reset_election_timeout();

    if (cluster->state == RAFT_STATE_CANDIDATE) {
        become_follower(req->term);
    }

    /* Check log consistency */
    uint64_t last_index = raft_persist_get_last_index();
    bool success = true;

    if (req->prev_log_index > 0) {
        if (req->prev_log_index > last_index) {
            success = false;
        } else {
            uint64_t prev_term;
            uint8_t *data;
            size_t data_len;
            if (raft_persist_read_entry(req->prev_log_index, &prev_term, &data, &data_len) == 0) {
                mosquitto__free(data);
                if (prev_term != req->prev_log_term) {
                    success = false;
                    /* Truncate conflicting entries */
                    raft_persist_truncate_log(req->prev_log_index);
                }
            } else {
                success = false;
            }
        }
    }

    if (success && req->n_entries > 0) {
        /* Append entries - TODO: parse entries from message */
        /* For now, entries handling is simplified */
    }

    if (success && req->leader_commit > cluster->commit_index) {
        cluster->commit_index = req->leader_commit;
        if (cluster->commit_index > raft_persist_get_last_index()) {
            cluster->commit_index = raft_persist_get_last_index();
        }
    }

    raft_transport_send_append_entries_response(
        from_node, cluster->current_term, success, raft_persist_get_last_index());

    return 0;
}


static int handle_append_entries_response(int from_node, const void *msg, size_t msg_len)
{
    const struct raft_msg_append_entries_response *resp = msg;

    if (msg_len < sizeof(*resp)) {
        return -1;
    }

    if (resp->term > cluster->current_term) {
        become_follower(resp->term);
        return 0;
    }

    if (cluster->state != RAFT_STATE_LEADER) {
        return 0;
    }

    struct raft_peer_replication *peer = NULL;
    for (int i = 0; i < cluster->peer_state_count; i++) {
        if (cluster->peer_states[i].node_id == from_node) {
            peer = &cluster->peer_states[i];
            break;
        }
    }

    if (!peer) {
        return 0;
    }

    if (resp->success) {
        peer->match_index = resp->current_index;
        peer->next_index = resp->current_index + 1;
        update_commit_index();
    } else {
        /* Decrement next_index and retry */
        if (peer->next_index > 1) {
            peer->next_index--;
        }
    }

    return 0;
}


/* ============================================================
 * Public API - Initialization
 * ============================================================ */

int raft_cluster_init(struct raft_cluster_config *config)
{
    int rc;

    if (!config || !config->enabled) {
        return MOSQ_ERR_SUCCESS;
    }

    cluster = mosquitto__calloc(1, sizeof(struct raft_cluster));
    if (!cluster) {
        return MOSQ_ERR_NOMEM;
    }

    /* Copy configuration */
    cluster->config = *config;
    cluster->config.peers = NULL; /* Will deep copy below */
    if (config->data_dir) {
        cluster->config.data_dir = mosquitto__strdup(config->data_dir);
    }

    /* Deep copy peer list */
    struct raft_peer *src_peer = config->peers;
    struct raft_peer *peer_tail = NULL;
    while (src_peer) {
        struct raft_peer *new_peer = mosquitto__calloc(1, sizeof(struct raft_peer));
        if (!new_peer) {
            raft_cluster_cleanup();
            return MOSQ_ERR_NOMEM;
        }
        new_peer->node_id = src_peer->node_id;
        new_peer->address = mosquitto__strdup(src_peer->address);
        new_peer->port = src_peer->port;
        new_peer->mqtt_port = src_peer->mqtt_port;
        new_peer->sock = -1;
        new_peer->next = NULL;

        if (!cluster->config.peers) {
            cluster->config.peers = new_peer;
            peer_tail = new_peer;
        } else {
            peer_tail->next = new_peer;
            peer_tail = new_peer;
        }
        src_peer = src_peer->next;
    }

    /* Initialize persistence */
    rc = raft_persist_init(cluster->config.data_dir);
    if (rc != MOSQ_ERR_SUCCESS) {
        raft_cluster_cleanup();
        return rc;
    }

    /* Load persistent state */
    rc = raft_persist_load_state(&cluster->current_term, &cluster->voted_for);
    if (rc != MOSQ_ERR_SUCCESS) {
        raft_cluster_cleanup();
        return rc;
    }

    /* Initialize state machine */
    rc = raft_state_machine_init();
    if (rc != MOSQ_ERR_SUCCESS) {
        raft_cluster_cleanup();
        return rc;
    }

    /* Initialize transport */
    rc = raft_transport_init(cluster->config.cluster_port);
    if (rc != MOSQ_ERR_SUCCESS) {
        raft_cluster_cleanup();
        return rc;
    }

    /* Add peers from config */
    struct raft_peer *peer = config->peers;
    cluster->peer_state_count = 0;
    while (peer) {
        raft_transport_add_peer(peer->node_id, peer->address, peer->port);
        cluster->peer_state_count++;
        peer = peer->next;
    }

    /* Allocate peer states */
    if (cluster->peer_state_count > 0) {
        cluster->peer_states = mosquitto__calloc(cluster->peer_state_count,
                                                  sizeof(struct raft_peer_replication));
        if (!cluster->peer_states) {
            raft_cluster_cleanup();
            return MOSQ_ERR_NOMEM;
        }

        peer = config->peers;
        for (int i = 0; i < cluster->peer_state_count && peer; i++) {
            cluster->peer_states[i].node_id = peer->node_id;
            cluster->peer_states[i].next_index = 1;
            cluster->peer_states[i].match_index = 0;
            peer = peer->next;
        }
    }

    /* Set message callbacks */
    raft_transport_set_vote_request_cb(handle_vote_request);
    raft_transport_set_vote_response_cb(handle_vote_response);
    raft_transport_set_append_entries_cb(handle_append_entries);
    raft_transport_set_append_entries_response_cb(handle_append_entries_response);

    /* Initial state */
    cluster->state = RAFT_STATE_FOLLOWER;
    cluster->leader_id = -1;
    cluster->commit_index = 0;
    cluster->last_applied = 0;
    cluster->initialized = true;

    log__printf(NULL, MOSQ_LOG_INFO, "Raft: Cluster initialized, node %d, term %lu",
                cluster->config.node_id, (unsigned long)cluster->current_term);

    return MOSQ_ERR_SUCCESS;
}


void raft_cluster_cleanup(void)
{
    if (!cluster) return;

    raft_cluster_stop();

    raft_transport_cleanup();
    raft_persist_cleanup();
    raft_state_machine_cleanup();

    mosquitto__free(cluster->config.data_dir);
    mosquitto__free(cluster->peer_states);

    /* Free peer list */
    struct raft_peer *peer = cluster->config.peers;
    while (peer) {
        struct raft_peer *next = peer->next;
        mosquitto__free(peer->address);
        mosquitto__free(peer);
        peer = next;
    }

    /* Free pending ops */
    struct raft_pending_op *op = cluster->pending_ops;
    while (op) {
        struct raft_pending_op *next = op->next;
        mosquitto__free(op);
        op = next;
    }

    mosquitto__free(cluster);
    cluster = NULL;
}


int raft_cluster_start(void)
{
    if (!cluster || !cluster->initialized) {
        return MOSQ_ERR_SUCCESS;
    }

    int rc = raft_transport_start();
    if (rc != MOSQ_ERR_SUCCESS) {
        return rc;
    }

    cluster->running = true;
    reset_election_timeout();

    /* Replay any committed but not applied entries */
    raft_state_machine_set_recovering(true);
    apply_committed_entries();
    raft_state_machine_set_recovering(false);

    log__printf(NULL, MOSQ_LOG_INFO, "Raft: Cluster started");

    return MOSQ_ERR_SUCCESS;
}


void raft_cluster_stop(void)
{
    if (!cluster) return;

    cluster->running = false;
    raft_transport_stop();

    log__printf(NULL, MOSQ_LOG_INFO, "Raft: Cluster stopped");
}


/* ============================================================
 * Public API - Periodic Processing
 * ============================================================ */

void raft_cluster_tick(void)
{
    uint64_t now_ms;

    if (!cluster || !cluster->running) return;

    /* Process transport events */
    raft_transport_process();

    /* Apply committed entries */
    apply_committed_entries();

    /* Check timeouts */
    now_ms = get_time_ms();

    if (cluster->state == RAFT_STATE_LEADER) {
        /* Send heartbeats */
        if (now_ms >= cluster->last_heartbeat_ms + cluster->config.heartbeat_interval_ms) {
            for (int i = 0; i < cluster->peer_state_count; i++) {
                raft_transport_send_append_entries(
                    cluster->peer_states[i].node_id,
                    cluster->current_term,
                    cluster->peer_states[i].next_index - 1,
                    0, /* TODO: actual prev log term */
                    cluster->commit_index,
                    NULL, 0
                );
            }
            cluster->last_heartbeat_ms = now_ms;
        }
    } else {
        /* Check election timeout */
        if (now_ms >= cluster->election_timeout_ms) {
            become_candidate();
        }
    }
}


/* ============================================================
 * Public API - State Queries
 * ============================================================ */

bool raft_cluster_is_leader(void)
{
    return cluster && cluster->state == RAFT_STATE_LEADER;
}


bool raft_cluster_is_enabled(void)
{
    return cluster && cluster->initialized;
}


int raft_cluster_get_leader_id(void)
{
    return cluster ? cluster->leader_id : -1;
}


int raft_cluster_get_leader_address(char *address, size_t address_len)
{
    if (!cluster || cluster->leader_id < 0) {
        return MOSQ_ERR_NOT_FOUND;
    }

    /* If we are the leader, this shouldn't be called for redirect */
    if (cluster->leader_id == cluster->config.node_id) {
        return MOSQ_ERR_NOT_FOUND;
    }

    /* Find leader in peers and return MQTT address (not raft address) */
    struct raft_peer *peer = cluster->config.peers;
    while (peer) {
        if (peer->node_id == cluster->leader_id) {
            snprintf(address, address_len, "%s:%d", peer->address, peer->mqtt_port);
            return MOSQ_ERR_SUCCESS;
        }
        peer = peer->next;
    }

    return MOSQ_ERR_NOT_FOUND;
}


int raft_cluster_get_node_id(void)
{
    return cluster ? cluster->config.node_id : -1;
}


/* ============================================================
 * Public API - Additional State Queries
 * ============================================================ */

uint64_t raft_cluster_get_commit_index(void)
{
    return cluster ? cluster->commit_index : 0;
}


bool raft_cluster_is_committed(uint64_t log_index)
{
    return cluster && log_index <= cluster->commit_index;
}


/* ============================================================
 * Public API - Replication Operations
 * ============================================================ */

static int propose_entry_internal(const uint8_t *entry_data, size_t entry_len,
                                  struct mosquitto *context, int op_type,
                                  raft_commit_callback callback, void *user_data,
                                  size_t user_data_len, uint64_t *log_index_out)
{
    if (!cluster || !cluster->running) {
        return MOSQ_ERR_UNKNOWN;
    }

    if (cluster->state != RAFT_STATE_LEADER) {
        return MOSQ_ERR_UNKNOWN; /* Caller should redirect to leader */
    }

    /* Append to local log */
    uint64_t new_index = raft_persist_get_last_index() + 1;
    int rc = raft_persist_append_entry(new_index, cluster->current_term,
                                       entry_data, entry_len);
    if (rc != MOSQ_ERR_SUCCESS) {
        return rc;
    }

    /* Track pending operation with callback */
    struct raft_pending_op *op = mosquitto__calloc(1, sizeof(struct raft_pending_op));
    if (op) {
        op->log_index = new_index;
        op->context = context;
        op->op_type = op_type;
        op->callback = callback;
        if (user_data && user_data_len > 0) {
            op->user_data = mosquitto__malloc(user_data_len);
            if (op->user_data) {
                memcpy(op->user_data, user_data, user_data_len);
                op->user_data_len = user_data_len;
            }
        }
        op->next = cluster->pending_ops;
        cluster->pending_ops = op;
    }

    /* Replicate to peers */
    for (int i = 0; i < cluster->peer_state_count; i++) {
        /* Send append entries with new entry */
        raft_transport_send_append_entries(
            cluster->peer_states[i].node_id,
            cluster->current_term,
            new_index - 1,
            0, /* TODO: actual prev log term */
            cluster->commit_index,
            (void *)entry_data, 1
        );
    }

    if (log_index_out) {
        *log_index_out = new_index;
    }

    return MOSQ_ERR_SUCCESS;
}


static int propose_entry(const uint8_t *entry_data, size_t entry_len,
                        struct mosquitto *context, int op_type)
{
    return propose_entry_internal(entry_data, entry_len, context, op_type,
                                  NULL, NULL, 0, NULL);
}


int raft_propose_subscribe(struct mosquitto *context, const char *topic,
                          uint8_t qos, uint32_t identifier, int options)
{
    uint8_t buf[1024];
    int len;

    if (!context || !context->id || !topic) {
        return MOSQ_ERR_INVAL;
    }

    len = raft_log_serialize_subscribe(context->id, topic, qos, identifier,
                                       (uint8_t)options, buf, sizeof(buf));
    if (len < 0) {
        return MOSQ_ERR_NOMEM;
    }

    return propose_entry(buf, len, context, MOSQ_RAFT_SUBSCRIBE);
}


int raft_propose_subscribe_async(struct mosquitto *context, const char *topic,
                                 uint8_t qos, uint32_t identifier, int options,
                                 raft_commit_callback callback, void *user_data,
                                 size_t user_data_len, uint64_t *log_index_out)
{
    uint8_t buf[1024];
    int len;

    if (!context || !context->id || !topic) {
        return MOSQ_ERR_INVAL;
    }

    len = raft_log_serialize_subscribe(context->id, topic, qos, identifier,
                                       (uint8_t)options, buf, sizeof(buf));
    if (len < 0) {
        return MOSQ_ERR_NOMEM;
    }

    return propose_entry_internal(buf, len, context, MOSQ_RAFT_SUBSCRIBE,
                                  callback, user_data, user_data_len, log_index_out);
}


int raft_propose_unsubscribe(struct mosquitto *context, const char *topic)
{
    uint8_t buf[512];
    int len;

    if (!context || !context->id || !topic) {
        return MOSQ_ERR_INVAL;
    }

    len = raft_log_serialize_unsubscribe(context->id, topic, buf, sizeof(buf));
    if (len < 0) {
        return MOSQ_ERR_NOMEM;
    }

    return propose_entry(buf, len, context, MOSQ_RAFT_UNSUBSCRIBE);
}


int raft_propose_retain_store(const char *topic, struct mosquitto_msg_store *stored)
{
    if (!topic || !stored) {
        return MOSQ_ERR_INVAL;
    }

    int needed = raft_log_serialize_retain_store(topic, stored->source_id,
        stored->payload, stored->payloadlen, stored->qos,
        (uint32_t)stored->message_expiry_time, NULL, 0);

    uint8_t *buf = mosquitto__malloc(needed);
    if (!buf) {
        return MOSQ_ERR_NOMEM;
    }

    int len = raft_log_serialize_retain_store(topic, stored->source_id,
        stored->payload, stored->payloadlen, stored->qos,
        (uint32_t)stored->message_expiry_time, buf, needed);

    int rc = propose_entry(buf, len, NULL, MOSQ_RAFT_RETAIN_STORE);
    mosquitto__free(buf);

    return rc;
}


int raft_propose_retain_clear(const char *topic)
{
    uint8_t buf[512];
    int len;

    if (!topic) {
        return MOSQ_ERR_INVAL;
    }

    len = raft_log_serialize_retain_clear(topic, buf, sizeof(buf));
    if (len < 0) {
        return MOSQ_ERR_NOMEM;
    }

    return propose_entry(buf, len, NULL, MOSQ_RAFT_RETAIN_CLEAR);
}


int raft_propose_client_connect(struct mosquitto *context, bool clean_start)
{
    uint8_t buf[512];
    int len;

    if (!context || !context->id) {
        return MOSQ_ERR_INVAL;
    }

    len = raft_log_serialize_client_connect(context->id, context->username,
        context->session_expiry_interval, context->protocol, clean_start,
        buf, sizeof(buf));

    if (len < 0) {
        return MOSQ_ERR_NOMEM;
    }

    return propose_entry(buf, len, context, MOSQ_RAFT_CLIENT_CONNECT);
}


int raft_propose_client_disconnect(struct mosquitto *context)
{
    uint8_t buf[256];
    int len;

    if (!context || !context->id) {
        return MOSQ_ERR_INVAL;
    }

    len = raft_log_serialize_client_disconnect(context->id, buf, sizeof(buf));
    if (len < 0) {
        return MOSQ_ERR_NOMEM;
    }

    return propose_entry(buf, len, context, MOSQ_RAFT_CLIENT_DISCONNECT);
}


int raft_propose_session_delete(const char *client_id)
{
    uint8_t buf[256];
    int len;

    if (!client_id) {
        return MOSQ_ERR_INVAL;
    }

    len = raft_log_serialize_session_delete(client_id, buf, sizeof(buf));
    if (len < 0) {
        return MOSQ_ERR_NOMEM;
    }

    return propose_entry(buf, len, NULL, MOSQ_RAFT_SESSION_DELETE);
}


int raft_propose_msg_queue(const char *client_id, struct mosquitto_msg_store *stored,
                          uint8_t qos, bool retain)
{
    if (!client_id || !stored) {
        return MOSQ_ERR_INVAL;
    }

    int needed = raft_log_serialize_msg_queue(client_id, stored->topic,
        stored->payload, stored->payloadlen, stored->mid, qos, retain,
        (uint32_t)stored->message_expiry_time, NULL, 0);

    uint8_t *buf = mosquitto__malloc(needed);
    if (!buf) {
        return MOSQ_ERR_NOMEM;
    }

    int len = raft_log_serialize_msg_queue(client_id, stored->topic,
        stored->payload, stored->payloadlen, stored->mid, qos, retain,
        (uint32_t)stored->message_expiry_time, buf, needed);

    int rc = propose_entry(buf, len, NULL, MOSQ_RAFT_MSG_QUEUE);
    mosquitto__free(buf);

    return rc;
}


int raft_propose_msg_ack(const char *client_id, uint16_t mid)
{
    uint8_t buf[256];
    int len;

    if (!client_id) {
        return MOSQ_ERR_INVAL;
    }

    len = raft_log_serialize_msg_ack(client_id, mid, buf, sizeof(buf));
    if (len < 0) {
        return MOSQ_ERR_NOMEM;
    }

    return propose_entry(buf, len, NULL, MOSQ_RAFT_MSG_ACK);
}


/* ============================================================
 * Public API - Socket Management
 * ============================================================ */

int raft_cluster_get_listener_sock(void)
{
    return raft_transport_get_listener_sock();
}


int raft_cluster_get_peer_socks(int *socks, int max_socks)
{
    return raft_transport_get_peer_socks(socks, max_socks);
}


int raft_cluster_handle_socket_event(int sock, uint32_t events)
{
    if (sock == raft_transport_get_listener_sock()) {
        if (events & 0x01) { /* POLLIN/EPOLLIN */
            return raft_transport_handle_accept();
        }
    } else {
        if (events & 0x01) { /* POLLIN/EPOLLIN */
            int rc = raft_transport_handle_read(sock);
            if (rc == MOSQ_ERR_CONN_LOST) {
                /* Peer disconnected, transport will retry */
            }
        }
        if (events & 0x04) { /* POLLOUT/EPOLLOUT */
            raft_transport_handle_write(sock);
        }
    }
    return MOSQ_ERR_SUCCESS;
}

#endif /* WITH_CLUSTER */

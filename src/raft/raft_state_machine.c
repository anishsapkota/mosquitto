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

Raft State Machine - Apply committed entries to Mosquitto state
*/

#include "config.h"

#ifdef WITH_CLUSTER

#include <string.h>
#include <stdlib.h>
#include <utlist.h>

#include "raft_state_machine.h"
#include "raft_log.h"
#include "mosquitto_broker_internal.h"
#include "memory_mosq.h"
#include "will_mosq.h"
#include "uthash.h"

/* State machine context */
static struct raft_state_machine state_machine = {0};


/* ============================================================
 * Initialization
 * ============================================================ */

int raft_state_machine_init(void)
{
    state_machine.last_applied_index = 0;
    state_machine.last_applied_term = 0;
    state_machine.recovering = false;
    return MOSQ_ERR_SUCCESS;
}


void raft_state_machine_cleanup(void)
{
    /* Nothing to clean up for now */
}


void raft_state_machine_set_recovering(bool recovering)
{
    state_machine.recovering = recovering;
}


bool raft_state_machine_is_recovering(void)
{
    return state_machine.recovering;
}


uint64_t raft_state_machine_get_last_applied(void)
{
    return state_machine.last_applied_index;
}


/* ============================================================
 * Entry Application - Main Entry Point
 * ============================================================ */

int raft_state_machine_apply(const uint8_t *entry_data, size_t entry_len,
                             uint64_t log_index, uint64_t log_term)
{
    int rc = MOSQ_ERR_SUCCESS;
    int entry_type;

    if (!entry_data || entry_len == 0) {
        return MOSQ_ERR_INVAL;
    }

    entry_type = raft_log_get_entry_type(entry_data, entry_len);
    if (entry_type < 0) {
        log__printf(NULL, MOSQ_LOG_ERR, "Raft: Invalid entry type at index %lu",
                    (unsigned long)log_index);
        return MOSQ_ERR_INVAL;
    }

    switch (entry_type) {
        case MOSQ_RAFT_NOOP:
            /* No operation - used for leader commit */
            break;

        case MOSQ_RAFT_CLIENT_CONNECT: {
            char *client_id = NULL, *username = NULL;
            uint32_t session_expiry;
            uint8_t protocol;
            bool clean_start;

            rc = raft_log_deserialize_client_connect(entry_data, entry_len,
                &client_id, &username, &session_expiry, &protocol, &clean_start);
            if (rc == 0) {
                rc = raft_apply_client_connect(client_id, username, session_expiry,
                                               protocol, clean_start);
            }
            mosquitto__free(client_id);
            mosquitto__free(username);
            break;
        }

        case MOSQ_RAFT_CLIENT_DISCONNECT: {
            char *client_id = NULL;
            rc = raft_log_deserialize_client_disconnect(entry_data, entry_len, &client_id);
            if (rc == 0) {
                rc = raft_apply_client_disconnect(client_id);
            }
            mosquitto__free(client_id);
            break;
        }

        case MOSQ_RAFT_SESSION_DELETE: {
            char *client_id = NULL;
            rc = raft_log_deserialize_session_delete(entry_data, entry_len, &client_id);
            if (rc == 0) {
                rc = raft_apply_session_delete(client_id);
            }
            mosquitto__free(client_id);
            break;
        }

        case MOSQ_RAFT_SUBSCRIBE: {
            char *client_id = NULL, *topic = NULL;
            uint8_t qos, options;
            uint32_t identifier;

            rc = raft_log_deserialize_subscribe(entry_data, entry_len,
                &client_id, &topic, &qos, &identifier, &options);
            if (rc == 0) {
                rc = raft_apply_subscribe(client_id, topic, qos, identifier, options);
            }
            mosquitto__free(client_id);
            mosquitto__free(topic);
            break;
        }

        case MOSQ_RAFT_UNSUBSCRIBE: {
            char *client_id = NULL, *topic = NULL;
            rc = raft_log_deserialize_unsubscribe(entry_data, entry_len,
                &client_id, &topic);
            if (rc == 0) {
                rc = raft_apply_unsubscribe(client_id, topic);
            }
            mosquitto__free(client_id);
            mosquitto__free(topic);
            break;
        }

        case MOSQ_RAFT_RETAIN_STORE: {
            char *topic = NULL, *source_id = NULL;
            void *payload = NULL;
            uint32_t payloadlen, expiry_time;
            uint8_t qos;

            rc = raft_log_deserialize_retain_store(entry_data, entry_len,
                &topic, &source_id, &payload, &payloadlen, &qos, &expiry_time);
            if (rc == 0) {
                rc = raft_apply_retain_store(topic, source_id, payload, payloadlen,
                                            qos, expiry_time);
            }
            mosquitto__free(topic);
            mosquitto__free(source_id);
            mosquitto__free(payload);
            break;
        }

        case MOSQ_RAFT_RETAIN_CLEAR: {
            char *topic = NULL;
            rc = raft_log_deserialize_retain_clear(entry_data, entry_len, &topic);
            if (rc == 0) {
                rc = raft_apply_retain_clear(topic);
            }
            mosquitto__free(topic);
            break;
        }

        case MOSQ_RAFT_MSG_QUEUE: {
            char *client_id = NULL, *topic = NULL;
            void *payload = NULL;
            uint32_t payloadlen, expiry_time;
            uint16_t mid;
            uint8_t qos;
            bool retain;

            rc = raft_log_deserialize_msg_queue(entry_data, entry_len,
                &client_id, &topic, &payload, &payloadlen, &mid, &qos,
                &retain, &expiry_time);
            if (rc == 0) {
                rc = raft_apply_msg_queue(client_id, topic, payload, payloadlen,
                                         mid, qos, retain, expiry_time);
            }
            mosquitto__free(client_id);
            mosquitto__free(topic);
            mosquitto__free(payload);
            break;
        }

        case MOSQ_RAFT_MSG_ACK: {
            char *client_id = NULL;
            uint16_t mid;
            rc = raft_log_deserialize_msg_ack(entry_data, entry_len, &client_id, &mid);
            if (rc == 0) {
                rc = raft_apply_msg_ack(client_id, mid);
            }
            mosquitto__free(client_id);
            break;
        }

        case MOSQ_RAFT_WILL_SET: {
            char *client_id = NULL, *topic = NULL;
            void *payload = NULL;
            uint32_t payloadlen, will_delay, expiry;
            uint8_t qos;
            bool retain;

            rc = raft_log_deserialize_will_set(entry_data, entry_len,
                &client_id, &topic, &payload, &payloadlen, &qos, &retain,
                &will_delay, &expiry);
            if (rc == 0) {
                rc = raft_apply_will_set(client_id, topic, payload, payloadlen,
                                        qos, retain, will_delay, expiry);
            }
            mosquitto__free(client_id);
            mosquitto__free(topic);
            mosquitto__free(payload);
            break;
        }

        case MOSQ_RAFT_WILL_CLEAR: {
            char *client_id = NULL;
            rc = raft_log_deserialize_will_clear(entry_data, entry_len, &client_id);
            if (rc == 0) {
                rc = raft_apply_will_clear(client_id);
            }
            mosquitto__free(client_id);
            break;
        }

        case MOSQ_RAFT_INFLIGHT_ADD: {
            char *client_id = NULL, *topic = NULL;
            void *payload = NULL;
            uint32_t payloadlen, expiry;
            uint16_t mid;
            uint8_t qos, direction, state;
            bool retain;

            rc = raft_log_deserialize_inflight_add(entry_data, entry_len,
                &client_id, &topic, &payload, &payloadlen, &mid, &qos, &retain,
                &direction, &state, &expiry);
            if (rc == 0) {
                rc = raft_apply_inflight_add(client_id, topic, payload, payloadlen,
                                            mid, qos, retain, direction, state, expiry);
            }
            mosquitto__free(client_id);
            mosquitto__free(topic);
            mosquitto__free(payload);
            break;
        }

        case MOSQ_RAFT_INFLIGHT_UPDATE: {
            char *client_id = NULL;
            uint16_t mid;
            uint8_t direction, new_state;

            rc = raft_log_deserialize_inflight_update(entry_data, entry_len,
                &client_id, &mid, &direction, &new_state);
            if (rc == 0) {
                rc = raft_apply_inflight_update(client_id, mid, direction, new_state);
            }
            mosquitto__free(client_id);
            break;
        }

        case MOSQ_RAFT_INFLIGHT_DEL: {
            char *client_id = NULL;
            uint16_t mid;
            uint8_t direction;

            rc = raft_log_deserialize_inflight_del(entry_data, entry_len,
                &client_id, &mid, &direction);
            if (rc == 0) {
                rc = raft_apply_inflight_del(client_id, mid, direction);
            }
            mosquitto__free(client_id);
            break;
        }

        default:
            log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Unknown entry type %d at index %lu",
                        entry_type, (unsigned long)log_index);
            rc = MOSQ_ERR_INVAL;
            break;
    }

    if (rc == MOSQ_ERR_SUCCESS) {
        state_machine.last_applied_index = log_index;
        state_machine.last_applied_term = log_term;
    }

    return rc;
}


/* ============================================================
 * Individual Apply Functions
 * ============================================================ */

int raft_apply_client_connect(const char *client_id, const char *username,
                              uint32_t session_expiry, uint8_t protocol,
                              bool clean_start)
{
    struct mosquitto *context;

    if (!client_id) {
        return MOSQ_ERR_INVAL;
    }

    /* Find existing context */
    HASH_FIND(hh_id, db.contexts_by_id, client_id, strlen(client_id), context);

    if (context) {
        /* Update existing session */
        context->session_expiry_interval = session_expiry;
        if (clean_start) {
            sub__clean_session(context);
            db__messages_delete(context, false);
        }
    } else if (!clean_start && session_expiry > 0) {
        /* Create offline session placeholder for persistent sessions */
        context = context__init(INVALID_SOCKET);
        if (!context) {
            return MOSQ_ERR_NOMEM;
        }

        context->id = mosquitto__strdup(client_id);
        if (!context->id) {
            context__cleanup(context, true);
            return MOSQ_ERR_NOMEM;
        }

        if (username) {
            context->username = mosquitto__strdup(username);
        }

        context->protocol = protocol;
        context->session_expiry_interval = session_expiry;
        context->clean_start = false;

        context__add_to_by_id(context);
    }

    return MOSQ_ERR_SUCCESS;
}


int raft_apply_client_disconnect(const char *client_id)
{
    struct mosquitto *context;

    if (!client_id) {
        return MOSQ_ERR_INVAL;
    }

    HASH_FIND(hh_id, db.contexts_by_id, client_id, strlen(client_id), context);
    if (!context) {
        return MOSQ_ERR_SUCCESS; /* Already gone, that's fine */
    }

    /* Mark as offline but keep session if persistent */
    if (context->session_expiry_interval > 0) {
        /* Keep session data, just mark as disconnected */
        if (context->sock != INVALID_SOCKET) {
            /* Session state is already managed elsewhere during disconnect */
        }
    }

    return MOSQ_ERR_SUCCESS;
}


int raft_apply_session_delete(const char *client_id)
{
    struct mosquitto *context;

    if (!client_id) {
        return MOSQ_ERR_INVAL;
    }

    HASH_FIND(hh_id, db.contexts_by_id, client_id, strlen(client_id), context);
    if (!context) {
        return MOSQ_ERR_SUCCESS;
    }

    /* Only delete if no active connection */
    if (context->sock == INVALID_SOCKET) {
        sub__clean_session(context);
        db__messages_delete(context, true);
        context__remove_from_by_id(context);
        context__add_to_disused(context);
    }

    return MOSQ_ERR_SUCCESS;
}


int raft_apply_subscribe(const char *client_id, const char *topic,
                         uint8_t qos, uint32_t identifier, uint8_t options)
{
    struct mosquitto *context;
    int rc;

    if (!client_id || !topic) {
        return MOSQ_ERR_INVAL;
    }

    HASH_FIND(hh_id, db.contexts_by_id, client_id, strlen(client_id), context);
    if (!context) {
        /* Create placeholder context for offline session */
        context = context__init(INVALID_SOCKET);
        if (!context) {
            return MOSQ_ERR_NOMEM;
        }
        context->id = mosquitto__strdup(client_id);
        if (!context->id) {
            context__cleanup(context, true);
            return MOSQ_ERR_NOMEM;
        }
        context__add_to_by_id(context);
    }

    /* Add subscription */
    rc = sub__add(context, topic, qos, identifier, options);
    if (rc == MOSQ_ERR_SUB_EXISTS) {
        rc = MOSQ_ERR_SUCCESS; /* Existing subscription is fine */
    }

#ifdef WITH_PERSISTENCE
    if (rc == MOSQ_ERR_SUCCESS && !state_machine.recovering) {
        db.persistence_changes++;
    }
#endif

    return rc;
}


int raft_apply_unsubscribe(const char *client_id, const char *topic)
{
    struct mosquitto *context;
    uint8_t reason;

    if (!client_id || !topic) {
        return MOSQ_ERR_INVAL;
    }

    HASH_FIND(hh_id, db.contexts_by_id, client_id, strlen(client_id), context);
    if (!context) {
        return MOSQ_ERR_SUCCESS; /* No context, nothing to unsubscribe */
    }

    sub__remove(context, topic, &reason);

#ifdef WITH_PERSISTENCE
    if (!state_machine.recovering) {
        db.persistence_changes++;
    }
#endif

    return MOSQ_ERR_SUCCESS;
}


int raft_apply_retain_store(const char *topic, const char *source_id,
                            const void *payload, uint32_t payloadlen,
                            uint8_t qos, uint32_t expiry_time)
{
    struct mosquitto_msg_store *stored;
    char **split_topics = NULL;
    char *local_topic = NULL;
    int rc;

    if (!topic) {
        return MOSQ_ERR_INVAL;
    }

    /* Tokenize topic */
    rc = sub__topic_tokenise(topic, &local_topic, &split_topics, NULL);
    if (rc) {
        return rc;
    }

    /* Create message store entry */
    stored = mosquitto__calloc(1, sizeof(struct mosquitto_msg_store));
    if (!stored) {
        mosquitto__free(local_topic);
        mosquitto__free(split_topics);
        return MOSQ_ERR_NOMEM;
    }

    stored->topic = mosquitto__strdup(topic);
    if (!stored->topic) {
        mosquitto__free(stored);
        mosquitto__free(local_topic);
        mosquitto__free(split_topics);
        return MOSQ_ERR_NOMEM;
    }

    if (source_id) {
        stored->source_id = mosquitto__strdup(source_id);
    }

    if (payloadlen > 0 && payload) {
        stored->payload = mosquitto__malloc(payloadlen);
        if (!stored->payload) {
            mosquitto__free(stored->topic);
            mosquitto__free(stored->source_id);
            mosquitto__free(stored);
            mosquitto__free(local_topic);
            mosquitto__free(split_topics);
            return MOSQ_ERR_NOMEM;
        }
        memcpy(stored->payload, payload, payloadlen);
        stored->payloadlen = payloadlen;
    }

    stored->qos = qos;
    stored->retain = true;
    stored->message_expiry_time = expiry_time;

    /* Store the message */
    db__message_store(NULL, stored, 0, 0, mosq_mo_broker);

    /* Store as retained */
    rc = retain__store(topic, stored, split_topics);

    mosquitto__free(local_topic);
    mosquitto__free(split_topics);

    return rc;
}


int raft_apply_retain_clear(const char *topic)
{
    struct mosquitto_msg_store *stored;
    char **split_topics = NULL;
    char *local_topic = NULL;
    int rc;

    if (!topic) {
        return MOSQ_ERR_INVAL;
    }

    rc = sub__topic_tokenise(topic, &local_topic, &split_topics, NULL);
    if (rc) {
        return rc;
    }

    /* Create empty message to clear retained */
    stored = mosquitto__calloc(1, sizeof(struct mosquitto_msg_store));
    if (!stored) {
        mosquitto__free(local_topic);
        mosquitto__free(split_topics);
        return MOSQ_ERR_NOMEM;
    }

    stored->topic = mosquitto__strdup(topic);
    if (!stored->topic) {
        mosquitto__free(stored);
        mosquitto__free(local_topic);
        mosquitto__free(split_topics);
        return MOSQ_ERR_NOMEM;
    }

    stored->payloadlen = 0; /* Empty payload clears retained */
    stored->retain = true;

    db__message_store(NULL, stored, 0, 0, mosq_mo_broker);

    rc = retain__store(topic, stored, split_topics);

    mosquitto__free(local_topic);
    mosquitto__free(split_topics);

    return rc;
}


int raft_apply_msg_queue(const char *client_id, const char *topic,
                         const void *payload, uint32_t payloadlen,
                         uint16_t mid, uint8_t qos, bool retain,
                         uint32_t expiry_time)
{
    struct mosquitto *context;
    struct mosquitto_msg_store *stored;
    int rc;

    if (!client_id || !topic) {
        return MOSQ_ERR_INVAL;
    }

    HASH_FIND(hh_id, db.contexts_by_id, client_id, strlen(client_id), context);
    if (!context) {
        /* Create placeholder for offline session */
        context = context__init(INVALID_SOCKET);
        if (!context) {
            return MOSQ_ERR_NOMEM;
        }
        context->id = mosquitto__strdup(client_id);
        if (!context->id) {
            context__cleanup(context, true);
            return MOSQ_ERR_NOMEM;
        }
        context__add_to_by_id(context);
    }

    /* Create message store entry */
    stored = mosquitto__calloc(1, sizeof(struct mosquitto_msg_store));
    if (!stored) {
        return MOSQ_ERR_NOMEM;
    }

    stored->topic = mosquitto__strdup(topic);
    if (!stored->topic) {
        mosquitto__free(stored);
        return MOSQ_ERR_NOMEM;
    }

    if (payloadlen > 0 && payload) {
        stored->payload = mosquitto__malloc(payloadlen);
        if (!stored->payload) {
            mosquitto__free(stored->topic);
            mosquitto__free(stored);
            return MOSQ_ERR_NOMEM;
        }
        memcpy(stored->payload, payload, payloadlen);
        stored->payloadlen = payloadlen;
    }

    stored->qos = qos;
    stored->retain = retain;
    stored->message_expiry_time = expiry_time;

    db__message_store(NULL, stored, 0, 0, mosq_mo_broker);

    /* Queue message for client */
    rc = db__message_insert(context, mid, mosq_md_out, qos, retain, stored, NULL, false);

    return rc;
}


int raft_apply_msg_ack(const char *client_id, uint16_t mid)
{
    struct mosquitto *context;

    if (!client_id) {
        return MOSQ_ERR_INVAL;
    }

    HASH_FIND(hh_id, db.contexts_by_id, client_id, strlen(client_id), context);
    if (!context) {
        return MOSQ_ERR_SUCCESS;
    }

    /* Remove message from queue */
    db__message_delete_outgoing(context, mid, mosq_ms_queued, 0);

    return MOSQ_ERR_SUCCESS;
}


int raft_apply_will_set(const char *client_id, const char *topic,
                        const void *payload, uint32_t payloadlen,
                        uint8_t qos, bool retain,
                        uint32_t will_delay, uint32_t expiry)
{
    struct mosquitto *context;

    if (!client_id || !topic) {
        return MOSQ_ERR_INVAL;
    }

    HASH_FIND(hh_id, db.contexts_by_id, client_id, strlen(client_id), context);
    if (!context) {
        /* Create placeholder context for offline session with will */
        context = context__init(INVALID_SOCKET);
        if (!context) {
            return MOSQ_ERR_NOMEM;
        }
        context->id = mosquitto__strdup(client_id);
        if (!context->id) {
            context__cleanup(context, true);
            return MOSQ_ERR_NOMEM;
        }
        context__add_to_by_id(context);
    }

    /* Clear existing will if any */
    will__clear(context);

    /* Set new will message */
    int rc = will__set(context, topic, (int)payloadlen, payload, qos, retain, NULL);
    if (rc != MOSQ_ERR_SUCCESS) {
        return rc;
    }

    context->will_delay_interval = will_delay;
    if (context->will) {
        context->will->expiry_interval = expiry;
    }

    log__printf(NULL, MOSQ_LOG_DEBUG, "Raft: Will set for client %s on topic %s",
                client_id, topic);

    return MOSQ_ERR_SUCCESS;
}


int raft_apply_will_clear(const char *client_id)
{
    struct mosquitto *context;

    if (!client_id) {
        return MOSQ_ERR_INVAL;
    }

    HASH_FIND(hh_id, db.contexts_by_id, client_id, strlen(client_id), context);
    if (!context) {
        return MOSQ_ERR_SUCCESS; /* No context, nothing to clear */
    }

    will__clear(context);

    log__printf(NULL, MOSQ_LOG_DEBUG, "Raft: Will cleared for client %s", client_id);

    return MOSQ_ERR_SUCCESS;
}


int raft_apply_inflight_add(const char *client_id, const char *topic,
                            const void *payload, uint32_t payloadlen,
                            uint16_t mid, uint8_t qos, bool retain,
                            uint8_t direction, uint8_t state, uint32_t expiry)
{
    struct mosquitto *context;
    struct mosquitto_msg_store *stored;
    struct mosquitto_client_msg *msg;
    struct mosquitto_msg_data *msg_data;

    if (!client_id || !topic) {
        return MOSQ_ERR_INVAL;
    }

    HASH_FIND(hh_id, db.contexts_by_id, client_id, strlen(client_id), context);
    if (!context) {
        /* Create placeholder context for offline session */
        context = context__init(INVALID_SOCKET);
        if (!context) {
            return MOSQ_ERR_NOMEM;
        }
        context->id = mosquitto__strdup(client_id);
        if (!context->id) {
            context__cleanup(context, true);
            return MOSQ_ERR_NOMEM;
        }
        context__add_to_by_id(context);
    }

    /* Create message store entry */
    stored = mosquitto__calloc(1, sizeof(struct mosquitto_msg_store));
    if (!stored) {
        return MOSQ_ERR_NOMEM;
    }

    stored->topic = mosquitto__strdup(topic);
    if (!stored->topic) {
        mosquitto__free(stored);
        return MOSQ_ERR_NOMEM;
    }

    if (payloadlen > 0 && payload) {
        stored->payload = mosquitto__malloc(payloadlen);
        if (!stored->payload) {
            mosquitto__free(stored->topic);
            mosquitto__free(stored);
            return MOSQ_ERR_NOMEM;
        }
        memcpy(stored->payload, payload, payloadlen);
        stored->payloadlen = payloadlen;
    }

    stored->qos = qos;
    stored->retain = retain;
    stored->message_expiry_time = expiry;
    stored->mid = mid;

    db__message_store(NULL, stored, 0, 0, mosq_mo_broker);

    /* Create client message entry directly instead of using db__message_insert
     * because we need to set a specific state */
    msg = mosquitto__calloc(1, sizeof(struct mosquitto_client_msg));
    if (!msg) {
        db__msg_store_ref_dec(&stored);
        return MOSQ_ERR_NOMEM;
    }

    msg->store = stored;
    db__msg_store_ref_inc(stored);
    msg->mid = mid;
    msg->qos = qos;
    msg->retain = retain;
    msg->direction = (enum mosquitto_msg_direction)direction;
    msg->state = (enum mosquitto_msg_state)state;
    msg->timestamp = db.now_s;

    /* Add to appropriate list based on direction */
    if (direction == mosq_md_out) {
        msg_data = &context->msgs_out;
    } else {
        msg_data = &context->msgs_in;
    }

    DL_APPEND(msg_data->inflight, msg);
    msg_data->inflight_count++;
    msg_data->inflight_bytes += stored->payloadlen;

    log__printf(NULL, MOSQ_LOG_DEBUG, "Raft: Inflight add for client %s mid %d dir %d state %d",
                client_id, mid, direction, state);

    return MOSQ_ERR_SUCCESS;
}


int raft_apply_inflight_update(const char *client_id, uint16_t mid,
                               uint8_t direction, uint8_t new_state)
{
    struct mosquitto *context;
    struct mosquitto_client_msg *msg;
    struct mosquitto_msg_data *msg_data;

    if (!client_id) {
        return MOSQ_ERR_INVAL;
    }

    HASH_FIND(hh_id, db.contexts_by_id, client_id, strlen(client_id), context);
    if (!context) {
        return MOSQ_ERR_SUCCESS; /* No context, nothing to update */
    }

    /* Select appropriate message queue */
    if (direction == mosq_md_out) {
        msg_data = &context->msgs_out;
    } else {
        msg_data = &context->msgs_in;
    }

    /* Find and update the message */
    DL_FOREACH(msg_data->inflight, msg) {
        if (msg->mid == mid) {
            msg->state = (enum mosquitto_msg_state)new_state;
            log__printf(NULL, MOSQ_LOG_DEBUG, "Raft: Inflight update for client %s mid %d -> state %d",
                        client_id, mid, new_state);
            return MOSQ_ERR_SUCCESS;
        }
    }

    /* Message not found - may have already been processed */
    log__printf(NULL, MOSQ_LOG_DEBUG, "Raft: Inflight update - message not found for client %s mid %d",
                client_id, mid);
    return MOSQ_ERR_SUCCESS;
}


int raft_apply_inflight_del(const char *client_id, uint16_t mid, uint8_t direction)
{
    struct mosquitto *context;
    struct mosquitto_client_msg *msg, *tmp;
    struct mosquitto_msg_data *msg_data;

    if (!client_id) {
        return MOSQ_ERR_INVAL;
    }

    HASH_FIND(hh_id, db.contexts_by_id, client_id, strlen(client_id), context);
    if (!context) {
        return MOSQ_ERR_SUCCESS; /* No context, nothing to delete */
    }

    /* Select appropriate message queue */
    if (direction == mosq_md_out) {
        msg_data = &context->msgs_out;
    } else {
        msg_data = &context->msgs_in;
    }

    /* Find and remove the message */
    DL_FOREACH_SAFE(msg_data->inflight, msg, tmp) {
        if (msg->mid == mid) {
            DL_DELETE(msg_data->inflight, msg);
            msg_data->inflight_count--;
            if (msg->store) {
                msg_data->inflight_bytes -= msg->store->payloadlen;
                db__msg_store_ref_dec(&msg->store);
            }
            mosquitto_property_free_all(&msg->properties);
            mosquitto__free(msg);

            log__printf(NULL, MOSQ_LOG_DEBUG, "Raft: Inflight del for client %s mid %d",
                        client_id, mid);
            return MOSQ_ERR_SUCCESS;
        }
    }

    /* Message not found - may have already been deleted */
    log__printf(NULL, MOSQ_LOG_DEBUG, "Raft: Inflight del - message not found for client %s mid %d",
                client_id, mid);
    return MOSQ_ERR_SUCCESS;
}


/* ============================================================
 * Snapshot Support
 * ============================================================ */

/* Snapshot format version */
#define RAFT_SNAPSHOT_VERSION 1

/* Snapshot header */
struct raft_snapshot_header {
    uint32_t magic;              /* Magic number 0x52534E50 "RSNP" */
    uint32_t version;            /* Format version */
    uint64_t last_index;         /* Last included log index */
    uint64_t last_term;          /* Last included log term */
    uint32_t session_count;      /* Number of sessions */
    uint32_t retained_count;     /* Number of retained messages */
    uint32_t reserved[4];        /* Reserved for future use */
};

#define RAFT_SNAPSHOT_MAGIC 0x52534E50

/* Helper to write data to dynamic buffer */
static int snapshot_write(uint8_t **buf, size_t *buf_len, size_t *buf_used,
                          const void *data, size_t data_len)
{
    if (*buf_used + data_len > *buf_len) {
        size_t new_len = (*buf_len == 0) ? 65536 : (*buf_len * 2);
        while (new_len < *buf_used + data_len) {
            new_len *= 2;
        }
        uint8_t *new_buf = mosquitto__realloc(*buf, new_len);
        if (!new_buf) {
            return MOSQ_ERR_NOMEM;
        }
        *buf = new_buf;
        *buf_len = new_len;
    }
    memcpy(*buf + *buf_used, data, data_len);
    *buf_used += data_len;
    return MOSQ_ERR_SUCCESS;
}

/* Helper to write a length-prefixed string */
static int snapshot_write_string(uint8_t **buf, size_t *buf_len, size_t *buf_used,
                                  const char *str)
{
    uint16_t len = str ? (uint16_t)strlen(str) : 0;
    int rc = snapshot_write(buf, buf_len, buf_used, &len, sizeof(len));
    if (rc) return rc;
    if (len > 0) {
        rc = snapshot_write(buf, buf_len, buf_used, str, len);
    }
    return rc;
}

/* Helper to read data from buffer */
static int snapshot_read(const uint8_t **buf, size_t *remaining,
                         void *data, size_t data_len)
{
    if (*remaining < data_len) {
        return MOSQ_ERR_INVAL;
    }
    memcpy(data, *buf, data_len);
    *buf += data_len;
    *remaining -= data_len;
    return MOSQ_ERR_SUCCESS;
}

/* Helper to read a length-prefixed string */
static int snapshot_read_string(const uint8_t **buf, size_t *remaining, char **str)
{
    uint16_t len;
    int rc = snapshot_read(buf, remaining, &len, sizeof(len));
    if (rc) return rc;

    if (len == 0) {
        *str = NULL;
        return MOSQ_ERR_SUCCESS;
    }

    if (*remaining < len) {
        return MOSQ_ERR_INVAL;
    }

    *str = mosquitto__malloc(len + 1);
    if (!*str) {
        return MOSQ_ERR_NOMEM;
    }
    memcpy(*str, *buf, len);
    (*str)[len] = '\0';
    *buf += len;
    *remaining -= len;
    return MOSQ_ERR_SUCCESS;
}

/* Serialize a single subscription */
static int snapshot_write_subscription(uint8_t **buf, size_t *buf_len, size_t *buf_used,
                                        const char *topic, uint8_t qos,
                                        uint32_t identifier, uint8_t options)
{
    int rc;

    rc = snapshot_write_string(buf, buf_len, buf_used, topic);
    if (rc) return rc;

    rc = snapshot_write(buf, buf_len, buf_used, &qos, sizeof(qos));
    if (rc) return rc;

    rc = snapshot_write(buf, buf_len, buf_used, &identifier, sizeof(identifier));
    if (rc) return rc;

    rc = snapshot_write(buf, buf_len, buf_used, &options, sizeof(options));
    return rc;
}

/* Forward declaration for recursive subscription traversal */
struct sub_write_context {
    uint8_t **buf;
    size_t *buf_len;
    size_t *buf_used;
    const char *client_id;
    uint32_t *sub_count;
};

/* Callback context for subscription enumeration */
static void snapshot_count_client_subs(struct mosquitto__subhier *hier,
                                        struct sub_write_context *ctx);

/* Serialize a client session with all its subscriptions */
static int snapshot_write_session(uint8_t **buf, size_t *buf_len, size_t *buf_used,
                                   struct mosquitto *context)
{
    int rc;
    struct mosquitto_client_msg *msg;
    uint32_t sub_count = 0;
    uint32_t msg_count = 0;

    /* Write client ID */
    rc = snapshot_write_string(buf, buf_len, buf_used, context->id);
    if (rc) return rc;

    /* Write username */
    rc = snapshot_write_string(buf, buf_len, buf_used, context->username);
    if (rc) return rc;

    /* Write session properties */
    rc = snapshot_write(buf, buf_len, buf_used, &context->session_expiry_interval,
                        sizeof(context->session_expiry_interval));
    if (rc) return rc;

    rc = snapshot_write(buf, buf_len, buf_used, &context->protocol,
                        sizeof(context->protocol));
    if (rc) return rc;

    uint8_t clean_start = context->clean_start ? 1 : 0;
    rc = snapshot_write(buf, buf_len, buf_used, &clean_start, sizeof(clean_start));
    if (rc) return rc;

    /* Count and write subscriptions - we need to enumerate from the global sub tree
     * For now, we'll skip inline subscription serialization and rely on replay
     * Note: A more complete implementation would traverse db.normal_subs */
    rc = snapshot_write(buf, buf_len, buf_used, &sub_count, sizeof(sub_count));
    if (rc) return rc;

    /* Write will message if present */
    uint8_t has_will = (context->will != NULL) ? 1 : 0;
    rc = snapshot_write(buf, buf_len, buf_used, &has_will, sizeof(has_will));
    if (rc) return rc;

    if (context->will) {
        rc = snapshot_write_string(buf, buf_len, buf_used, context->will->msg.topic);
        if (rc) return rc;

        uint32_t will_len = (uint32_t)context->will->msg.payloadlen;
        rc = snapshot_write(buf, buf_len, buf_used, &will_len, sizeof(will_len));
        if (rc) return rc;

        if (will_len > 0) {
            rc = snapshot_write(buf, buf_len, buf_used, context->will->msg.payload, will_len);
            if (rc) return rc;
        }

        rc = snapshot_write(buf, buf_len, buf_used, &context->will->msg.qos,
                            sizeof(context->will->msg.qos));
        if (rc) return rc;

        uint8_t will_retain = context->will->msg.retain ? 1 : 0;
        rc = snapshot_write(buf, buf_len, buf_used, &will_retain, sizeof(will_retain));
        if (rc) return rc;

        rc = snapshot_write(buf, buf_len, buf_used, &context->will_delay_interval,
                            sizeof(context->will_delay_interval));
        if (rc) return rc;

        rc = snapshot_write(buf, buf_len, buf_used, &context->will->expiry_interval,
                            sizeof(context->will->expiry_interval));
        if (rc) return rc;
    }

    /* Count queued/inflight messages */
    DL_FOREACH(context->msgs_out.inflight, msg) {
        msg_count++;
    }
    DL_FOREACH(context->msgs_out.queued, msg) {
        msg_count++;
    }
    DL_FOREACH(context->msgs_in.inflight, msg) {
        msg_count++;
    }

    rc = snapshot_write(buf, buf_len, buf_used, &msg_count, sizeof(msg_count));
    if (rc) return rc;

    /* Write queued/inflight messages */
    DL_FOREACH(context->msgs_out.inflight, msg) {
        if (msg->store) {
            rc = snapshot_write_string(buf, buf_len, buf_used, msg->store->topic);
            if (rc) return rc;

            uint32_t payload_len = msg->store->payloadlen;
            rc = snapshot_write(buf, buf_len, buf_used, &payload_len, sizeof(payload_len));
            if (rc) return rc;

            if (payload_len > 0 && msg->store->payload) {
                rc = snapshot_write(buf, buf_len, buf_used, msg->store->payload, payload_len);
                if (rc) return rc;
            }

            rc = snapshot_write(buf, buf_len, buf_used, &msg->mid, sizeof(msg->mid));
            if (rc) return rc;

            rc = snapshot_write(buf, buf_len, buf_used, &msg->qos, sizeof(msg->qos));
            if (rc) return rc;

            uint8_t retain = msg->retain ? 1 : 0;
            rc = snapshot_write(buf, buf_len, buf_used, &retain, sizeof(retain));
            if (rc) return rc;

            uint8_t direction = (uint8_t)msg->direction;
            rc = snapshot_write(buf, buf_len, buf_used, &direction, sizeof(direction));
            if (rc) return rc;

            uint8_t state = (uint8_t)msg->state;
            rc = snapshot_write(buf, buf_len, buf_used, &state, sizeof(state));
            if (rc) return rc;

            uint32_t expiry = 0;
            if (msg->store->message_expiry_time > 0) {
                expiry = (uint32_t)msg->store->message_expiry_time;
            }
            rc = snapshot_write(buf, buf_len, buf_used, &expiry, sizeof(expiry));
            if (rc) return rc;
        }
    }

    DL_FOREACH(context->msgs_out.queued, msg) {
        if (msg->store) {
            rc = snapshot_write_string(buf, buf_len, buf_used, msg->store->topic);
            if (rc) return rc;

            uint32_t payload_len = msg->store->payloadlen;
            rc = snapshot_write(buf, buf_len, buf_used, &payload_len, sizeof(payload_len));
            if (rc) return rc;

            if (payload_len > 0 && msg->store->payload) {
                rc = snapshot_write(buf, buf_len, buf_used, msg->store->payload, payload_len);
                if (rc) return rc;
            }

            rc = snapshot_write(buf, buf_len, buf_used, &msg->mid, sizeof(msg->mid));
            if (rc) return rc;

            rc = snapshot_write(buf, buf_len, buf_used, &msg->qos, sizeof(msg->qos));
            if (rc) return rc;

            uint8_t retain = msg->retain ? 1 : 0;
            rc = snapshot_write(buf, buf_len, buf_used, &retain, sizeof(retain));
            if (rc) return rc;

            uint8_t direction = (uint8_t)msg->direction;
            rc = snapshot_write(buf, buf_len, buf_used, &direction, sizeof(direction));
            if (rc) return rc;

            uint8_t state = (uint8_t)msg->state;
            rc = snapshot_write(buf, buf_len, buf_used, &state, sizeof(state));
            if (rc) return rc;

            uint32_t expiry = 0;
            if (msg->store->message_expiry_time > 0) {
                expiry = (uint32_t)msg->store->message_expiry_time;
            }
            rc = snapshot_write(buf, buf_len, buf_used, &expiry, sizeof(expiry));
            if (rc) return rc;
        }
    }

    DL_FOREACH(context->msgs_in.inflight, msg) {
        if (msg->store) {
            rc = snapshot_write_string(buf, buf_len, buf_used, msg->store->topic);
            if (rc) return rc;

            uint32_t payload_len = msg->store->payloadlen;
            rc = snapshot_write(buf, buf_len, buf_used, &payload_len, sizeof(payload_len));
            if (rc) return rc;

            if (payload_len > 0 && msg->store->payload) {
                rc = snapshot_write(buf, buf_len, buf_used, msg->store->payload, payload_len);
                if (rc) return rc;
            }

            rc = snapshot_write(buf, buf_len, buf_used, &msg->mid, sizeof(msg->mid));
            if (rc) return rc;

            rc = snapshot_write(buf, buf_len, buf_used, &msg->qos, sizeof(msg->qos));
            if (rc) return rc;

            uint8_t retain = msg->retain ? 1 : 0;
            rc = snapshot_write(buf, buf_len, buf_used, &retain, sizeof(retain));
            if (rc) return rc;

            uint8_t direction = (uint8_t)msg->direction;
            rc = snapshot_write(buf, buf_len, buf_used, &direction, sizeof(direction));
            if (rc) return rc;

            uint8_t state = (uint8_t)msg->state;
            rc = snapshot_write(buf, buf_len, buf_used, &state, sizeof(state));
            if (rc) return rc;

            uint32_t expiry = 0;
            if (msg->store->message_expiry_time > 0) {
                expiry = (uint32_t)msg->store->message_expiry_time;
            }
            rc = snapshot_write(buf, buf_len, buf_used, &expiry, sizeof(expiry));
            if (rc) return rc;
        }
    }

    return MOSQ_ERR_SUCCESS;
}

/* Serialize a retained message */
static int snapshot_write_retained(uint8_t **buf, size_t *buf_len, size_t *buf_used,
                                    struct mosquitto_msg_store *stored)
{
    int rc;

    rc = snapshot_write_string(buf, buf_len, buf_used, stored->topic);
    if (rc) return rc;

    rc = snapshot_write_string(buf, buf_len, buf_used, stored->source_id);
    if (rc) return rc;

    uint32_t payload_len = stored->payloadlen;
    rc = snapshot_write(buf, buf_len, buf_used, &payload_len, sizeof(payload_len));
    if (rc) return rc;

    if (payload_len > 0 && stored->payload) {
        rc = snapshot_write(buf, buf_len, buf_used, stored->payload, payload_len);
        if (rc) return rc;
    }

    rc = snapshot_write(buf, buf_len, buf_used, &stored->qos, sizeof(stored->qos));
    if (rc) return rc;

    uint32_t expiry = 0;
    if (stored->message_expiry_time > 0) {
        expiry = (uint32_t)stored->message_expiry_time;
    }
    rc = snapshot_write(buf, buf_len, buf_used, &expiry, sizeof(expiry));

    return rc;
}

/* Recursive function to traverse retain hierarchy and write retained messages */
static int snapshot_write_retain_tree(uint8_t **buf, size_t *buf_len, size_t *buf_used,
                                       struct mosquitto__retainhier *hier, uint32_t *count)
{
    struct mosquitto__retainhier *child, *tmp;
    int rc;

    if (hier->retained && hier->retained->topic &&
        strncmp(hier->retained->topic, "$SYS", 4) != 0) {
        rc = snapshot_write_retained(buf, buf_len, buf_used, hier->retained);
        if (rc) return rc;
        (*count)++;
    }

    HASH_ITER(hh, hier->children, child, tmp) {
        rc = snapshot_write_retain_tree(buf, buf_len, buf_used, child, count);
        if (rc) return rc;
    }

    return MOSQ_ERR_SUCCESS;
}

int raft_state_machine_create_snapshot(uint8_t **snapshot_data, size_t *snapshot_len,
                                       uint64_t *last_index, uint64_t *last_term)
{
    struct raft_snapshot_header header;
    struct mosquitto *context, *tmp;
    struct mosquitto__retainhier *retainhier, *rtmp;
    uint8_t *buf = NULL;
    size_t buf_len = 0;
    size_t buf_used = 0;
    uint32_t session_count = 0;
    uint32_t retained_count = 0;
    size_t header_offset;
    int rc;

    *snapshot_data = NULL;
    *snapshot_len = 0;
    *last_index = state_machine.last_applied_index;
    *last_term = state_machine.last_applied_term;

    /* Initialize header */
    memset(&header, 0, sizeof(header));
    header.magic = RAFT_SNAPSHOT_MAGIC;
    header.version = RAFT_SNAPSHOT_VERSION;
    header.last_index = state_machine.last_applied_index;
    header.last_term = state_machine.last_applied_term;

    /* Write placeholder header - we'll update counts later */
    header_offset = buf_used;
    rc = snapshot_write(&buf, &buf_len, &buf_used, &header, sizeof(header));
    if (rc) goto error;

    /* Count and serialize sessions (only persistent sessions, not connected clients) */
    HASH_ITER(hh_id, db.contexts_by_id, context, tmp) {
        /* Only serialize sessions with session expiry (persistent) or offline clients */
        if (context->id && (context->session_expiry_interval > 0 || context->sock == INVALID_SOCKET)) {
            rc = snapshot_write_session(&buf, &buf_len, &buf_used, context);
            if (rc) goto error;
            session_count++;
        }
    }

    /* Serialize retained messages */
    HASH_ITER(hh, db.retains, retainhier, rtmp) {
        rc = snapshot_write_retain_tree(&buf, &buf_len, &buf_used, retainhier, &retained_count);
        if (rc) goto error;
    }

    /* Update header with counts */
    header.session_count = session_count;
    header.retained_count = retained_count;
    memcpy(buf + header_offset, &header, sizeof(header));

    *snapshot_data = buf;
    *snapshot_len = buf_used;

    log__printf(NULL, MOSQ_LOG_INFO, "Raft: Created snapshot with %u sessions, %u retained messages, size=%zu bytes",
                session_count, retained_count, buf_used);

    return MOSQ_ERR_SUCCESS;

error:
    mosquitto__free(buf);
    return rc;
}


/* Restore a single session from snapshot */
static int snapshot_restore_session(const uint8_t **buf, size_t *remaining)
{
    char *client_id = NULL;
    char *username = NULL;
    char *topic = NULL;
    void *payload = NULL;
    uint32_t session_expiry;
    uint8_t protocol;
    uint8_t clean_start;
    uint32_t sub_count;
    uint8_t has_will;
    uint32_t msg_count;
    int rc;
    uint32_t i;

    /* Read client ID */
    rc = snapshot_read_string(buf, remaining, &client_id);
    if (rc) return rc;

    /* Read username */
    rc = snapshot_read_string(buf, remaining, &username);
    if (rc) goto error;

    /* Read session properties */
    rc = snapshot_read(buf, remaining, &session_expiry, sizeof(session_expiry));
    if (rc) goto error;

    rc = snapshot_read(buf, remaining, &protocol, sizeof(protocol));
    if (rc) goto error;

    rc = snapshot_read(buf, remaining, &clean_start, sizeof(clean_start));
    if (rc) goto error;

    /* Apply client connect */
    rc = raft_apply_client_connect(client_id, username, session_expiry, protocol, clean_start != 0);
    if (rc && rc != MOSQ_ERR_SUCCESS) {
        log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Failed to restore session for client %s", client_id);
    }

    /* Read subscription count (currently not serialized inline) */
    rc = snapshot_read(buf, remaining, &sub_count, sizeof(sub_count));
    if (rc) goto error;

    /* Skip subscriptions - they would be serialized here if we had them */

    /* Read will message if present */
    rc = snapshot_read(buf, remaining, &has_will, sizeof(has_will));
    if (rc) goto error;

    if (has_will) {
        char *will_topic = NULL;
        uint32_t will_len;
        uint8_t will_qos;
        uint8_t will_retain;
        uint32_t will_delay;
        uint32_t will_expiry;

        rc = snapshot_read_string(buf, remaining, &will_topic);
        if (rc) goto error;

        rc = snapshot_read(buf, remaining, &will_len, sizeof(will_len));
        if (rc) {
            mosquitto__free(will_topic);
            goto error;
        }

        if (will_len > 0) {
            if (*remaining < will_len) {
                mosquitto__free(will_topic);
                rc = MOSQ_ERR_INVAL;
                goto error;
            }
            payload = mosquitto__malloc(will_len);
            if (!payload) {
                mosquitto__free(will_topic);
                rc = MOSQ_ERR_NOMEM;
                goto error;
            }
            rc = snapshot_read(buf, remaining, payload, will_len);
            if (rc) {
                mosquitto__free(will_topic);
                mosquitto__free(payload);
                goto error;
            }
        }

        rc = snapshot_read(buf, remaining, &will_qos, sizeof(will_qos));
        if (rc) {
            mosquitto__free(will_topic);
            mosquitto__free(payload);
            goto error;
        }

        rc = snapshot_read(buf, remaining, &will_retain, sizeof(will_retain));
        if (rc) {
            mosquitto__free(will_topic);
            mosquitto__free(payload);
            goto error;
        }

        rc = snapshot_read(buf, remaining, &will_delay, sizeof(will_delay));
        if (rc) {
            mosquitto__free(will_topic);
            mosquitto__free(payload);
            goto error;
        }

        rc = snapshot_read(buf, remaining, &will_expiry, sizeof(will_expiry));
        if (rc) {
            mosquitto__free(will_topic);
            mosquitto__free(payload);
            goto error;
        }

        /* Apply will message */
        raft_apply_will_set(client_id, will_topic, payload, will_len,
                            will_qos, will_retain != 0, will_delay, will_expiry);

        mosquitto__free(will_topic);
        mosquitto__free(payload);
        payload = NULL;
    }

    /* Read message count */
    rc = snapshot_read(buf, remaining, &msg_count, sizeof(msg_count));
    if (rc) goto error;

    /* Read messages */
    for (i = 0; i < msg_count; i++) {
        uint32_t payload_len;
        uint16_t mid;
        uint8_t qos;
        uint8_t retain;
        uint8_t direction;
        uint8_t state;
        uint32_t expiry;

        mosquitto__free(topic);
        topic = NULL;
        mosquitto__free(payload);
        payload = NULL;

        rc = snapshot_read_string(buf, remaining, &topic);
        if (rc) goto error;

        rc = snapshot_read(buf, remaining, &payload_len, sizeof(payload_len));
        if (rc) goto error;

        if (payload_len > 0) {
            if (*remaining < payload_len) {
                rc = MOSQ_ERR_INVAL;
                goto error;
            }
            payload = mosquitto__malloc(payload_len);
            if (!payload) {
                rc = MOSQ_ERR_NOMEM;
                goto error;
            }
            rc = snapshot_read(buf, remaining, payload, payload_len);
            if (rc) goto error;
        }

        rc = snapshot_read(buf, remaining, &mid, sizeof(mid));
        if (rc) goto error;

        rc = snapshot_read(buf, remaining, &qos, sizeof(qos));
        if (rc) goto error;

        rc = snapshot_read(buf, remaining, &retain, sizeof(retain));
        if (rc) goto error;

        rc = snapshot_read(buf, remaining, &direction, sizeof(direction));
        if (rc) goto error;

        rc = snapshot_read(buf, remaining, &state, sizeof(state));
        if (rc) goto error;

        rc = snapshot_read(buf, remaining, &expiry, sizeof(expiry));
        if (rc) goto error;

        /* Apply message queue/inflight */
        if (state == mosq_ms_queued) {
            raft_apply_msg_queue(client_id, topic, payload, payload_len,
                                 mid, qos, retain != 0, expiry);
        } else {
            raft_apply_inflight_add(client_id, topic, payload, payload_len,
                                    mid, qos, retain != 0, direction, state, expiry);
        }
    }

    mosquitto__free(client_id);
    mosquitto__free(username);
    mosquitto__free(topic);
    mosquitto__free(payload);
    return MOSQ_ERR_SUCCESS;

error:
    mosquitto__free(client_id);
    mosquitto__free(username);
    mosquitto__free(topic);
    mosquitto__free(payload);
    return rc;
}

/* Restore a single retained message from snapshot */
static int snapshot_restore_retained(const uint8_t **buf, size_t *remaining)
{
    char *topic = NULL;
    char *source_id = NULL;
    void *payload = NULL;
    uint32_t payload_len;
    uint8_t qos;
    uint32_t expiry;
    int rc;

    rc = snapshot_read_string(buf, remaining, &topic);
    if (rc) return rc;

    rc = snapshot_read_string(buf, remaining, &source_id);
    if (rc) goto error;

    rc = snapshot_read(buf, remaining, &payload_len, sizeof(payload_len));
    if (rc) goto error;

    if (payload_len > 0) {
        if (*remaining < payload_len) {
            rc = MOSQ_ERR_INVAL;
            goto error;
        }
        payload = mosquitto__malloc(payload_len);
        if (!payload) {
            rc = MOSQ_ERR_NOMEM;
            goto error;
        }
        rc = snapshot_read(buf, remaining, payload, payload_len);
        if (rc) goto error;
    }

    rc = snapshot_read(buf, remaining, &qos, sizeof(qos));
    if (rc) goto error;

    rc = snapshot_read(buf, remaining, &expiry, sizeof(expiry));
    if (rc) goto error;

    /* Apply retained message */
    rc = raft_apply_retain_store(topic, source_id, payload, payload_len, qos, expiry);

    mosquitto__free(topic);
    mosquitto__free(source_id);
    mosquitto__free(payload);
    return rc;

error:
    mosquitto__free(topic);
    mosquitto__free(source_id);
    mosquitto__free(payload);
    return rc;
}

int raft_state_machine_restore_snapshot(const uint8_t *snapshot_data, size_t snapshot_len,
                                        uint64_t last_index, uint64_t last_term)
{
    struct raft_snapshot_header header;
    const uint8_t *buf = snapshot_data;
    size_t remaining = snapshot_len;
    uint32_t i;
    int rc;

    if (!snapshot_data || snapshot_len < sizeof(header)) {
        log__printf(NULL, MOSQ_LOG_ERR, "Raft: Invalid snapshot data");
        return MOSQ_ERR_INVAL;
    }

    /* Read and validate header */
    rc = snapshot_read(&buf, &remaining, &header, sizeof(header));
    if (rc) return rc;

    if (header.magic != RAFT_SNAPSHOT_MAGIC) {
        log__printf(NULL, MOSQ_LOG_ERR, "Raft: Invalid snapshot magic number");
        return MOSQ_ERR_INVAL;
    }

    if (header.version != RAFT_SNAPSHOT_VERSION) {
        log__printf(NULL, MOSQ_LOG_ERR, "Raft: Unsupported snapshot version %u", header.version);
        return MOSQ_ERR_NOT_SUPPORTED;
    }

    log__printf(NULL, MOSQ_LOG_INFO, "Raft: Restoring snapshot with %u sessions, %u retained messages",
                header.session_count, header.retained_count);

    /* Set recovering flag to prevent side effects */
    raft_state_machine_set_recovering(true);

    /* Restore sessions */
    for (i = 0; i < header.session_count; i++) {
        rc = snapshot_restore_session(&buf, &remaining);
        if (rc) {
            log__printf(NULL, MOSQ_LOG_ERR, "Raft: Failed to restore session %u: %d", i, rc);
            raft_state_machine_set_recovering(false);
            return rc;
        }
    }

    /* Restore retained messages */
    for (i = 0; i < header.retained_count; i++) {
        rc = snapshot_restore_retained(&buf, &remaining);
        if (rc) {
            log__printf(NULL, MOSQ_LOG_ERR, "Raft: Failed to restore retained message %u: %d", i, rc);
            raft_state_machine_set_recovering(false);
            return rc;
        }
    }

    raft_state_machine_set_recovering(false);

    /* Update state machine indices */
    state_machine.last_applied_index = last_index;
    state_machine.last_applied_term = last_term;

    log__printf(NULL, MOSQ_LOG_INFO, "Raft: Snapshot restoration complete at index %lu term %lu",
                (unsigned long)last_index, (unsigned long)last_term);

    return MOSQ_ERR_SUCCESS;
}

#endif /* WITH_CLUSTER */

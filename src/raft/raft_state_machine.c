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

#include "raft_state_machine.h"
#include "raft_log.h"
#include "mosquitto_broker_internal.h"
#include "memory_mosq.h"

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


/* ============================================================
 * Snapshot Support
 * ============================================================ */

int raft_state_machine_create_snapshot(uint8_t **snapshot_data, size_t *snapshot_len,
                                       uint64_t *last_index, uint64_t *last_term)
{
    /* TODO: Implement full snapshot creation
     * This needs to serialize:
     * - All subscriptions
     * - All retained messages
     * - All persistent sessions
     * - All queued messages
     */
    *snapshot_data = NULL;
    *snapshot_len = 0;
    *last_index = state_machine.last_applied_index;
    *last_term = state_machine.last_applied_term;

    log__printf(NULL, MOSQ_LOG_INFO, "Raft: Snapshot creation not yet implemented");
    return MOSQ_ERR_NOT_SUPPORTED;
}


int raft_state_machine_restore_snapshot(const uint8_t *snapshot_data, size_t snapshot_len,
                                        uint64_t last_index, uint64_t last_term)
{
    /* TODO: Implement snapshot restoration */
    (void)snapshot_data;
    (void)snapshot_len;

    state_machine.last_applied_index = last_index;
    state_machine.last_applied_term = last_term;

    log__printf(NULL, MOSQ_LOG_INFO, "Raft: Snapshot restoration not yet implemented");
    return MOSQ_ERR_NOT_SUPPORTED;
}

#endif /* WITH_CLUSTER */

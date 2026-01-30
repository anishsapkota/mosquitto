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

Raft Log - Log entry types and serialization for Mosquitto cluster
*/

#ifndef RAFT_LOG_H
#define RAFT_LOG_H

#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>

#ifdef WITH_CLUSTER

/* Raft log entry types for Mosquitto state replication */
enum mosq_raft_entry_type {
    MOSQ_RAFT_NOOP = 0,              /* No operation (used for leader commit) */
    MOSQ_RAFT_CLIENT_CONNECT = 1,    /* Session created/resumed */
    MOSQ_RAFT_CLIENT_DISCONNECT = 2, /* Session state update (offline) */
    MOSQ_RAFT_SESSION_DELETE = 3,    /* Session removed (expired/clean) */
    MOSQ_RAFT_SUBSCRIBE = 4,         /* Subscription added */
    MOSQ_RAFT_UNSUBSCRIBE = 5,       /* Subscription removed */
    MOSQ_RAFT_RETAIN_STORE = 6,      /* Retained message stored */
    MOSQ_RAFT_RETAIN_CLEAR = 7,      /* Retained message cleared */
    MOSQ_RAFT_MSG_QUEUE = 8,         /* Message queued for offline client */
    MOSQ_RAFT_MSG_ACK = 9,           /* Message acknowledged/delivered */
    MOSQ_RAFT_WILL_SET = 10,         /* Will message set for client */
    MOSQ_RAFT_WILL_CLEAR = 11,       /* Will message cleared for client */
    MOSQ_RAFT_INFLIGHT_ADD = 12,     /* Add message to inflight queue */
    MOSQ_RAFT_INFLIGHT_UPDATE = 13,  /* Update inflight message state (QoS 2) */
    MOSQ_RAFT_INFLIGHT_DEL = 14,     /* Remove from inflight (completed) */
};

/* Base header for all raft entries */
struct raft_entry_header {
    uint8_t type;           /* enum mosq_raft_entry_type */
    uint8_t version;        /* Entry format version for upgrades */
    uint16_t reserved;      /* Reserved for future use, alignment */
    uint32_t data_len;      /* Length of entry-specific data */
};

/* Entry: Client Connect (session creation/resume) */
struct raft_entry_client_connect {
    struct raft_entry_header header;
    uint32_t session_expiry_interval;
    uint16_t client_id_len;
    uint16_t username_len;
    uint8_t protocol_version;
    uint8_t clean_start;
    uint8_t reserved[2];
    /* Followed by:
     * - client_id (client_id_len bytes)
     * - username (username_len bytes, may be 0)
     */
};

/* Entry: Client Disconnect */
struct raft_entry_client_disconnect {
    struct raft_entry_header header;
    uint16_t client_id_len;
    uint8_t reserved[2];
    /* Followed by:
     * - client_id (client_id_len bytes)
     */
};

/* Entry: Session Delete */
struct raft_entry_session_delete {
    struct raft_entry_header header;
    uint16_t client_id_len;
    uint8_t reserved[2];
    /* Followed by:
     * - client_id (client_id_len bytes)
     */
};

/* Entry: Subscribe */
struct raft_entry_subscribe {
    struct raft_entry_header header;
    uint32_t identifier;    /* Subscription identifier */
    uint16_t client_id_len;
    uint16_t topic_len;
    uint8_t qos;
    uint8_t options;        /* no_local, retain_as_published, etc. */
    uint8_t reserved[2];
    /* Followed by:
     * - client_id (client_id_len bytes)
     * - topic (topic_len bytes)
     */
};

/* Entry: Unsubscribe */
struct raft_entry_unsubscribe {
    struct raft_entry_header header;
    uint16_t client_id_len;
    uint16_t topic_len;
    /* Followed by:
     * - client_id (client_id_len bytes)
     * - topic (topic_len bytes)
     */
};

/* Entry: Retain Store */
struct raft_entry_retain_store {
    struct raft_entry_header header;
    uint32_t payloadlen;
    uint32_t message_expiry_time;   /* Absolute time or 0 for no expiry */
    uint16_t topic_len;
    uint16_t source_id_len;
    uint8_t qos;
    uint8_t retain;
    uint8_t reserved[2];
    /* Followed by:
     * - topic (topic_len bytes)
     * - source_id (source_id_len bytes)
     * - payload (payloadlen bytes)
     */
};

/* Entry: Retain Clear */
struct raft_entry_retain_clear {
    struct raft_entry_header header;
    uint16_t topic_len;
    uint8_t reserved[2];
    /* Followed by:
     * - topic (topic_len bytes)
     */
};

/* Entry: Message Queue (for offline client) */
struct raft_entry_msg_queue {
    struct raft_entry_header header;
    uint32_t payloadlen;
    uint32_t message_expiry_time;
    uint16_t client_id_len;
    uint16_t topic_len;
    uint16_t mid;
    uint8_t qos;
    uint8_t retain;
    /* Followed by:
     * - client_id (client_id_len bytes)
     * - topic (topic_len bytes)
     * - payload (payloadlen bytes)
     */
};

/* Entry: Message Acknowledge */
struct raft_entry_msg_ack {
    struct raft_entry_header header;
    uint16_t client_id_len;
    uint16_t mid;
    /* Followed by:
     * - client_id (client_id_len bytes)
     */
};

/* Entry: Will Set (stores will message for client) */
struct raft_entry_will_set {
    struct raft_entry_header header;
    uint32_t payloadlen;
    uint32_t will_delay_interval;
    uint32_t message_expiry_interval;
    uint16_t client_id_len;
    uint16_t topic_len;
    uint8_t qos;
    uint8_t retain;
    uint8_t reserved[2];
    /* Followed by:
     * - client_id (client_id_len bytes)
     * - topic (topic_len bytes)
     * - payload (payloadlen bytes)
     */
};

/* Entry: Will Clear */
struct raft_entry_will_clear {
    struct raft_entry_header header;
    uint16_t client_id_len;
    uint8_t reserved[2];
    /* Followed by:
     * - client_id (client_id_len bytes)
     */
};

/* Entry: Inflight Add (add message to inflight queue) */
struct raft_entry_inflight_add {
    struct raft_entry_header header;
    uint32_t payloadlen;
    uint32_t message_expiry_time;
    uint16_t client_id_len;
    uint16_t topic_len;
    uint16_t mid;
    uint8_t qos;
    uint8_t retain;
    uint8_t direction;   /* mosq_md_in or mosq_md_out */
    uint8_t state;       /* enum mosquitto_msg_state */
    uint8_t reserved[2];
    /* Followed by:
     * - client_id (client_id_len bytes)
     * - topic (topic_len bytes)
     * - payload (payloadlen bytes)
     */
};

/* Entry: Inflight Update (update inflight message state) */
struct raft_entry_inflight_update {
    struct raft_entry_header header;
    uint16_t client_id_len;
    uint16_t mid;
    uint8_t direction;
    uint8_t new_state;   /* new enum mosquitto_msg_state */
    uint8_t reserved[2];
    /* Followed by:
     * - client_id (client_id_len bytes)
     */
};

/* Entry: Inflight Delete (remove from inflight) */
struct raft_entry_inflight_del {
    struct raft_entry_header header;
    uint16_t client_id_len;
    uint16_t mid;
    uint8_t direction;
    uint8_t reserved[3];
    /* Followed by:
     * - client_id (client_id_len bytes)
     */
};

/* ============================================================
 * Serialization Functions
 * ============================================================ */

/**
 * Serialize a client connect entry
 * @param client_id Client identifier
 * @param username Username (may be NULL)
 * @param session_expiry Session expiry interval
 * @param protocol Protocol version
 * @param clean_start Clean start flag
 * @param buf Output buffer (caller allocated or NULL for size query)
 * @param buf_len Buffer length
 * @return Required/used buffer size, or negative on error
 */
int raft_log_serialize_client_connect(const char *client_id, const char *username,
                                      uint32_t session_expiry, uint8_t protocol,
                                      bool clean_start, uint8_t *buf, size_t buf_len);

/**
 * Serialize a client disconnect entry
 */
int raft_log_serialize_client_disconnect(const char *client_id,
                                         uint8_t *buf, size_t buf_len);

/**
 * Serialize a session delete entry
 */
int raft_log_serialize_session_delete(const char *client_id,
                                      uint8_t *buf, size_t buf_len);

/**
 * Serialize a subscribe entry
 */
int raft_log_serialize_subscribe(const char *client_id, const char *topic,
                                 uint8_t qos, uint32_t identifier, uint8_t options,
                                 uint8_t *buf, size_t buf_len);

/**
 * Serialize an unsubscribe entry
 */
int raft_log_serialize_unsubscribe(const char *client_id, const char *topic,
                                   uint8_t *buf, size_t buf_len);

/**
 * Serialize a retain store entry
 */
int raft_log_serialize_retain_store(const char *topic, const char *source_id,
                                    const void *payload, uint32_t payloadlen,
                                    uint8_t qos, uint32_t expiry_time,
                                    uint8_t *buf, size_t buf_len);

/**
 * Serialize a retain clear entry
 */
int raft_log_serialize_retain_clear(const char *topic,
                                    uint8_t *buf, size_t buf_len);

/**
 * Serialize a message queue entry
 */
int raft_log_serialize_msg_queue(const char *client_id, const char *topic,
                                 const void *payload, uint32_t payloadlen,
                                 uint16_t mid, uint8_t qos, bool retain,
                                 uint32_t expiry_time,
                                 uint8_t *buf, size_t buf_len);

/**
 * Serialize a message acknowledge entry
 */
int raft_log_serialize_msg_ack(const char *client_id, uint16_t mid,
                               uint8_t *buf, size_t buf_len);

/**
 * Serialize a will set entry
 */
int raft_log_serialize_will_set(const char *client_id, const char *topic,
                                const void *payload, uint32_t payloadlen,
                                uint8_t qos, bool retain,
                                uint32_t will_delay_interval,
                                uint32_t message_expiry_interval,
                                uint8_t *buf, size_t buf_len);

/**
 * Serialize a will clear entry
 */
int raft_log_serialize_will_clear(const char *client_id,
                                  uint8_t *buf, size_t buf_len);

/**
 * Serialize an inflight add entry
 */
int raft_log_serialize_inflight_add(const char *client_id, const char *topic,
                                    const void *payload, uint32_t payloadlen,
                                    uint16_t mid, uint8_t qos, bool retain,
                                    uint8_t direction, uint8_t state,
                                    uint32_t expiry_time,
                                    uint8_t *buf, size_t buf_len);

/**
 * Serialize an inflight update entry
 */
int raft_log_serialize_inflight_update(const char *client_id, uint16_t mid,
                                       uint8_t direction, uint8_t new_state,
                                       uint8_t *buf, size_t buf_len);

/**
 * Serialize an inflight delete entry
 */
int raft_log_serialize_inflight_del(const char *client_id, uint16_t mid,
                                    uint8_t direction,
                                    uint8_t *buf, size_t buf_len);

/* ============================================================
 * Deserialization Functions
 * ============================================================ */

/**
 * Get the entry type from a serialized entry
 * @param buf Serialized entry buffer
 * @param buf_len Buffer length
 * @return Entry type, or -1 on error
 */
int raft_log_get_entry_type(const uint8_t *buf, size_t buf_len);

/**
 * Deserialize a client connect entry
 * @param buf Serialized entry buffer
 * @param buf_len Buffer length
 * @param client_id Output client ID (caller must free)
 * @param username Output username (caller must free, may be NULL)
 * @param session_expiry Output session expiry
 * @param protocol Output protocol version
 * @param clean_start Output clean start flag
 * @return 0 on success, negative on error
 */
int raft_log_deserialize_client_connect(const uint8_t *buf, size_t buf_len,
                                        char **client_id, char **username,
                                        uint32_t *session_expiry, uint8_t *protocol,
                                        bool *clean_start);

/**
 * Deserialize a client disconnect entry
 */
int raft_log_deserialize_client_disconnect(const uint8_t *buf, size_t buf_len,
                                           char **client_id);

/**
 * Deserialize a session delete entry
 */
int raft_log_deserialize_session_delete(const uint8_t *buf, size_t buf_len,
                                        char **client_id);

/**
 * Deserialize a subscribe entry
 */
int raft_log_deserialize_subscribe(const uint8_t *buf, size_t buf_len,
                                   char **client_id, char **topic,
                                   uint8_t *qos, uint32_t *identifier,
                                   uint8_t *options);

/**
 * Deserialize an unsubscribe entry
 */
int raft_log_deserialize_unsubscribe(const uint8_t *buf, size_t buf_len,
                                     char **client_id, char **topic);

/**
 * Deserialize a retain store entry
 */
int raft_log_deserialize_retain_store(const uint8_t *buf, size_t buf_len,
                                      char **topic, char **source_id,
                                      void **payload, uint32_t *payloadlen,
                                      uint8_t *qos, uint32_t *expiry_time);

/**
 * Deserialize a retain clear entry
 */
int raft_log_deserialize_retain_clear(const uint8_t *buf, size_t buf_len,
                                      char **topic);

/**
 * Deserialize a message queue entry
 */
int raft_log_deserialize_msg_queue(const uint8_t *buf, size_t buf_len,
                                   char **client_id, char **topic,
                                   void **payload, uint32_t *payloadlen,
                                   uint16_t *mid, uint8_t *qos, bool *retain,
                                   uint32_t *expiry_time);

/**
 * Deserialize a message acknowledge entry
 */
int raft_log_deserialize_msg_ack(const uint8_t *buf, size_t buf_len,
                                 char **client_id, uint16_t *mid);

/**
 * Deserialize a will set entry
 */
int raft_log_deserialize_will_set(const uint8_t *buf, size_t buf_len,
                                  char **client_id, char **topic,
                                  void **payload, uint32_t *payloadlen,
                                  uint8_t *qos, bool *retain,
                                  uint32_t *will_delay_interval,
                                  uint32_t *message_expiry_interval);

/**
 * Deserialize a will clear entry
 */
int raft_log_deserialize_will_clear(const uint8_t *buf, size_t buf_len,
                                    char **client_id);

/**
 * Deserialize an inflight add entry
 */
int raft_log_deserialize_inflight_add(const uint8_t *buf, size_t buf_len,
                                      char **client_id, char **topic,
                                      void **payload, uint32_t *payloadlen,
                                      uint16_t *mid, uint8_t *qos, bool *retain,
                                      uint8_t *direction, uint8_t *state,
                                      uint32_t *expiry_time);

/**
 * Deserialize an inflight update entry
 */
int raft_log_deserialize_inflight_update(const uint8_t *buf, size_t buf_len,
                                         char **client_id, uint16_t *mid,
                                         uint8_t *direction, uint8_t *new_state);

/**
 * Deserialize an inflight delete entry
 */
int raft_log_deserialize_inflight_del(const uint8_t *buf, size_t buf_len,
                                      char **client_id, uint16_t *mid,
                                      uint8_t *direction);

#endif /* WITH_CLUSTER */

#endif /* RAFT_LOG_H */

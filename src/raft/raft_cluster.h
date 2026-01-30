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

Raft Cluster - Main cluster management interface for Mosquitto
*/

#ifndef RAFT_CLUSTER_H
#define RAFT_CLUSTER_H

#include <stdbool.h>
#include <stdint.h>

#ifdef WITH_CLUSTER

/* Forward declarations */
struct mosquitto;
struct mosquitto_msg_store;
struct raft_cluster;

/* Cluster peer information */
struct raft_peer {
    int node_id;
    char *address;
    uint16_t port;          /* Raft port for cluster communication */
    uint16_t mqtt_port;     /* MQTT listener port for client redirect */
    int sock;               /* Socket for peer communication */
    bool connected;
    uint8_t *recv_buf;      /* Receive buffer */
    size_t recv_buf_len;
    size_t recv_buf_used;
    uint8_t *send_buf;      /* Send buffer */
    size_t send_buf_len;
    size_t send_buf_used;
    struct raft_peer *next;
};

/* Cluster configuration */
struct raft_cluster_config {
    bool enabled;
    int node_id;
    uint16_t cluster_port;
    uint16_t local_mqtt_port;  /* This node's MQTT listener port for redirect */
    int election_timeout_ms;
    int heartbeat_interval_ms;
    char *data_dir;
    struct raft_peer *peers;
    int peer_count;
};

/* Callback type for pending operation completion */
typedef void (*raft_commit_callback)(struct mosquitto *context, void *user_data, int result);

/* Pending operation for async completion */
struct raft_pending_op {
    uint64_t log_index;
    struct mosquitto *context;
    void *user_data;
    size_t user_data_len;
    int op_type;
    raft_commit_callback callback;
    struct raft_pending_op *next;
};

/* Completion data for subscribe operations */
struct raft_subscribe_completion {
    uint16_t mid;              /* Message ID for SUBACK */
    uint8_t granted_qos;       /* Granted QoS level */
    char topic[];              /* Topic (flexible array) */
};

/* Completion data for retained message operations */
struct raft_retain_completion {
    uint16_t mid;              /* Message ID for PUBACK */
};

/* ============================================================
 * Cluster Initialization and Cleanup
 * ============================================================ */

/**
 * Initialize the raft cluster subsystem
 * @param config Cluster configuration
 * @return MOSQ_ERR_SUCCESS on success, error code otherwise
 */
int raft_cluster_init(struct raft_cluster_config *config);

/**
 * Cleanup and shutdown the raft cluster subsystem
 */
void raft_cluster_cleanup(void);

/**
 * Start the raft cluster (begin leader election, connect to peers)
 * @return MOSQ_ERR_SUCCESS on success, error code otherwise
 */
int raft_cluster_start(void);

/**
 * Stop the raft cluster gracefully
 */
void raft_cluster_stop(void);

/* ============================================================
 * Periodic Processing
 * ============================================================ */

/**
 * Process raft cluster events - called from main loop
 * Handles timeouts, heartbeats, and state machine ticks
 */
void raft_cluster_tick(void);

/* ============================================================
 * Leadership and State Queries
 * ============================================================ */

/**
 * Check if this node is the cluster leader
 * @return true if this node is leader, false otherwise
 */
bool raft_cluster_is_leader(void);

/**
 * Check if the cluster is enabled
 * @return true if cluster mode is enabled
 */
bool raft_cluster_is_enabled(void);

/**
 * Get the current leader's node ID
 * @return Leader node ID, or -1 if no leader
 */
int raft_cluster_get_leader_id(void);

/**
 * Get the current leader's address for client redirect
 * @param address Buffer to store the address string
 * @param address_len Size of the address buffer
 * @return MOSQ_ERR_SUCCESS on success, error code otherwise
 */
int raft_cluster_get_leader_address(char *address, size_t address_len);

/**
 * Get this node's ID
 * @return This node's ID
 */
int raft_cluster_get_node_id(void);

/**
 * Get the current commit index
 * @return Current commit index
 */
uint64_t raft_cluster_get_commit_index(void);

/**
 * Check if an operation has been committed
 * @param log_index The log index to check
 * @return true if committed, false otherwise
 */
bool raft_cluster_is_committed(uint64_t log_index);

/**
 * Manually create a snapshot of the current state
 * @return MOSQ_ERR_SUCCESS on success, error code otherwise
 */
int raft_cluster_create_snapshot(void);

/* ============================================================
 * Replication Operations - Subscriptions
 * ============================================================ */

/**
 * Propose a subscription through raft consensus
 * @param context Client context
 * @param topic Topic filter
 * @param qos QoS level
 * @param identifier Subscription identifier
 * @param options Subscription options
 * @return MOSQ_ERR_SUCCESS if proposed, error otherwise
 */
int raft_propose_subscribe(struct mosquitto *context, const char *topic,
                          uint8_t qos, uint32_t identifier, int options);

/**
 * Propose a subscription with async completion callback
 * @param context Client context
 * @param topic Topic filter
 * @param qos QoS level
 * @param identifier Subscription identifier
 * @param options Subscription options
 * @param callback Callback to invoke when committed
 * @param user_data User data for callback
 * @param user_data_len Length of user data
 * @param log_index_out Output: log index assigned to this operation
 * @return MOSQ_ERR_SUCCESS if proposed, error otherwise
 */
int raft_propose_subscribe_async(struct mosquitto *context, const char *topic,
                                 uint8_t qos, uint32_t identifier, int options,
                                 raft_commit_callback callback, void *user_data,
                                 size_t user_data_len, uint64_t *log_index_out);

/**
 * Propose an unsubscription through raft consensus
 * @param context Client context
 * @param topic Topic filter
 * @return MOSQ_ERR_SUCCESS if proposed, error otherwise
 */
int raft_propose_unsubscribe(struct mosquitto *context, const char *topic);

/* ============================================================
 * Replication Operations - Retained Messages
 * ============================================================ */

/**
 * Propose storing a retained message through raft consensus
 * @param topic Topic name
 * @param stored Message store entry
 * @return MOSQ_ERR_SUCCESS if proposed, error otherwise
 */
int raft_propose_retain_store(const char *topic, struct mosquitto_msg_store *stored);

/**
 * Propose clearing a retained message through raft consensus
 * @param topic Topic name
 * @return MOSQ_ERR_SUCCESS if proposed, error otherwise
 */
int raft_propose_retain_clear(const char *topic);

/* ============================================================
 * Replication Operations - Sessions
 * ============================================================ */

/**
 * Propose a client connect (session creation/resume) through raft
 * @param context Client context
 * @param clean_start Whether this is a clean start
 * @return MOSQ_ERR_SUCCESS if proposed, error otherwise
 */
int raft_propose_client_connect(struct mosquitto *context, bool clean_start);

/**
 * Propose a client disconnect through raft
 * @param context Client context
 * @return MOSQ_ERR_SUCCESS if proposed, error otherwise
 */
int raft_propose_client_disconnect(struct mosquitto *context);

/**
 * Propose session deletion through raft
 * @param client_id Client ID
 * @return MOSQ_ERR_SUCCESS if proposed, error otherwise
 */
int raft_propose_session_delete(const char *client_id);

/* ============================================================
 * Replication Operations - Will Messages
 * ============================================================ */

/**
 * Propose storing a will message through raft consensus
 * @param context Client context
 * @param topic Will topic
 * @param payload Will payload
 * @param payloadlen Will payload length
 * @param qos Will QoS
 * @param retain Will retain flag
 * @param will_delay Will delay interval
 * @param expiry Message expiry interval
 * @return MOSQ_ERR_SUCCESS if proposed, error otherwise
 */
int raft_propose_will_set(struct mosquitto *context, const char *topic,
                          const void *payload, uint32_t payloadlen,
                          uint8_t qos, bool retain,
                          uint32_t will_delay, uint32_t expiry);

/**
 * Propose clearing a will message through raft consensus
 * @param context Client context
 * @return MOSQ_ERR_SUCCESS if proposed, error otherwise
 */
int raft_propose_will_clear(struct mosquitto *context);

/* ============================================================
 * Replication Operations - Message Queue
 * ============================================================ */

/**
 * Propose queuing a message for an offline client through raft
 * @param client_id Target client ID
 * @param stored Message store entry
 * @param qos QoS level
 * @param retain Retain flag
 * @return MOSQ_ERR_SUCCESS if proposed, error otherwise
 */
int raft_propose_msg_queue(const char *client_id, struct mosquitto_msg_store *stored,
                          uint8_t qos, bool retain);

/**
 * Propose message acknowledgment through raft
 * @param client_id Client ID
 * @param mid Message ID
 * @return MOSQ_ERR_SUCCESS if proposed, error otherwise
 */
int raft_propose_msg_ack(const char *client_id, uint16_t mid);

/* ============================================================
 * Replication Operations - Inflight Messages
 * ============================================================ */

/**
 * Propose adding a message to inflight queue through raft
 * @param context Client context
 * @param topic Message topic
 * @param payload Message payload
 * @param payloadlen Payload length
 * @param mid Message ID
 * @param qos QoS level
 * @param retain Retain flag
 * @param direction Message direction (mosq_md_in or mosq_md_out)
 * @param state Message state
 * @param expiry Message expiry time
 * @return MOSQ_ERR_SUCCESS if proposed, error otherwise
 */
int raft_propose_inflight_add(struct mosquitto *context, const char *topic,
                              const void *payload, uint32_t payloadlen,
                              uint16_t mid, uint8_t qos, bool retain,
                              uint8_t direction, uint8_t state,
                              uint32_t expiry);

/**
 * Propose updating inflight message state through raft
 * @param context Client context
 * @param mid Message ID
 * @param direction Message direction
 * @param new_state New message state
 * @return MOSQ_ERR_SUCCESS if proposed, error otherwise
 */
int raft_propose_inflight_update(struct mosquitto *context, uint16_t mid,
                                 uint8_t direction, uint8_t new_state);

/**
 * Propose removing a message from inflight through raft
 * @param context Client context
 * @param mid Message ID
 * @param direction Message direction
 * @return MOSQ_ERR_SUCCESS if proposed, error otherwise
 */
int raft_propose_inflight_del(struct mosquitto *context, uint16_t mid,
                              uint8_t direction);

/* ============================================================
 * Network Socket Management
 * ============================================================ */

/**
 * Get the cluster listener socket for epoll/poll registration
 * @return Listener socket fd, or -1 if not listening
 */
int raft_cluster_get_listener_sock(void);

/**
 * Get array of peer sockets for epoll/poll registration
 * @param socks Array to fill with socket fds
 * @param max_socks Maximum number of sockets to return
 * @return Number of sockets returned
 */
int raft_cluster_get_peer_socks(int *socks, int max_socks);

/**
 * Handle network event on a raft socket
 * @param sock Socket that has an event
 * @param events Event flags (POLLIN, POLLOUT, etc.)
 * @return MOSQ_ERR_SUCCESS on success, error otherwise
 */
int raft_cluster_handle_socket_event(int sock, uint32_t events);

#endif /* WITH_CLUSTER */

#endif /* RAFT_CLUSTER_H */

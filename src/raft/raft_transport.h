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

Raft Transport - Network transport layer for raft messages between cluster nodes
*/

#ifndef RAFT_TRANSPORT_H
#define RAFT_TRANSPORT_H

#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>

#ifdef WITH_CLUSTER

/* Message types for inter-node communication */
enum raft_msg_type {
    RAFT_MSG_VOTE_REQUEST = 1,
    RAFT_MSG_VOTE_RESPONSE = 2,
    RAFT_MSG_APPEND_ENTRIES = 3,
    RAFT_MSG_APPEND_ENTRIES_RESPONSE = 4,
    RAFT_MSG_INSTALL_SNAPSHOT = 5,
    RAFT_MSG_INSTALL_SNAPSHOT_RESPONSE = 6,
};

/* Message header - all raft messages start with this */
struct raft_msg_header {
    uint32_t magic;         /* Magic number for validation: 0x52414654 "RAFT" */
    uint32_t msg_len;       /* Total message length including header */
    uint8_t msg_type;       /* enum raft_msg_type */
    uint8_t version;        /* Protocol version */
    uint16_t reserved;
    int32_t from_node;      /* Source node ID */
    int32_t to_node;        /* Destination node ID */
};

#define RAFT_MSG_MAGIC 0x52414654

/* Vote Request (RequestVote RPC) */
struct raft_msg_vote_request {
    struct raft_msg_header header;
    uint64_t term;
    int32_t candidate_id;
    uint64_t last_log_index;
    uint64_t last_log_term;
};

/* Vote Response */
struct raft_msg_vote_response {
    struct raft_msg_header header;
    uint64_t term;
    uint8_t vote_granted;
    uint8_t reserved[7];
};

/* Append Entries (AppendEntries RPC) */
struct raft_msg_append_entries {
    struct raft_msg_header header;
    uint64_t term;
    int32_t leader_id;
    uint64_t prev_log_index;
    uint64_t prev_log_term;
    uint64_t leader_commit;
    uint32_t n_entries;
    /* Followed by entries: each entry is:
     * - uint64_t term
     * - uint32_t data_len
     * - uint8_t data[data_len]
     */
};

/* Append Entries Response */
struct raft_msg_append_entries_response {
    struct raft_msg_header header;
    uint64_t term;
    uint64_t current_index;     /* Used for next_index update */
    uint8_t success;
    uint8_t reserved[7];
};

/* Install Snapshot */
struct raft_msg_install_snapshot {
    struct raft_msg_header header;
    uint64_t term;
    int32_t leader_id;
    uint64_t last_included_index;
    uint64_t last_included_term;
    uint64_t offset;
    uint32_t data_len;
    uint8_t done;
    uint8_t reserved[3];
    /* Followed by snapshot data */
};

/* Install Snapshot Response */
struct raft_msg_install_snapshot_response {
    struct raft_msg_header header;
    uint64_t term;
};

/* Peer connection state */
enum raft_peer_state {
    RAFT_PEER_DISCONNECTED = 0,
    RAFT_PEER_CONNECTING = 1,
    RAFT_PEER_CONNECTED = 2,
};

/* ============================================================
 * Transport Initialization
 * ============================================================ */

/**
 * Initialize the raft transport layer
 * @param listen_port Port to listen on for incoming peer connections
 * @return 0 on success, error code otherwise
 */
int raft_transport_init(uint16_t listen_port);

/**
 * Cleanup the transport layer
 */
void raft_transport_cleanup(void);

/**
 * Start the transport (begin accepting connections)
 * @return 0 on success, error code otherwise
 */
int raft_transport_start(void);

/**
 * Stop the transport
 */
void raft_transport_stop(void);

/* ============================================================
 * Peer Management
 * ============================================================ */

/**
 * Add a peer to the transport layer
 * @param node_id Peer's node ID
 * @param address Peer's address
 * @param port Peer's port
 * @return 0 on success, error code otherwise
 */
int raft_transport_add_peer(int node_id, const char *address, uint16_t port);

/**
 * Remove a peer from the transport layer
 * @param node_id Peer's node ID
 * @return 0 on success, error code otherwise
 */
int raft_transport_remove_peer(int node_id);

/**
 * Initiate connection to a peer
 * @param node_id Peer's node ID
 * @return 0 on success, error code otherwise
 */
int raft_transport_connect_peer(int node_id);

/**
 * Check if a peer is connected
 * @param node_id Peer's node ID
 * @return true if connected
 */
bool raft_transport_is_peer_connected(int node_id);

/* ============================================================
 * Message Sending
 * ============================================================ */

/**
 * Send a vote request to a peer
 * @param node_id Destination node ID
 * @param term Current term
 * @param candidate_id Candidate's node ID
 * @param last_log_index Last log index
 * @param last_log_term Last log term
 * @return 0 on success, error code otherwise
 */
int raft_transport_send_vote_request(int node_id, uint64_t term, int candidate_id,
                                     uint64_t last_log_index, uint64_t last_log_term);

/**
 * Send a vote response to a peer
 * @param node_id Destination node ID
 * @param term Current term
 * @param vote_granted Whether vote was granted
 * @return 0 on success, error code otherwise
 */
int raft_transport_send_vote_response(int node_id, uint64_t term, bool vote_granted);

/**
 * Send append entries to a peer
 * @param node_id Destination node ID
 * @param term Current term
 * @param prev_log_index Previous log index
 * @param prev_log_term Previous log term
 * @param leader_commit Leader's commit index
 * @param entries Array of log entries
 * @param n_entries Number of entries
 * @return 0 on success, error code otherwise
 */
int raft_transport_send_append_entries(int node_id, uint64_t term,
                                       uint64_t prev_log_index, uint64_t prev_log_term,
                                       uint64_t leader_commit,
                                       const uint8_t *entry_data, size_t entry_data_len,
                                       int n_entries);

/**
 * Send append entries response to a peer
 * @param node_id Destination node ID
 * @param term Current term
 * @param success Whether append was successful
 * @param current_index Current log index
 * @return 0 on success, error code otherwise
 */
int raft_transport_send_append_entries_response(int node_id, uint64_t term,
                                                bool success, uint64_t current_index);

/* ============================================================
 * Socket and Event Handling
 * ============================================================ */

/**
 * Get the listener socket for incoming connections
 * @return Socket fd, or -1 if not listening
 */
int raft_transport_get_listener_sock(void);

/**
 * Get peer sockets for poll/epoll registration
 * @param socks Array to fill with socket fds
 * @param max_socks Maximum sockets to return
 * @return Number of sockets returned
 */
int raft_transport_get_peer_socks(int *socks, int max_socks);

/**
 * Handle incoming data on a socket
 * @param sock Socket with incoming data
 * @return 0 on success, error code otherwise
 */
int raft_transport_handle_read(int sock);

/**
 * Handle socket ready for writing
 * @param sock Socket ready for write
 * @return 0 on success, error code otherwise
 */
int raft_transport_handle_write(int sock);

/**
 * Handle new incoming connection
 * @return 0 on success, error code otherwise
 */
int raft_transport_handle_accept(void);

/**
 * Process any pending transport operations
 * Called periodically from main loop
 */
void raft_transport_process(void);

/* ============================================================
 * Callbacks - Set by raft_cluster
 * ============================================================ */

/**
 * Callback type for received messages
 */
typedef int (*raft_transport_msg_cb)(int from_node, const void *msg, size_t msg_len);

/**
 * Set callback for received vote requests
 */
void raft_transport_set_vote_request_cb(raft_transport_msg_cb cb);

/**
 * Set callback for received vote responses
 */
void raft_transport_set_vote_response_cb(raft_transport_msg_cb cb);

/**
 * Set callback for received append entries
 */
void raft_transport_set_append_entries_cb(raft_transport_msg_cb cb);

/**
 * Set callback for received append entries responses
 */
void raft_transport_set_append_entries_response_cb(raft_transport_msg_cb cb);

#endif /* WITH_CLUSTER */

#endif /* RAFT_TRANSPORT_H */

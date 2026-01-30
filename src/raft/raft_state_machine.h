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

#ifndef RAFT_STATE_MACHINE_H
#define RAFT_STATE_MACHINE_H

#include <stdint.h>
#include <stdbool.h>

#ifdef WITH_CLUSTER

/* Forward declarations */
struct mosquitto;

/* State machine context - tracks applied log index */
struct raft_state_machine {
    uint64_t last_applied_index;    /* Last applied log index */
    uint64_t last_applied_term;     /* Term of last applied entry */
    bool recovering;                /* True during recovery/replay */
};

/* ============================================================
 * State Machine Initialization
 * ============================================================ */

/**
 * Initialize the raft state machine
 * @return 0 on success, error code otherwise
 */
int raft_state_machine_init(void);

/**
 * Cleanup the state machine
 */
void raft_state_machine_cleanup(void);

/**
 * Set recovery mode (disables certain side effects during replay)
 * @param recovering True to enable recovery mode
 */
void raft_state_machine_set_recovering(bool recovering);

/**
 * Check if state machine is in recovery mode
 * @return True if recovering
 */
bool raft_state_machine_is_recovering(void);

/* ============================================================
 * Entry Application
 * ============================================================ */

/**
 * Apply a committed raft entry to the Mosquitto state
 * This is the main entry point called by the raft library
 * @param entry_data Serialized entry data
 * @param entry_len Length of entry data
 * @param log_index Log index of this entry
 * @param log_term Log term of this entry
 * @return 0 on success, error code otherwise
 */
int raft_state_machine_apply(const uint8_t *entry_data, size_t entry_len,
                             uint64_t log_index, uint64_t log_term);

/**
 * Get the last applied log index
 * @return Last applied index
 */
uint64_t raft_state_machine_get_last_applied(void);

/* ============================================================
 * Individual Apply Functions (internal use)
 * These apply specific entry types to Mosquitto state
 * ============================================================ */

/**
 * Apply a client connect entry (create/resume session)
 */
int raft_apply_client_connect(const char *client_id, const char *username,
                              uint32_t session_expiry, uint8_t protocol,
                              bool clean_start);

/**
 * Apply a client disconnect entry (mark session offline)
 */
int raft_apply_client_disconnect(const char *client_id);

/**
 * Apply a session delete entry (remove session)
 */
int raft_apply_session_delete(const char *client_id);

/**
 * Apply a subscribe entry (add subscription)
 * Note: This creates/updates the subscription without the context's socket
 */
int raft_apply_subscribe(const char *client_id, const char *topic,
                         uint8_t qos, uint32_t identifier, uint8_t options);

/**
 * Apply an unsubscribe entry (remove subscription)
 */
int raft_apply_unsubscribe(const char *client_id, const char *topic);

/**
 * Apply a retain store entry (store retained message)
 */
int raft_apply_retain_store(const char *topic, const char *source_id,
                            const void *payload, uint32_t payloadlen,
                            uint8_t qos, uint32_t expiry_time);

/**
 * Apply a retain clear entry (clear retained message)
 */
int raft_apply_retain_clear(const char *topic);

/**
 * Apply a message queue entry (queue message for offline client)
 */
int raft_apply_msg_queue(const char *client_id, const char *topic,
                         const void *payload, uint32_t payloadlen,
                         uint16_t mid, uint8_t qos, bool retain,
                         uint32_t expiry_time);

/**
 * Apply a message acknowledge entry (mark message delivered)
 */
int raft_apply_msg_ack(const char *client_id, uint16_t mid);

/**
 * Apply a will set entry (store will message for client)
 */
int raft_apply_will_set(const char *client_id, const char *topic,
                        const void *payload, uint32_t payloadlen,
                        uint8_t qos, bool retain,
                        uint32_t will_delay, uint32_t expiry);

/**
 * Apply a will clear entry (clear will message for client)
 */
int raft_apply_will_clear(const char *client_id);

/**
 * Apply an inflight add entry (add message to inflight queue)
 */
int raft_apply_inflight_add(const char *client_id, const char *topic,
                            const void *payload, uint32_t payloadlen,
                            uint16_t mid, uint8_t qos, bool retain,
                            uint8_t direction, uint8_t state, uint32_t expiry);

/**
 * Apply an inflight update entry (update inflight message state)
 */
int raft_apply_inflight_update(const char *client_id, uint16_t mid,
                               uint8_t direction, uint8_t new_state);

/**
 * Apply an inflight delete entry (remove message from inflight)
 */
int raft_apply_inflight_del(const char *client_id, uint16_t mid, uint8_t direction);

/* ============================================================
 * Snapshot Support
 * ============================================================ */

/**
 * Create a snapshot of the current state machine state
 * @param snapshot_data Output buffer for snapshot data
 * @param snapshot_len Output length of snapshot
 * @param last_index Output last included log index
 * @param last_term Output last included log term
 * @return 0 on success, error code otherwise
 */
int raft_state_machine_create_snapshot(uint8_t **snapshot_data, size_t *snapshot_len,
                                       uint64_t *last_index, uint64_t *last_term);

/**
 * Restore state machine from a snapshot
 * @param snapshot_data Snapshot data
 * @param snapshot_len Length of snapshot data
 * @param last_index Last included log index
 * @param last_term Last included log term
 * @return 0 on success, error code otherwise
 */
int raft_state_machine_restore_snapshot(const uint8_t *snapshot_data, size_t snapshot_len,
                                        uint64_t last_index, uint64_t last_term);

#endif /* WITH_CLUSTER */

#endif /* RAFT_STATE_MACHINE_H */

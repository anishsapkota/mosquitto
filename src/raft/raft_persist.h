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

Raft Persistence - Persistent storage for raft state (term, vote, log entries)
*/

#ifndef RAFT_PERSIST_H
#define RAFT_PERSIST_H

#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>

#ifdef WITH_CLUSTER

/* Persistent state header (stored at beginning of state file) */
struct raft_persist_header {
    uint32_t magic;             /* Magic number: 0x52505354 "RPST" */
    uint32_t version;           /* File format version */
    uint64_t current_term;      /* Latest term server has seen */
    int32_t voted_for;          /* Node ID that received vote in current term, -1 if none */
    uint32_t reserved;
};

#define RAFT_PERSIST_MAGIC 0x52505354

/* Log entry as stored on disk */
struct raft_persist_entry {
    uint64_t index;             /* Log index */
    uint64_t term;              /* Term when entry was received */
    uint32_t data_len;          /* Length of entry data */
    uint32_t crc32;             /* CRC32 of entry data */
    /* Followed by entry data */
};

/* Snapshot metadata header */
struct raft_snapshot_header {
    uint32_t magic;             /* Magic number: 0x52534E50 "RSNP" */
    uint32_t version;           /* Snapshot format version */
    uint64_t last_included_index;
    uint64_t last_included_term;
    uint64_t data_len;          /* Length of snapshot data */
    uint32_t crc32;             /* CRC32 of snapshot data */
    uint32_t reserved;
};

#define RAFT_SNAPSHOT_MAGIC 0x52534E50

/* ============================================================
 * Persistence Initialization
 * ============================================================ */

/**
 * Initialize raft persistence
 * @param data_dir Directory for storing raft state
 * @return 0 on success, error code otherwise
 */
int raft_persist_init(const char *data_dir);

/**
 * Cleanup persistence
 */
void raft_persist_cleanup(void);

/* ============================================================
 * Persistent State (Term, Vote)
 * ============================================================ */

/**
 * Load persistent state from disk
 * @param term Output: current term
 * @param voted_for Output: voted for node (-1 if none)
 * @return 0 on success, error code otherwise
 */
int raft_persist_load_state(uint64_t *term, int *voted_for);

/**
 * Save persistent state to disk
 * @param term Current term
 * @param voted_for Node voted for (-1 if none)
 * @return 0 on success, error code otherwise
 */
int raft_persist_save_state(uint64_t term, int voted_for);

/**
 * Update term (persisted immediately)
 * @param term New term
 * @return 0 on success, error code otherwise
 */
int raft_persist_set_term(uint64_t term);

/**
 * Update voted_for (persisted immediately)
 * @param node_id Node voted for
 * @return 0 on success, error code otherwise
 */
int raft_persist_set_voted_for(int node_id);

/* ============================================================
 * Log Persistence
 * ============================================================ */

/**
 * Get the first log index (may be > 1 if log was compacted)
 * @return First log index
 */
uint64_t raft_persist_get_first_index(void);

/**
 * Get the last log index
 * @return Last log index, or 0 if log is empty
 */
uint64_t raft_persist_get_last_index(void);

/**
 * Append an entry to the log
 * @param index Entry index
 * @param term Entry term
 * @param data Entry data
 * @param data_len Length of entry data
 * @return 0 on success, error code otherwise
 */
int raft_persist_append_entry(uint64_t index, uint64_t term,
                              const uint8_t *data, size_t data_len);

/**
 * Read an entry from the log
 * @param index Entry index
 * @param term Output: entry term
 * @param data Output: entry data (caller must free)
 * @param data_len Output: length of entry data
 * @return 0 on success, error code otherwise
 */
int raft_persist_read_entry(uint64_t index, uint64_t *term,
                            uint8_t **data, size_t *data_len);

/**
 * Delete entries from index onwards (for log truncation)
 * @param from_index First index to delete
 * @return 0 on success, error code otherwise
 */
int raft_persist_truncate_log(uint64_t from_index);

/**
 * Delete entries up to and including index (for log compaction)
 * @param to_index Last index to delete
 * @return 0 on success, error code otherwise
 */
int raft_persist_compact_log(uint64_t to_index);

/**
 * Sync log to disk
 * @return 0 on success, error code otherwise
 */
int raft_persist_sync_log(void);

/* ============================================================
 * Snapshot Persistence
 * ============================================================ */

/**
 * Save a snapshot
 * @param last_index Last included log index
 * @param last_term Last included log term
 * @param data Snapshot data
 * @param data_len Length of snapshot data
 * @return 0 on success, error code otherwise
 */
int raft_persist_save_snapshot(uint64_t last_index, uint64_t last_term,
                               const uint8_t *data, size_t data_len);

/**
 * Load the latest snapshot
 * @param last_index Output: last included log index
 * @param last_term Output: last included log term
 * @param data Output: snapshot data (caller must free)
 * @param data_len Output: length of snapshot data
 * @return 0 on success, MOSQ_ERR_NOT_FOUND if no snapshot, error otherwise
 */
int raft_persist_load_snapshot(uint64_t *last_index, uint64_t *last_term,
                               uint8_t **data, size_t *data_len);

/**
 * Check if a snapshot exists
 * @return true if snapshot exists
 */
bool raft_persist_has_snapshot(void);

/**
 * Get snapshot metadata without loading data
 * @param last_index Output: last included log index
 * @param last_term Output: last included log term
 * @return 0 on success, error otherwise
 */
int raft_persist_get_snapshot_info(uint64_t *last_index, uint64_t *last_term);

#endif /* WITH_CLUSTER */

#endif /* RAFT_PERSIST_H */

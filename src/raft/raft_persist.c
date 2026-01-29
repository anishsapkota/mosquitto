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

Raft Persistence - Implementation of persistent storage for raft state
*/

#include "config.h"

#ifdef WITH_CLUSTER

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>

#include "raft_persist.h"
#include "mosquitto_broker_internal.h"
#include "memory_mosq.h"

#define RAFT_STATE_FILE "raft_state.dat"
#define RAFT_LOG_FILE "raft_log.dat"
#define RAFT_SNAPSHOT_FILE "raft_snapshot.dat"
#define RAFT_PERSIST_VERSION 1

/* File paths */
static char *state_file_path = NULL;
static char *log_file_path = NULL;
static char *snapshot_file_path = NULL;

/* Cached state */
static uint64_t current_term = 0;
static int voted_for = -1;
static uint64_t first_log_index = 1;
static uint64_t last_log_index = 0;
static FILE *log_file = NULL;

/* Simple CRC32 for data integrity */
static uint32_t crc32_table[256];
static bool crc32_initialized = false;

static void crc32_init(void)
{
    if (crc32_initialized) return;

    for (uint32_t i = 0; i < 256; i++) {
        uint32_t c = i;
        for (int j = 0; j < 8; j++) {
            c = (c & 1) ? (0xEDB88320 ^ (c >> 1)) : (c >> 1);
        }
        crc32_table[i] = c;
    }
    crc32_initialized = true;
}

static uint32_t crc32_calc(const uint8_t *data, size_t len)
{
    uint32_t crc = 0xFFFFFFFF;
    for (size_t i = 0; i < len; i++) {
        crc = crc32_table[(crc ^ data[i]) & 0xFF] ^ (crc >> 8);
    }
    return crc ^ 0xFFFFFFFF;
}

/* Helper to build file path */
static char *build_path(const char *data_dir, const char *filename)
{
    size_t len = strlen(data_dir) + strlen(filename) + 2;
    char *path = mosquitto__malloc(len);
    if (!path) return NULL;
    snprintf(path, len, "%s/%s", data_dir, filename);
    return path;
}

/* Ensure directory exists */
static int ensure_directory(const char *path)
{
    struct stat st;
    if (stat(path, &st) == 0) {
        if (S_ISDIR(st.st_mode)) {
            return 0;
        }
        return -1; /* Exists but not a directory */
    }
    /* Try to create */
    if (mkdir(path, 0755) == 0) {
        return 0;
    }
    return -1;
}


/* ============================================================
 * Initialization / Cleanup
 * ============================================================ */

int raft_persist_init(const char *data_dir)
{
    crc32_init();

    if (!data_dir || strlen(data_dir) == 0) {
        log__printf(NULL, MOSQ_LOG_ERR, "Raft: No data directory specified");
        return MOSQ_ERR_INVAL;
    }

    /* Ensure data directory exists */
    if (ensure_directory(data_dir) < 0) {
        log__printf(NULL, MOSQ_LOG_ERR, "Raft: Cannot create data directory %s", data_dir);
        return MOSQ_ERR_INVAL;
    }

    /* Build file paths */
    state_file_path = build_path(data_dir, RAFT_STATE_FILE);
    log_file_path = build_path(data_dir, RAFT_LOG_FILE);
    snapshot_file_path = build_path(data_dir, RAFT_SNAPSHOT_FILE);

    if (!state_file_path || !log_file_path || !snapshot_file_path) {
        raft_persist_cleanup();
        return MOSQ_ERR_NOMEM;
    }

    /* Load existing state if present */
    uint64_t loaded_term;
    int loaded_vote;
    if (raft_persist_load_state(&loaded_term, &loaded_vote) == 0) {
        current_term = loaded_term;
        voted_for = loaded_vote;
    }

    /* Open or create log file */
    log_file = fopen(log_file_path, "a+b");
    if (!log_file) {
        log__printf(NULL, MOSQ_LOG_ERR, "Raft: Cannot open log file %s: %s",
                    log_file_path, strerror(errno));
        raft_persist_cleanup();
        return MOSQ_ERR_UNKNOWN;
    }

    /* Scan log file to determine first/last index */
    fseek(log_file, 0, SEEK_SET);
    first_log_index = 1;
    last_log_index = 0;

    struct raft_persist_entry entry;
    while (fread(&entry, sizeof(entry), 1, log_file) == 1) {
        if (first_log_index == 1 && last_log_index == 0) {
            first_log_index = entry.index;
        }
        last_log_index = entry.index;

        /* Skip entry data */
        fseek(log_file, entry.data_len, SEEK_CUR);
    }

    /* Check for snapshot and adjust first_log_index */
    uint64_t snap_index, snap_term;
    if (raft_persist_get_snapshot_info(&snap_index, &snap_term) == 0) {
        if (snap_index >= first_log_index) {
            first_log_index = snap_index + 1;
        }
    }

    log__printf(NULL, MOSQ_LOG_INFO, "Raft: Persistence initialized, term=%lu, log=[%lu,%lu]",
                (unsigned long)current_term, (unsigned long)first_log_index,
                (unsigned long)last_log_index);

    return MOSQ_ERR_SUCCESS;
}


void raft_persist_cleanup(void)
{
    if (log_file) {
        fclose(log_file);
        log_file = NULL;
    }

    mosquitto__free(state_file_path);
    mosquitto__free(log_file_path);
    mosquitto__free(snapshot_file_path);
    state_file_path = NULL;
    log_file_path = NULL;
    snapshot_file_path = NULL;
}


/* ============================================================
 * State Persistence
 * ============================================================ */

int raft_persist_load_state(uint64_t *term, int *voted_for_out)
{
    FILE *f = fopen(state_file_path, "rb");
    if (!f) {
        /* No state file yet - use defaults */
        *term = 0;
        *voted_for_out = -1;
        return MOSQ_ERR_SUCCESS;
    }

    struct raft_persist_header header;
    if (fread(&header, sizeof(header), 1, f) != 1) {
        fclose(f);
        return MOSQ_ERR_UNKNOWN;
    }

    if (header.magic != RAFT_PERSIST_MAGIC) {
        fclose(f);
        log__printf(NULL, MOSQ_LOG_ERR, "Raft: Invalid state file magic");
        return MOSQ_ERR_INVAL;
    }

    *term = header.current_term;
    *voted_for_out = header.voted_for;

    fclose(f);
    return MOSQ_ERR_SUCCESS;
}


int raft_persist_save_state(uint64_t term, int voted_for_val)
{
    char tmp_path[PATH_MAX];
    snprintf(tmp_path, sizeof(tmp_path), "%s.tmp", state_file_path);

    FILE *f = fopen(tmp_path, "wb");
    if (!f) {
        log__printf(NULL, MOSQ_LOG_ERR, "Raft: Cannot create state file: %s", strerror(errno));
        return MOSQ_ERR_UNKNOWN;
    }

    struct raft_persist_header header;
    header.magic = RAFT_PERSIST_MAGIC;
    header.version = RAFT_PERSIST_VERSION;
    header.current_term = term;
    header.voted_for = voted_for_val;
    header.reserved = 0;

    if (fwrite(&header, sizeof(header), 1, f) != 1) {
        fclose(f);
        unlink(tmp_path);
        return MOSQ_ERR_UNKNOWN;
    }

    fflush(f);
    fsync(fileno(f));
    fclose(f);

    /* Atomic rename */
    if (rename(tmp_path, state_file_path) < 0) {
        unlink(tmp_path);
        return MOSQ_ERR_UNKNOWN;
    }

    current_term = term;
    voted_for = voted_for_val;

    return MOSQ_ERR_SUCCESS;
}


int raft_persist_set_term(uint64_t term)
{
    return raft_persist_save_state(term, voted_for);
}


int raft_persist_set_voted_for(int node_id)
{
    return raft_persist_save_state(current_term, node_id);
}


/* ============================================================
 * Log Persistence
 * ============================================================ */

uint64_t raft_persist_get_first_index(void)
{
    return first_log_index;
}


uint64_t raft_persist_get_last_index(void)
{
    return last_log_index;
}


int raft_persist_append_entry(uint64_t index, uint64_t term,
                              const uint8_t *data, size_t data_len)
{
    if (!log_file) {
        return MOSQ_ERR_UNKNOWN;
    }

    /* Seek to end of file */
    fseek(log_file, 0, SEEK_END);

    struct raft_persist_entry entry;
    entry.index = index;
    entry.term = term;
    entry.data_len = (uint32_t)data_len;
    entry.crc32 = crc32_calc(data, data_len);

    if (fwrite(&entry, sizeof(entry), 1, log_file) != 1) {
        return MOSQ_ERR_UNKNOWN;
    }

    if (data_len > 0 && fwrite(data, data_len, 1, log_file) != 1) {
        return MOSQ_ERR_UNKNOWN;
    }

    /* Critical: fsync to ensure durability before acknowledging */
    fflush(log_file);
    fsync(fileno(log_file));

    if (last_log_index == 0) {
        first_log_index = index;
    }
    last_log_index = index;

    return MOSQ_ERR_SUCCESS;
}


int raft_persist_read_entry(uint64_t index, uint64_t *term,
                            uint8_t **data, size_t *data_len)
{
    if (!log_file || index < first_log_index || index > last_log_index) {
        return MOSQ_ERR_NOT_FOUND;
    }

    /* Scan from beginning to find the entry */
    fseek(log_file, 0, SEEK_SET);

    struct raft_persist_entry entry;
    while (fread(&entry, sizeof(entry), 1, log_file) == 1) {
        if (entry.index == index) {
            *term = entry.term;
            *data_len = entry.data_len;

            if (entry.data_len > 0) {
                *data = mosquitto__malloc(entry.data_len);
                if (!*data) {
                    return MOSQ_ERR_NOMEM;
                }
                if (fread(*data, entry.data_len, 1, log_file) != 1) {
                    mosquitto__free(*data);
                    *data = NULL;
                    return MOSQ_ERR_UNKNOWN;
                }

                /* Verify CRC */
                if (crc32_calc(*data, entry.data_len) != entry.crc32) {
                    log__printf(NULL, MOSQ_LOG_ERR, "Raft: CRC mismatch for log entry %lu",
                                (unsigned long)index);
                    mosquitto__free(*data);
                    *data = NULL;
                    return MOSQ_ERR_UNKNOWN;
                }
            } else {
                *data = NULL;
            }

            return MOSQ_ERR_SUCCESS;
        }

        /* Skip entry data */
        fseek(log_file, entry.data_len, SEEK_CUR);
    }

    return MOSQ_ERR_NOT_FOUND;
}


int raft_persist_truncate_log(uint64_t from_index)
{
    if (!log_file) {
        return MOSQ_ERR_UNKNOWN;
    }

    if (from_index > last_log_index) {
        return MOSQ_ERR_SUCCESS; /* Nothing to truncate */
    }

    /* Create new log file without entries >= from_index */
    char tmp_path[PATH_MAX];
    snprintf(tmp_path, sizeof(tmp_path), "%s.tmp", log_file_path);

    FILE *new_log = fopen(tmp_path, "wb");
    if (!new_log) {
        return MOSQ_ERR_UNKNOWN;
    }

    fseek(log_file, 0, SEEK_SET);

    struct raft_persist_entry entry;
    uint8_t *buf = NULL;
    size_t buf_size = 0;

    while (fread(&entry, sizeof(entry), 1, log_file) == 1) {
        if (entry.index >= from_index) {
            break;
        }

        /* Copy entry to new file */
        if (fwrite(&entry, sizeof(entry), 1, new_log) != 1) {
            fclose(new_log);
            unlink(tmp_path);
            mosquitto__free(buf);
            return MOSQ_ERR_UNKNOWN;
        }

        if (entry.data_len > 0) {
            if (entry.data_len > buf_size) {
                uint8_t *new_buf = mosquitto__realloc(buf, entry.data_len);
                if (!new_buf) {
                    fclose(new_log);
                    unlink(tmp_path);
                    mosquitto__free(buf);
                    return MOSQ_ERR_NOMEM;
                }
                buf = new_buf;
                buf_size = entry.data_len;
            }

            if (fread(buf, entry.data_len, 1, log_file) != 1 ||
                fwrite(buf, entry.data_len, 1, new_log) != 1) {
                fclose(new_log);
                unlink(tmp_path);
                mosquitto__free(buf);
                return MOSQ_ERR_UNKNOWN;
            }
        }

        last_log_index = entry.index;
    }

    mosquitto__free(buf);
    fflush(new_log);
    fsync(fileno(new_log));
    fclose(new_log);
    fclose(log_file);

    /* Replace old log with new */
    if (rename(tmp_path, log_file_path) < 0) {
        unlink(tmp_path);
        log_file = fopen(log_file_path, "a+b");
        return MOSQ_ERR_UNKNOWN;
    }

    log_file = fopen(log_file_path, "a+b");
    if (!log_file) {
        return MOSQ_ERR_UNKNOWN;
    }

    if (from_index <= first_log_index) {
        first_log_index = 1;
        last_log_index = 0;
    } else {
        last_log_index = from_index - 1;
    }

    return MOSQ_ERR_SUCCESS;
}


int raft_persist_compact_log(uint64_t to_index)
{
    if (!log_file) {
        return MOSQ_ERR_UNKNOWN;
    }

    if (to_index < first_log_index) {
        return MOSQ_ERR_SUCCESS; /* Nothing to compact */
    }

    /* Similar to truncate but removes entries <= to_index */
    char tmp_path[PATH_MAX];
    snprintf(tmp_path, sizeof(tmp_path), "%s.tmp", log_file_path);

    FILE *new_log = fopen(tmp_path, "wb");
    if (!new_log) {
        return MOSQ_ERR_UNKNOWN;
    }

    fseek(log_file, 0, SEEK_SET);

    struct raft_persist_entry entry;
    uint8_t *buf = NULL;
    size_t buf_size = 0;
    uint64_t new_first_index = 0;

    while (fread(&entry, sizeof(entry), 1, log_file) == 1) {
        if (entry.index > to_index) {
            /* Keep this entry */
            if (new_first_index == 0) {
                new_first_index = entry.index;
            }

            if (fwrite(&entry, sizeof(entry), 1, new_log) != 1) {
                fclose(new_log);
                unlink(tmp_path);
                mosquitto__free(buf);
                return MOSQ_ERR_UNKNOWN;
            }

            if (entry.data_len > 0) {
                if (entry.data_len > buf_size) {
                    uint8_t *new_buf = mosquitto__realloc(buf, entry.data_len);
                    if (!new_buf) {
                        fclose(new_log);
                        unlink(tmp_path);
                        mosquitto__free(buf);
                        return MOSQ_ERR_NOMEM;
                    }
                    buf = new_buf;
                    buf_size = entry.data_len;
                }

                if (fread(buf, entry.data_len, 1, log_file) != 1 ||
                    fwrite(buf, entry.data_len, 1, new_log) != 1) {
                    fclose(new_log);
                    unlink(tmp_path);
                    mosquitto__free(buf);
                    return MOSQ_ERR_UNKNOWN;
                }
            }
        } else {
            /* Skip this entry */
            fseek(log_file, entry.data_len, SEEK_CUR);
        }
    }

    mosquitto__free(buf);
    fflush(new_log);
    fsync(fileno(new_log));
    fclose(new_log);
    fclose(log_file);

    if (rename(tmp_path, log_file_path) < 0) {
        unlink(tmp_path);
        log_file = fopen(log_file_path, "a+b");
        return MOSQ_ERR_UNKNOWN;
    }

    log_file = fopen(log_file_path, "a+b");
    if (!log_file) {
        return MOSQ_ERR_UNKNOWN;
    }

    first_log_index = new_first_index > 0 ? new_first_index : to_index + 1;

    return MOSQ_ERR_SUCCESS;
}


int raft_persist_sync_log(void)
{
    if (!log_file) {
        return MOSQ_ERR_UNKNOWN;
    }
    fflush(log_file);
    fsync(fileno(log_file));
    return MOSQ_ERR_SUCCESS;
}


/* ============================================================
 * Snapshot Persistence
 * ============================================================ */

int raft_persist_save_snapshot(uint64_t last_index, uint64_t last_term,
                               const uint8_t *data, size_t data_len)
{
    char tmp_path[PATH_MAX];
    snprintf(tmp_path, sizeof(tmp_path), "%s.tmp", snapshot_file_path);

    FILE *f = fopen(tmp_path, "wb");
    if (!f) {
        return MOSQ_ERR_UNKNOWN;
    }

    struct raft_snapshot_header header;
    header.magic = RAFT_SNAPSHOT_MAGIC;
    header.version = RAFT_PERSIST_VERSION;
    header.last_included_index = last_index;
    header.last_included_term = last_term;
    header.data_len = data_len;
    header.crc32 = crc32_calc(data, data_len);
    header.reserved = 0;

    if (fwrite(&header, sizeof(header), 1, f) != 1) {
        fclose(f);
        unlink(tmp_path);
        return MOSQ_ERR_UNKNOWN;
    }

    if (data_len > 0 && fwrite(data, data_len, 1, f) != 1) {
        fclose(f);
        unlink(tmp_path);
        return MOSQ_ERR_UNKNOWN;
    }

    fflush(f);
    fsync(fileno(f));
    fclose(f);

    if (rename(tmp_path, snapshot_file_path) < 0) {
        unlink(tmp_path);
        return MOSQ_ERR_UNKNOWN;
    }

    /* Compact log after snapshot */
    raft_persist_compact_log(last_index);

    return MOSQ_ERR_SUCCESS;
}


int raft_persist_load_snapshot(uint64_t *last_index, uint64_t *last_term,
                               uint8_t **data, size_t *data_len)
{
    FILE *f = fopen(snapshot_file_path, "rb");
    if (!f) {
        return MOSQ_ERR_NOT_FOUND;
    }

    struct raft_snapshot_header header;
    if (fread(&header, sizeof(header), 1, f) != 1) {
        fclose(f);
        return MOSQ_ERR_UNKNOWN;
    }

    if (header.magic != RAFT_SNAPSHOT_MAGIC) {
        fclose(f);
        return MOSQ_ERR_INVAL;
    }

    *last_index = header.last_included_index;
    *last_term = header.last_included_term;
    *data_len = header.data_len;

    if (header.data_len > 0) {
        *data = mosquitto__malloc(header.data_len);
        if (!*data) {
            fclose(f);
            return MOSQ_ERR_NOMEM;
        }

        if (fread(*data, header.data_len, 1, f) != 1) {
            mosquitto__free(*data);
            *data = NULL;
            fclose(f);
            return MOSQ_ERR_UNKNOWN;
        }

        /* Verify CRC */
        if (crc32_calc(*data, header.data_len) != header.crc32) {
            log__printf(NULL, MOSQ_LOG_ERR, "Raft: Snapshot CRC mismatch");
            mosquitto__free(*data);
            *data = NULL;
            fclose(f);
            return MOSQ_ERR_UNKNOWN;
        }
    } else {
        *data = NULL;
    }

    fclose(f);
    return MOSQ_ERR_SUCCESS;
}


bool raft_persist_has_snapshot(void)
{
    struct stat st;
    return (stat(snapshot_file_path, &st) == 0);
}


int raft_persist_get_snapshot_info(uint64_t *last_index, uint64_t *last_term)
{
    FILE *f = fopen(snapshot_file_path, "rb");
    if (!f) {
        return MOSQ_ERR_NOT_FOUND;
    }

    struct raft_snapshot_header header;
    if (fread(&header, sizeof(header), 1, f) != 1) {
        fclose(f);
        return MOSQ_ERR_UNKNOWN;
    }

    fclose(f);

    if (header.magic != RAFT_SNAPSHOT_MAGIC) {
        return MOSQ_ERR_INVAL;
    }

    *last_index = header.last_included_index;
    *last_term = header.last_included_term;

    return MOSQ_ERR_SUCCESS;
}

#endif /* WITH_CLUSTER */

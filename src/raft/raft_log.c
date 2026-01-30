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

Raft Log - Log entry serialization/deserialization implementation
*/

#include "config.h"

#ifdef WITH_CLUSTER

#include <string.h>
#include <stdlib.h>

#include "raft_log.h"
#include "memory_mosq.h"

#define RAFT_LOG_VERSION 1

/* Helper to write a uint16 in network byte order */
static void write_uint16(uint8_t *buf, uint16_t val)
{
    buf[0] = (val >> 8) & 0xFF;
    buf[1] = val & 0xFF;
}

/* Helper to read a uint16 from network byte order */
static uint16_t read_uint16(const uint8_t *buf)
{
    return ((uint16_t)buf[0] << 8) | buf[1];
}

/* Helper to write a uint32 in network byte order */
static void write_uint32(uint8_t *buf, uint32_t val)
{
    buf[0] = (val >> 24) & 0xFF;
    buf[1] = (val >> 16) & 0xFF;
    buf[2] = (val >> 8) & 0xFF;
    buf[3] = val & 0xFF;
}

/* Helper to read a uint32 from network byte order */
static uint32_t read_uint32(const uint8_t *buf)
{
    return ((uint32_t)buf[0] << 24) | ((uint32_t)buf[1] << 16) |
           ((uint32_t)buf[2] << 8) | buf[3];
}

/* Write header to buffer */
static void write_header(uint8_t *buf, uint8_t type, uint32_t data_len)
{
    buf[0] = type;
    buf[1] = RAFT_LOG_VERSION;
    buf[2] = 0; /* reserved */
    buf[3] = 0;
    write_uint32(buf + 4, data_len);
}

/* Read and validate header */
static int read_header(const uint8_t *buf, size_t buf_len, uint8_t *type, uint32_t *data_len)
{
    if (buf_len < sizeof(struct raft_entry_header)) {
        return -1;
    }
    *type = buf[0];
    /* version = buf[1] - currently ignored for forward compat */
    *data_len = read_uint32(buf + 4);
    return 0;
}


/* ============================================================
 * Serialization Functions
 * ============================================================ */

int raft_log_serialize_client_connect(const char *client_id, const char *username,
                                      uint32_t session_expiry, uint8_t protocol,
                                      bool clean_start, uint8_t *buf, size_t buf_len)
{
    size_t client_id_len = client_id ? strlen(client_id) : 0;
    size_t username_len = username ? strlen(username) : 0;
    size_t total_len = sizeof(struct raft_entry_client_connect) + client_id_len + username_len;

    if (buf == NULL) {
        return (int)total_len;
    }
    if (buf_len < total_len) {
        return -1;
    }

    uint8_t *p = buf;

    /* Header */
    write_header(p, MOSQ_RAFT_CLIENT_CONNECT, (uint32_t)(total_len - sizeof(struct raft_entry_header)));
    p += sizeof(struct raft_entry_header);

    /* Entry-specific fields */
    write_uint32(p, session_expiry);
    p += 4;
    write_uint16(p, (uint16_t)client_id_len);
    p += 2;
    write_uint16(p, (uint16_t)username_len);
    p += 2;
    *p++ = protocol;
    *p++ = clean_start ? 1 : 0;
    *p++ = 0; /* reserved */
    *p++ = 0;

    /* Variable data */
    if (client_id_len > 0) {
        memcpy(p, client_id, client_id_len);
        p += client_id_len;
    }
    if (username_len > 0) {
        memcpy(p, username, username_len);
        p += username_len;
    }

    return (int)total_len;
}


int raft_log_serialize_client_disconnect(const char *client_id,
                                         uint8_t *buf, size_t buf_len)
{
    size_t client_id_len = client_id ? strlen(client_id) : 0;
    size_t total_len = sizeof(struct raft_entry_client_disconnect) + client_id_len;

    if (buf == NULL) {
        return (int)total_len;
    }
    if (buf_len < total_len) {
        return -1;
    }

    uint8_t *p = buf;
    write_header(p, MOSQ_RAFT_CLIENT_DISCONNECT, (uint32_t)(total_len - sizeof(struct raft_entry_header)));
    p += sizeof(struct raft_entry_header);

    write_uint16(p, (uint16_t)client_id_len);
    p += 2;
    *p++ = 0; /* reserved */
    *p++ = 0;

    if (client_id_len > 0) {
        memcpy(p, client_id, client_id_len);
    }

    return (int)total_len;
}


int raft_log_serialize_session_delete(const char *client_id,
                                      uint8_t *buf, size_t buf_len)
{
    size_t client_id_len = client_id ? strlen(client_id) : 0;
    size_t total_len = sizeof(struct raft_entry_session_delete) + client_id_len;

    if (buf == NULL) {
        return (int)total_len;
    }
    if (buf_len < total_len) {
        return -1;
    }

    uint8_t *p = buf;
    write_header(p, MOSQ_RAFT_SESSION_DELETE, (uint32_t)(total_len - sizeof(struct raft_entry_header)));
    p += sizeof(struct raft_entry_header);

    write_uint16(p, (uint16_t)client_id_len);
    p += 2;
    *p++ = 0;
    *p++ = 0;

    if (client_id_len > 0) {
        memcpy(p, client_id, client_id_len);
    }

    return (int)total_len;
}


int raft_log_serialize_subscribe(const char *client_id, const char *topic,
                                 uint8_t qos, uint32_t identifier, uint8_t options,
                                 uint8_t *buf, size_t buf_len)
{
    size_t client_id_len = client_id ? strlen(client_id) : 0;
    size_t topic_len = topic ? strlen(topic) : 0;
    size_t total_len = sizeof(struct raft_entry_subscribe) + client_id_len + topic_len;

    if (buf == NULL) {
        return (int)total_len;
    }
    if (buf_len < total_len) {
        return -1;
    }

    uint8_t *p = buf;
    write_header(p, MOSQ_RAFT_SUBSCRIBE, (uint32_t)(total_len - sizeof(struct raft_entry_header)));
    p += sizeof(struct raft_entry_header);

    write_uint32(p, identifier);
    p += 4;
    write_uint16(p, (uint16_t)client_id_len);
    p += 2;
    write_uint16(p, (uint16_t)topic_len);
    p += 2;
    *p++ = qos;
    *p++ = options;
    *p++ = 0;
    *p++ = 0;

    if (client_id_len > 0) {
        memcpy(p, client_id, client_id_len);
        p += client_id_len;
    }
    if (topic_len > 0) {
        memcpy(p, topic, topic_len);
    }

    return (int)total_len;
}


int raft_log_serialize_unsubscribe(const char *client_id, const char *topic,
                                   uint8_t *buf, size_t buf_len)
{
    size_t client_id_len = client_id ? strlen(client_id) : 0;
    size_t topic_len = topic ? strlen(topic) : 0;
    size_t total_len = sizeof(struct raft_entry_unsubscribe) + client_id_len + topic_len;

    if (buf == NULL) {
        return (int)total_len;
    }
    if (buf_len < total_len) {
        return -1;
    }

    uint8_t *p = buf;
    write_header(p, MOSQ_RAFT_UNSUBSCRIBE, (uint32_t)(total_len - sizeof(struct raft_entry_header)));
    p += sizeof(struct raft_entry_header);

    write_uint16(p, (uint16_t)client_id_len);
    p += 2;
    write_uint16(p, (uint16_t)topic_len);
    p += 2;

    if (client_id_len > 0) {
        memcpy(p, client_id, client_id_len);
        p += client_id_len;
    }
    if (topic_len > 0) {
        memcpy(p, topic, topic_len);
    }

    return (int)total_len;
}


int raft_log_serialize_retain_store(const char *topic, const char *source_id,
                                    const void *payload, uint32_t payloadlen,
                                    uint8_t qos, uint32_t expiry_time,
                                    uint8_t *buf, size_t buf_len)
{
    size_t topic_len = topic ? strlen(topic) : 0;
    size_t source_id_len = source_id ? strlen(source_id) : 0;
    size_t total_len = sizeof(struct raft_entry_retain_store) + topic_len + source_id_len + payloadlen;

    if (buf == NULL) {
        return (int)total_len;
    }
    if (buf_len < total_len) {
        return -1;
    }

    uint8_t *p = buf;
    write_header(p, MOSQ_RAFT_RETAIN_STORE, (uint32_t)(total_len - sizeof(struct raft_entry_header)));
    p += sizeof(struct raft_entry_header);

    write_uint32(p, payloadlen);
    p += 4;
    write_uint32(p, expiry_time);
    p += 4;
    write_uint16(p, (uint16_t)topic_len);
    p += 2;
    write_uint16(p, (uint16_t)source_id_len);
    p += 2;
    *p++ = qos;
    *p++ = 1; /* retain = true for retain_store */
    *p++ = 0;
    *p++ = 0;

    if (topic_len > 0) {
        memcpy(p, topic, topic_len);
        p += topic_len;
    }
    if (source_id_len > 0) {
        memcpy(p, source_id, source_id_len);
        p += source_id_len;
    }
    if (payloadlen > 0 && payload) {
        memcpy(p, payload, payloadlen);
    }

    return (int)total_len;
}


int raft_log_serialize_retain_clear(const char *topic,
                                    uint8_t *buf, size_t buf_len)
{
    size_t topic_len = topic ? strlen(topic) : 0;
    size_t total_len = sizeof(struct raft_entry_retain_clear) + topic_len;

    if (buf == NULL) {
        return (int)total_len;
    }
    if (buf_len < total_len) {
        return -1;
    }

    uint8_t *p = buf;
    write_header(p, MOSQ_RAFT_RETAIN_CLEAR, (uint32_t)(total_len - sizeof(struct raft_entry_header)));
    p += sizeof(struct raft_entry_header);

    write_uint16(p, (uint16_t)topic_len);
    p += 2;
    *p++ = 0;
    *p++ = 0;

    if (topic_len > 0) {
        memcpy(p, topic, topic_len);
    }

    return (int)total_len;
}


int raft_log_serialize_msg_queue(const char *client_id, const char *topic,
                                 const void *payload, uint32_t payloadlen,
                                 uint16_t mid, uint8_t qos, bool retain,
                                 uint32_t expiry_time,
                                 uint8_t *buf, size_t buf_len)
{
    size_t client_id_len = client_id ? strlen(client_id) : 0;
    size_t topic_len = topic ? strlen(topic) : 0;
    size_t total_len = sizeof(struct raft_entry_msg_queue) + client_id_len + topic_len + payloadlen;

    if (buf == NULL) {
        return (int)total_len;
    }
    if (buf_len < total_len) {
        return -1;
    }

    uint8_t *p = buf;
    write_header(p, MOSQ_RAFT_MSG_QUEUE, (uint32_t)(total_len - sizeof(struct raft_entry_header)));
    p += sizeof(struct raft_entry_header);

    write_uint32(p, payloadlen);
    p += 4;
    write_uint32(p, expiry_time);
    p += 4;
    write_uint16(p, (uint16_t)client_id_len);
    p += 2;
    write_uint16(p, (uint16_t)topic_len);
    p += 2;
    write_uint16(p, mid);
    p += 2;
    *p++ = qos;
    *p++ = retain ? 1 : 0;

    if (client_id_len > 0) {
        memcpy(p, client_id, client_id_len);
        p += client_id_len;
    }
    if (topic_len > 0) {
        memcpy(p, topic, topic_len);
        p += topic_len;
    }
    if (payloadlen > 0 && payload) {
        memcpy(p, payload, payloadlen);
    }

    return (int)total_len;
}


int raft_log_serialize_msg_ack(const char *client_id, uint16_t mid,
                               uint8_t *buf, size_t buf_len)
{
    size_t client_id_len = client_id ? strlen(client_id) : 0;
    size_t total_len = sizeof(struct raft_entry_msg_ack) + client_id_len;

    if (buf == NULL) {
        return (int)total_len;
    }
    if (buf_len < total_len) {
        return -1;
    }

    uint8_t *p = buf;
    write_header(p, MOSQ_RAFT_MSG_ACK, (uint32_t)(total_len - sizeof(struct raft_entry_header)));
    p += sizeof(struct raft_entry_header);

    write_uint16(p, (uint16_t)client_id_len);
    p += 2;
    write_uint16(p, mid);
    p += 2;

    if (client_id_len > 0) {
        memcpy(p, client_id, client_id_len);
    }

    return (int)total_len;
}


/* ============================================================
 * Deserialization Functions
 * ============================================================ */

int raft_log_get_entry_type(const uint8_t *buf, size_t buf_len)
{
    if (buf_len < 1) {
        return -1;
    }
    return buf[0];
}


int raft_log_deserialize_client_connect(const uint8_t *buf, size_t buf_len,
                                        char **client_id, char **username,
                                        uint32_t *session_expiry, uint8_t *protocol,
                                        bool *clean_start)
{
    uint8_t type;
    uint32_t data_len;

    if (read_header(buf, buf_len, &type, &data_len) < 0) {
        return -1;
    }
    if (type != MOSQ_RAFT_CLIENT_CONNECT) {
        return -1;
    }

    const uint8_t *p = buf + sizeof(struct raft_entry_header);

    *session_expiry = read_uint32(p);
    p += 4;
    uint16_t client_id_len = read_uint16(p);
    p += 2;
    uint16_t username_len = read_uint16(p);
    p += 2;
    *protocol = *p++;
    *clean_start = (*p++ != 0);
    p += 2; /* reserved */

    /* Verify we have enough data */
    size_t expected_len = sizeof(struct raft_entry_client_connect) + client_id_len + username_len;
    if (buf_len < expected_len) {
        return -1;
    }

    *client_id = NULL;
    *username = NULL;

    if (client_id_len > 0) {
        *client_id = mosquitto__malloc(client_id_len + 1);
        if (!*client_id) return -1;
        memcpy(*client_id, p, client_id_len);
        (*client_id)[client_id_len] = '\0';
        p += client_id_len;
    }

    if (username_len > 0) {
        *username = mosquitto__malloc(username_len + 1);
        if (!*username) {
            mosquitto__free(*client_id);
            *client_id = NULL;
            return -1;
        }
        memcpy(*username, p, username_len);
        (*username)[username_len] = '\0';
    }

    return 0;
}


int raft_log_deserialize_client_disconnect(const uint8_t *buf, size_t buf_len,
                                           char **client_id)
{
    uint8_t type;
    uint32_t data_len;

    if (read_header(buf, buf_len, &type, &data_len) < 0) {
        return -1;
    }
    if (type != MOSQ_RAFT_CLIENT_DISCONNECT) {
        return -1;
    }

    const uint8_t *p = buf + sizeof(struct raft_entry_header);
    uint16_t client_id_len = read_uint16(p);
    p += 4; /* includes reserved */

    *client_id = NULL;
    if (client_id_len > 0) {
        *client_id = mosquitto__malloc(client_id_len + 1);
        if (!*client_id) return -1;
        memcpy(*client_id, p, client_id_len);
        (*client_id)[client_id_len] = '\0';
    }

    return 0;
}


int raft_log_deserialize_session_delete(const uint8_t *buf, size_t buf_len,
                                        char **client_id)
{
    uint8_t type;
    uint32_t data_len;

    if (read_header(buf, buf_len, &type, &data_len) < 0) {
        return -1;
    }
    if (type != MOSQ_RAFT_SESSION_DELETE) {
        return -1;
    }

    const uint8_t *p = buf + sizeof(struct raft_entry_header);
    uint16_t client_id_len = read_uint16(p);
    p += 4;

    *client_id = NULL;
    if (client_id_len > 0) {
        *client_id = mosquitto__malloc(client_id_len + 1);
        if (!*client_id) return -1;
        memcpy(*client_id, p, client_id_len);
        (*client_id)[client_id_len] = '\0';
    }

    return 0;
}


int raft_log_deserialize_subscribe(const uint8_t *buf, size_t buf_len,
                                   char **client_id, char **topic,
                                   uint8_t *qos, uint32_t *identifier,
                                   uint8_t *options)
{
    uint8_t type;
    uint32_t data_len;

    if (read_header(buf, buf_len, &type, &data_len) < 0) {
        return -1;
    }
    if (type != MOSQ_RAFT_SUBSCRIBE) {
        return -1;
    }

    const uint8_t *p = buf + sizeof(struct raft_entry_header);

    *identifier = read_uint32(p);
    p += 4;
    uint16_t client_id_len = read_uint16(p);
    p += 2;
    uint16_t topic_len = read_uint16(p);
    p += 2;
    *qos = *p++;
    *options = *p++;
    p += 2; /* reserved */

    *client_id = NULL;
    *topic = NULL;

    if (client_id_len > 0) {
        *client_id = mosquitto__malloc(client_id_len + 1);
        if (!*client_id) return -1;
        memcpy(*client_id, p, client_id_len);
        (*client_id)[client_id_len] = '\0';
        p += client_id_len;
    }

    if (topic_len > 0) {
        *topic = mosquitto__malloc(topic_len + 1);
        if (!*topic) {
            mosquitto__free(*client_id);
            *client_id = NULL;
            return -1;
        }
        memcpy(*topic, p, topic_len);
        (*topic)[topic_len] = '\0';
    }

    return 0;
}


int raft_log_deserialize_unsubscribe(const uint8_t *buf, size_t buf_len,
                                     char **client_id, char **topic)
{
    uint8_t type;
    uint32_t data_len;

    if (read_header(buf, buf_len, &type, &data_len) < 0) {
        return -1;
    }
    if (type != MOSQ_RAFT_UNSUBSCRIBE) {
        return -1;
    }

    const uint8_t *p = buf + sizeof(struct raft_entry_header);
    uint16_t client_id_len = read_uint16(p);
    p += 2;
    uint16_t topic_len = read_uint16(p);
    p += 2;

    *client_id = NULL;
    *topic = NULL;

    if (client_id_len > 0) {
        *client_id = mosquitto__malloc(client_id_len + 1);
        if (!*client_id) return -1;
        memcpy(*client_id, p, client_id_len);
        (*client_id)[client_id_len] = '\0';
        p += client_id_len;
    }

    if (topic_len > 0) {
        *topic = mosquitto__malloc(topic_len + 1);
        if (!*topic) {
            mosquitto__free(*client_id);
            *client_id = NULL;
            return -1;
        }
        memcpy(*topic, p, topic_len);
        (*topic)[topic_len] = '\0';
    }

    return 0;
}


int raft_log_deserialize_retain_store(const uint8_t *buf, size_t buf_len,
                                      char **topic, char **source_id,
                                      void **payload, uint32_t *payloadlen,
                                      uint8_t *qos, uint32_t *expiry_time)
{
    uint8_t type;
    uint32_t data_len;

    if (read_header(buf, buf_len, &type, &data_len) < 0) {
        return -1;
    }
    if (type != MOSQ_RAFT_RETAIN_STORE) {
        return -1;
    }

    const uint8_t *p = buf + sizeof(struct raft_entry_header);

    *payloadlen = read_uint32(p);
    p += 4;
    *expiry_time = read_uint32(p);
    p += 4;
    uint16_t topic_len = read_uint16(p);
    p += 2;
    uint16_t source_id_len = read_uint16(p);
    p += 2;
    *qos = *p++;
    p++; /* retain flag, always true for retain_store */
    p += 2; /* reserved */

    *topic = NULL;
    *source_id = NULL;
    *payload = NULL;

    if (topic_len > 0) {
        *topic = mosquitto__malloc(topic_len + 1);
        if (!*topic) return -1;
        memcpy(*topic, p, topic_len);
        (*topic)[topic_len] = '\0';
        p += topic_len;
    }

    if (source_id_len > 0) {
        *source_id = mosquitto__malloc(source_id_len + 1);
        if (!*source_id) {
            mosquitto__free(*topic);
            *topic = NULL;
            return -1;
        }
        memcpy(*source_id, p, source_id_len);
        (*source_id)[source_id_len] = '\0';
        p += source_id_len;
    }

    if (*payloadlen > 0) {
        *payload = mosquitto__malloc(*payloadlen);
        if (!*payload) {
            mosquitto__free(*topic);
            mosquitto__free(*source_id);
            *topic = NULL;
            *source_id = NULL;
            return -1;
        }
        memcpy(*payload, p, *payloadlen);
    }

    return 0;
}


int raft_log_deserialize_retain_clear(const uint8_t *buf, size_t buf_len,
                                      char **topic)
{
    uint8_t type;
    uint32_t data_len;

    if (read_header(buf, buf_len, &type, &data_len) < 0) {
        return -1;
    }
    if (type != MOSQ_RAFT_RETAIN_CLEAR) {
        return -1;
    }

    const uint8_t *p = buf + sizeof(struct raft_entry_header);
    uint16_t topic_len = read_uint16(p);
    p += 4;

    *topic = NULL;
    if (topic_len > 0) {
        *topic = mosquitto__malloc(topic_len + 1);
        if (!*topic) return -1;
        memcpy(*topic, p, topic_len);
        (*topic)[topic_len] = '\0';
    }

    return 0;
}


int raft_log_deserialize_msg_queue(const uint8_t *buf, size_t buf_len,
                                   char **client_id, char **topic,
                                   void **payload, uint32_t *payloadlen,
                                   uint16_t *mid, uint8_t *qos, bool *retain,
                                   uint32_t *expiry_time)
{
    uint8_t type;
    uint32_t data_len;

    if (read_header(buf, buf_len, &type, &data_len) < 0) {
        return -1;
    }
    if (type != MOSQ_RAFT_MSG_QUEUE) {
        return -1;
    }

    const uint8_t *p = buf + sizeof(struct raft_entry_header);

    *payloadlen = read_uint32(p);
    p += 4;
    *expiry_time = read_uint32(p);
    p += 4;
    uint16_t client_id_len = read_uint16(p);
    p += 2;
    uint16_t topic_len = read_uint16(p);
    p += 2;
    *mid = read_uint16(p);
    p += 2;
    *qos = *p++;
    *retain = (*p++ != 0);

    *client_id = NULL;
    *topic = NULL;
    *payload = NULL;

    if (client_id_len > 0) {
        *client_id = mosquitto__malloc(client_id_len + 1);
        if (!*client_id) return -1;
        memcpy(*client_id, p, client_id_len);
        (*client_id)[client_id_len] = '\0';
        p += client_id_len;
    }

    if (topic_len > 0) {
        *topic = mosquitto__malloc(topic_len + 1);
        if (!*topic) {
            mosquitto__free(*client_id);
            *client_id = NULL;
            return -1;
        }
        memcpy(*topic, p, topic_len);
        (*topic)[topic_len] = '\0';
        p += topic_len;
    }

    if (*payloadlen > 0) {
        *payload = mosquitto__malloc(*payloadlen);
        if (!*payload) {
            mosquitto__free(*client_id);
            mosquitto__free(*topic);
            *client_id = NULL;
            *topic = NULL;
            return -1;
        }
        memcpy(*payload, p, *payloadlen);
    }

    return 0;
}


int raft_log_deserialize_msg_ack(const uint8_t *buf, size_t buf_len,
                                 char **client_id, uint16_t *mid)
{
    uint8_t type;
    uint32_t data_len;

    if (read_header(buf, buf_len, &type, &data_len) < 0) {
        return -1;
    }
    if (type != MOSQ_RAFT_MSG_ACK) {
        return -1;
    }

    const uint8_t *p = buf + sizeof(struct raft_entry_header);
    uint16_t client_id_len = read_uint16(p);
    p += 2;
    *mid = read_uint16(p);
    p += 2;

    *client_id = NULL;
    if (client_id_len > 0) {
        *client_id = mosquitto__malloc(client_id_len + 1);
        if (!*client_id) return -1;
        memcpy(*client_id, p, client_id_len);
        (*client_id)[client_id_len] = '\0';
    }

    return 0;
}


int raft_log_serialize_will_set(const char *client_id, const char *topic,
                                const void *payload, uint32_t payloadlen,
                                uint8_t qos, bool retain,
                                uint32_t will_delay_interval,
                                uint32_t message_expiry_interval,
                                uint8_t *buf, size_t buf_len)
{
    size_t client_id_len = client_id ? strlen(client_id) : 0;
    size_t topic_len = topic ? strlen(topic) : 0;
    size_t total_len = sizeof(struct raft_entry_will_set) + client_id_len + topic_len + payloadlen;

    if (buf == NULL) {
        return (int)total_len;
    }
    if (buf_len < total_len) {
        return -1;
    }

    uint8_t *p = buf;
    write_header(p, MOSQ_RAFT_WILL_SET, (uint32_t)(total_len - sizeof(struct raft_entry_header)));
    p += sizeof(struct raft_entry_header);

    write_uint32(p, payloadlen);
    p += 4;
    write_uint32(p, will_delay_interval);
    p += 4;
    write_uint32(p, message_expiry_interval);
    p += 4;
    write_uint16(p, (uint16_t)client_id_len);
    p += 2;
    write_uint16(p, (uint16_t)topic_len);
    p += 2;
    *p++ = qos;
    *p++ = retain ? 1 : 0;
    *p++ = 0; /* reserved */
    *p++ = 0;

    if (client_id_len > 0) {
        memcpy(p, client_id, client_id_len);
        p += client_id_len;
    }
    if (topic_len > 0) {
        memcpy(p, topic, topic_len);
        p += topic_len;
    }
    if (payloadlen > 0 && payload) {
        memcpy(p, payload, payloadlen);
    }

    return (int)total_len;
}


int raft_log_serialize_will_clear(const char *client_id,
                                  uint8_t *buf, size_t buf_len)
{
    size_t client_id_len = client_id ? strlen(client_id) : 0;
    size_t total_len = sizeof(struct raft_entry_will_clear) + client_id_len;

    if (buf == NULL) {
        return (int)total_len;
    }
    if (buf_len < total_len) {
        return -1;
    }

    uint8_t *p = buf;
    write_header(p, MOSQ_RAFT_WILL_CLEAR, (uint32_t)(total_len - sizeof(struct raft_entry_header)));
    p += sizeof(struct raft_entry_header);

    write_uint16(p, (uint16_t)client_id_len);
    p += 2;
    *p++ = 0; /* reserved */
    *p++ = 0;

    if (client_id_len > 0) {
        memcpy(p, client_id, client_id_len);
    }

    return (int)total_len;
}


int raft_log_deserialize_will_set(const uint8_t *buf, size_t buf_len,
                                  char **client_id, char **topic,
                                  void **payload, uint32_t *payloadlen,
                                  uint8_t *qos, bool *retain,
                                  uint32_t *will_delay_interval,
                                  uint32_t *message_expiry_interval)
{
    uint8_t type;
    uint32_t data_len;

    if (read_header(buf, buf_len, &type, &data_len) < 0) {
        return -1;
    }
    if (type != MOSQ_RAFT_WILL_SET) {
        return -1;
    }

    const uint8_t *p = buf + sizeof(struct raft_entry_header);

    *payloadlen = read_uint32(p);
    p += 4;
    *will_delay_interval = read_uint32(p);
    p += 4;
    *message_expiry_interval = read_uint32(p);
    p += 4;
    uint16_t client_id_len = read_uint16(p);
    p += 2;
    uint16_t topic_len = read_uint16(p);
    p += 2;
    *qos = *p++;
    *retain = (*p++ != 0);
    p += 2; /* reserved */

    *client_id = NULL;
    *topic = NULL;
    *payload = NULL;

    if (client_id_len > 0) {
        *client_id = mosquitto__malloc(client_id_len + 1);
        if (!*client_id) return -1;
        memcpy(*client_id, p, client_id_len);
        (*client_id)[client_id_len] = '\0';
        p += client_id_len;
    }

    if (topic_len > 0) {
        *topic = mosquitto__malloc(topic_len + 1);
        if (!*topic) {
            mosquitto__free(*client_id);
            *client_id = NULL;
            return -1;
        }
        memcpy(*topic, p, topic_len);
        (*topic)[topic_len] = '\0';
        p += topic_len;
    }

    if (*payloadlen > 0) {
        *payload = mosquitto__malloc(*payloadlen);
        if (!*payload) {
            mosquitto__free(*client_id);
            mosquitto__free(*topic);
            *client_id = NULL;
            *topic = NULL;
            return -1;
        }
        memcpy(*payload, p, *payloadlen);
    }

    return 0;
}


int raft_log_deserialize_will_clear(const uint8_t *buf, size_t buf_len,
                                    char **client_id)
{
    uint8_t type;
    uint32_t data_len;

    if (read_header(buf, buf_len, &type, &data_len) < 0) {
        return -1;
    }
    if (type != MOSQ_RAFT_WILL_CLEAR) {
        return -1;
    }

    const uint8_t *p = buf + sizeof(struct raft_entry_header);
    uint16_t client_id_len = read_uint16(p);
    p += 4; /* includes reserved */

    *client_id = NULL;
    if (client_id_len > 0) {
        *client_id = mosquitto__malloc(client_id_len + 1);
        if (!*client_id) return -1;
        memcpy(*client_id, p, client_id_len);
        (*client_id)[client_id_len] = '\0';
    }

    return 0;
}


int raft_log_serialize_inflight_add(const char *client_id, const char *topic,
                                    const void *payload, uint32_t payloadlen,
                                    uint16_t mid, uint8_t qos, bool retain,
                                    uint8_t direction, uint8_t state,
                                    uint32_t expiry_time,
                                    uint8_t *buf, size_t buf_len)
{
    size_t client_id_len = client_id ? strlen(client_id) : 0;
    size_t topic_len = topic ? strlen(topic) : 0;
    size_t total_len = sizeof(struct raft_entry_inflight_add) + client_id_len + topic_len + payloadlen;

    if (buf == NULL) {
        return (int)total_len;
    }
    if (buf_len < total_len) {
        return -1;
    }

    uint8_t *p = buf;
    write_header(p, MOSQ_RAFT_INFLIGHT_ADD, (uint32_t)(total_len - sizeof(struct raft_entry_header)));
    p += sizeof(struct raft_entry_header);

    write_uint32(p, payloadlen);
    p += 4;
    write_uint32(p, expiry_time);
    p += 4;
    write_uint16(p, (uint16_t)client_id_len);
    p += 2;
    write_uint16(p, (uint16_t)topic_len);
    p += 2;
    write_uint16(p, mid);
    p += 2;
    *p++ = qos;
    *p++ = retain ? 1 : 0;
    *p++ = direction;
    *p++ = state;
    *p++ = 0; /* reserved */
    *p++ = 0;

    if (client_id_len > 0) {
        memcpy(p, client_id, client_id_len);
        p += client_id_len;
    }
    if (topic_len > 0) {
        memcpy(p, topic, topic_len);
        p += topic_len;
    }
    if (payloadlen > 0 && payload) {
        memcpy(p, payload, payloadlen);
    }

    return (int)total_len;
}


int raft_log_serialize_inflight_update(const char *client_id, uint16_t mid,
                                       uint8_t direction, uint8_t new_state,
                                       uint8_t *buf, size_t buf_len)
{
    size_t client_id_len = client_id ? strlen(client_id) : 0;
    size_t total_len = sizeof(struct raft_entry_inflight_update) + client_id_len;

    if (buf == NULL) {
        return (int)total_len;
    }
    if (buf_len < total_len) {
        return -1;
    }

    uint8_t *p = buf;
    write_header(p, MOSQ_RAFT_INFLIGHT_UPDATE, (uint32_t)(total_len - sizeof(struct raft_entry_header)));
    p += sizeof(struct raft_entry_header);

    write_uint16(p, (uint16_t)client_id_len);
    p += 2;
    write_uint16(p, mid);
    p += 2;
    *p++ = direction;
    *p++ = new_state;
    *p++ = 0; /* reserved */
    *p++ = 0;

    if (client_id_len > 0) {
        memcpy(p, client_id, client_id_len);
    }

    return (int)total_len;
}


int raft_log_serialize_inflight_del(const char *client_id, uint16_t mid,
                                    uint8_t direction,
                                    uint8_t *buf, size_t buf_len)
{
    size_t client_id_len = client_id ? strlen(client_id) : 0;
    size_t total_len = sizeof(struct raft_entry_inflight_del) + client_id_len;

    if (buf == NULL) {
        return (int)total_len;
    }
    if (buf_len < total_len) {
        return -1;
    }

    uint8_t *p = buf;
    write_header(p, MOSQ_RAFT_INFLIGHT_DEL, (uint32_t)(total_len - sizeof(struct raft_entry_header)));
    p += sizeof(struct raft_entry_header);

    write_uint16(p, (uint16_t)client_id_len);
    p += 2;
    write_uint16(p, mid);
    p += 2;
    *p++ = direction;
    *p++ = 0; /* reserved */
    *p++ = 0;
    *p++ = 0;

    if (client_id_len > 0) {
        memcpy(p, client_id, client_id_len);
    }

    return (int)total_len;
}


int raft_log_deserialize_inflight_add(const uint8_t *buf, size_t buf_len,
                                      char **client_id, char **topic,
                                      void **payload, uint32_t *payloadlen,
                                      uint16_t *mid, uint8_t *qos, bool *retain,
                                      uint8_t *direction, uint8_t *state,
                                      uint32_t *expiry_time)
{
    uint8_t type;
    uint32_t data_len;

    if (read_header(buf, buf_len, &type, &data_len) < 0) {
        return -1;
    }
    if (type != MOSQ_RAFT_INFLIGHT_ADD) {
        return -1;
    }

    const uint8_t *p = buf + sizeof(struct raft_entry_header);

    *payloadlen = read_uint32(p);
    p += 4;
    *expiry_time = read_uint32(p);
    p += 4;
    uint16_t client_id_len = read_uint16(p);
    p += 2;
    uint16_t topic_len = read_uint16(p);
    p += 2;
    *mid = read_uint16(p);
    p += 2;
    *qos = *p++;
    *retain = (*p++ != 0);
    *direction = *p++;
    *state = *p++;
    p += 2; /* reserved */

    *client_id = NULL;
    *topic = NULL;
    *payload = NULL;

    if (client_id_len > 0) {
        *client_id = mosquitto__malloc(client_id_len + 1);
        if (!*client_id) return -1;
        memcpy(*client_id, p, client_id_len);
        (*client_id)[client_id_len] = '\0';
        p += client_id_len;
    }

    if (topic_len > 0) {
        *topic = mosquitto__malloc(topic_len + 1);
        if (!*topic) {
            mosquitto__free(*client_id);
            *client_id = NULL;
            return -1;
        }
        memcpy(*topic, p, topic_len);
        (*topic)[topic_len] = '\0';
        p += topic_len;
    }

    if (*payloadlen > 0) {
        *payload = mosquitto__malloc(*payloadlen);
        if (!*payload) {
            mosquitto__free(*client_id);
            mosquitto__free(*topic);
            *client_id = NULL;
            *topic = NULL;
            return -1;
        }
        memcpy(*payload, p, *payloadlen);
    }

    return 0;
}


int raft_log_deserialize_inflight_update(const uint8_t *buf, size_t buf_len,
                                         char **client_id, uint16_t *mid,
                                         uint8_t *direction, uint8_t *new_state)
{
    uint8_t type;
    uint32_t data_len;

    if (read_header(buf, buf_len, &type, &data_len) < 0) {
        return -1;
    }
    if (type != MOSQ_RAFT_INFLIGHT_UPDATE) {
        return -1;
    }

    const uint8_t *p = buf + sizeof(struct raft_entry_header);
    uint16_t client_id_len = read_uint16(p);
    p += 2;
    *mid = read_uint16(p);
    p += 2;
    *direction = *p++;
    *new_state = *p++;
    p += 2; /* reserved */

    *client_id = NULL;
    if (client_id_len > 0) {
        *client_id = mosquitto__malloc(client_id_len + 1);
        if (!*client_id) return -1;
        memcpy(*client_id, p, client_id_len);
        (*client_id)[client_id_len] = '\0';
    }

    return 0;
}


int raft_log_deserialize_inflight_del(const uint8_t *buf, size_t buf_len,
                                      char **client_id, uint16_t *mid,
                                      uint8_t *direction)
{
    uint8_t type;
    uint32_t data_len;

    if (read_header(buf, buf_len, &type, &data_len) < 0) {
        return -1;
    }
    if (type != MOSQ_RAFT_INFLIGHT_DEL) {
        return -1;
    }

    const uint8_t *p = buf + sizeof(struct raft_entry_header);
    uint16_t client_id_len = read_uint16(p);
    p += 2;
    *mid = read_uint16(p);
    p += 2;
    *direction = *p++;
    p += 3; /* reserved */

    *client_id = NULL;
    if (client_id_len > 0) {
        *client_id = mosquitto__malloc(client_id_len + 1);
        if (!*client_id) return -1;
        memcpy(*client_id, p, client_id_len);
        (*client_id)[client_id_len] = '\0';
    }

    return 0;
}

#endif /* WITH_CLUSTER */

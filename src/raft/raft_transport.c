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

Raft Transport - TCP transport implementation for inter-node communication
*/

#include "config.h"

#ifdef WITH_CLUSTER

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <netdb.h>

#include "raft_transport.h"
#include "raft_cluster.h"
#include "mosquitto_broker_internal.h"
#include "memory_mosq.h"

#define RECV_BUF_SIZE 65536
#define SEND_BUF_SIZE 65536
#define MAX_PEERS 16

/* Peer information for transport */
struct transport_peer {
    int node_id;
    char *address;
    uint16_t port;
    int sock;
    enum raft_peer_state state;
    uint8_t *recv_buf;
    size_t recv_buf_used;
    uint8_t *send_buf;
    size_t send_buf_len;
    size_t send_buf_sent;
};

/* Transport state */
static int listener_sock = -1;
static uint16_t listener_port = 0;
static int local_node_id = -1;
static struct transport_peer peers[MAX_PEERS];
static int peer_count = 0;
static bool transport_running = false;

/* Callbacks */
static raft_transport_msg_cb vote_request_cb = NULL;
static raft_transport_msg_cb vote_response_cb = NULL;
static raft_transport_msg_cb append_entries_cb = NULL;
static raft_transport_msg_cb append_entries_response_cb = NULL;


/* Helper: set socket non-blocking */
static int set_nonblocking(int sock)
{
    int flags = fcntl(sock, F_GETFL, 0);
    if (flags == -1) return -1;
    return fcntl(sock, F_SETFL, flags | O_NONBLOCK);
}


/* Helper: set TCP nodelay */
static int set_tcp_nodelay(int sock)
{
    int flag = 1;
    return setsockopt(sock, IPPROTO_TCP, TCP_NODELAY, &flag, sizeof(flag));
}


/* Find peer by node ID */
static struct transport_peer *find_peer(int node_id)
{
    for (int i = 0; i < peer_count; i++) {
        if (peers[i].node_id == node_id) {
            return &peers[i];
        }
    }
    return NULL;
}


/* Find peer by socket */
static struct transport_peer *find_peer_by_sock(int sock)
{
    for (int i = 0; i < peer_count; i++) {
        if (peers[i].sock == sock) {
            return &peers[i];
        }
    }
    return NULL;
}


/* Create listener socket */
static int create_listener(uint16_t port)
{
    struct sockaddr_in6 addr;
    int sock;
    int opt = 1;

    sock = socket(AF_INET6, SOCK_STREAM, 0);
    if (sock < 0) {
        log__printf(NULL, MOSQ_LOG_ERR, "Raft: Cannot create listener socket: %s", strerror(errno));
        return -1;
    }

    setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    /* Allow both IPv4 and IPv6 */
    opt = 0;
    setsockopt(sock, IPPROTO_IPV6, IPV6_V6ONLY, &opt, sizeof(opt));

    memset(&addr, 0, sizeof(addr));
    addr.sin6_family = AF_INET6;
    addr.sin6_port = htons(port);
    addr.sin6_addr = in6addr_any;

    if (bind(sock, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        log__printf(NULL, MOSQ_LOG_ERR, "Raft: Cannot bind listener to port %d: %s",
                    port, strerror(errno));
        close(sock);
        return -1;
    }

    if (listen(sock, 5) < 0) {
        log__printf(NULL, MOSQ_LOG_ERR, "Raft: Cannot listen on port %d: %s",
                    port, strerror(errno));
        close(sock);
        return -1;
    }

    set_nonblocking(sock);

    return sock;
}


/* Connect to a peer */
static int connect_to_peer(struct transport_peer *peer)
{
    struct addrinfo hints, *result, *rp;
    char port_str[16];
    int sock = -1;

    if (peer->state != RAFT_PEER_DISCONNECTED) {
        return 0; /* Already connecting or connected */
    }

    snprintf(port_str, sizeof(port_str), "%d", peer->port);

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    if (getaddrinfo(peer->address, port_str, &hints, &result) != 0) {
        log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Cannot resolve peer %d address %s",
                    peer->node_id, peer->address);
        return -1;
    }

    for (rp = result; rp != NULL; rp = rp->ai_next) {
        sock = socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (sock < 0) continue;

        set_nonblocking(sock);
        set_tcp_nodelay(sock);

        if (connect(sock, rp->ai_addr, rp->ai_addrlen) < 0) {
            if (errno == EINPROGRESS) {
                /* Connection in progress */
                peer->sock = sock;
                peer->state = RAFT_PEER_CONNECTING;
                freeaddrinfo(result);
                return 0;
            }
            close(sock);
            sock = -1;
            continue;
        }

        /* Connected immediately */
        peer->sock = sock;
        peer->state = RAFT_PEER_CONNECTED;
        freeaddrinfo(result);
        log__printf(NULL, MOSQ_LOG_INFO, "Raft: Connected to peer %d at %s:%d",
                    peer->node_id, peer->address, peer->port);
        return 0;
    }

    freeaddrinfo(result);
    log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Cannot connect to peer %d at %s:%d",
                peer->node_id, peer->address, peer->port);
    return -1;
}


/* Send data to peer */
static int send_to_peer(struct transport_peer *peer, const void *data, size_t len)
{
    if (peer->state != RAFT_PEER_CONNECTED || peer->sock < 0) {
        return -1;
    }

    /* If there's already data in send buffer, append */
    if (peer->send_buf_len > peer->send_buf_sent) {
        /* Buffer not empty, append to it */
        size_t remaining = SEND_BUF_SIZE - peer->send_buf_len;
        if (len > remaining) {
            log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Send buffer full for peer %d",
                        peer->node_id);
            return -1;
        }
        memcpy(peer->send_buf + peer->send_buf_len, data, len);
        peer->send_buf_len += len;
        return 0;
    }

    /* Try to send directly */
    ssize_t sent = send(peer->sock, data, len, MSG_NOSIGNAL);
    if (sent < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            /* Buffer data for later */
            if (len > SEND_BUF_SIZE) {
                return -1;
            }
            memcpy(peer->send_buf, data, len);
            peer->send_buf_len = len;
            peer->send_buf_sent = 0;
            return 0;
        }
        /* Connection error */
        log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Send error to peer %d: %s",
                    peer->node_id, strerror(errno));
        return -1;
    }

    if ((size_t)sent < len) {
        /* Partial send, buffer the rest */
        size_t remaining = len - sent;
        if (remaining > SEND_BUF_SIZE) {
            return -1;
        }
        memcpy(peer->send_buf, (const uint8_t *)data + sent, remaining);
        peer->send_buf_len = remaining;
        peer->send_buf_sent = 0;
    }

    return 0;
}


/* Process received message */
static int process_message(struct transport_peer *peer, const void *msg, size_t len)
{
    if (len < sizeof(struct raft_msg_header)) {
        return -1;
    }

    const struct raft_msg_header *header = msg;

    if (header->magic != RAFT_MSG_MAGIC) {
        log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Invalid message magic from peer %d",
                    peer->node_id);
        return -1;
    }

    switch (header->msg_type) {
        case RAFT_MSG_VOTE_REQUEST:
            if (vote_request_cb) {
                return vote_request_cb(header->from_node, msg, len);
            }
            break;

        case RAFT_MSG_VOTE_RESPONSE:
            if (vote_response_cb) {
                return vote_response_cb(header->from_node, msg, len);
            }
            break;

        case RAFT_MSG_APPEND_ENTRIES:
            if (append_entries_cb) {
                return append_entries_cb(header->from_node, msg, len);
            }
            break;

        case RAFT_MSG_APPEND_ENTRIES_RESPONSE:
            if (append_entries_response_cb) {
                return append_entries_response_cb(header->from_node, msg, len);
            }
            break;

        default:
            log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Unknown message type %d from peer %d",
                        header->msg_type, peer->node_id);
            return -1;
    }

    return 0;
}


/* ============================================================
 * Public API
 * ============================================================ */

int raft_transport_init(uint16_t listen_port)
{
    listener_port = listen_port;
    peer_count = 0;
    transport_running = false;

    /* Initialize peers */
    memset(peers, 0, sizeof(peers));
    for (int i = 0; i < MAX_PEERS; i++) {
        peers[i].sock = -1;
        peers[i].state = RAFT_PEER_DISCONNECTED;
        peers[i].recv_buf = NULL;
        peers[i].send_buf = NULL;
    }

    local_node_id = raft_cluster_get_node_id();

    return MOSQ_ERR_SUCCESS;
}


void raft_transport_cleanup(void)
{
    raft_transport_stop();

    /* Free peer resources */
    for (int i = 0; i < peer_count; i++) {
        if (peers[i].sock >= 0) {
            close(peers[i].sock);
        }
        mosquitto__free(peers[i].address);
        mosquitto__free(peers[i].recv_buf);
        mosquitto__free(peers[i].send_buf);
    }
    peer_count = 0;
}


int raft_transport_start(void)
{
    if (transport_running) {
        return MOSQ_ERR_SUCCESS;
    }

    listener_sock = create_listener(listener_port);
    if (listener_sock < 0) {
        return MOSQ_ERR_UNKNOWN;
    }

    transport_running = true;
    log__printf(NULL, MOSQ_LOG_INFO, "Raft: Transport started on port %d", listener_port);

    /* Connect to all peers */
    for (int i = 0; i < peer_count; i++) {
        /* Only connect to peers with higher node ID to avoid duplicate connections */
        if (peers[i].node_id > local_node_id) {
            connect_to_peer(&peers[i]);
        }
    }

    return MOSQ_ERR_SUCCESS;
}


void raft_transport_stop(void)
{
    if (!transport_running) {
        return;
    }

    transport_running = false;

    if (listener_sock >= 0) {
        close(listener_sock);
        listener_sock = -1;
    }

    /* Close all peer connections */
    for (int i = 0; i < peer_count; i++) {
        if (peers[i].sock >= 0) {
            close(peers[i].sock);
            peers[i].sock = -1;
        }
        peers[i].state = RAFT_PEER_DISCONNECTED;
        peers[i].recv_buf_used = 0;
        peers[i].send_buf_len = 0;
        peers[i].send_buf_sent = 0;
    }

    log__printf(NULL, MOSQ_LOG_INFO, "Raft: Transport stopped");
}


int raft_transport_add_peer(int node_id, const char *address, uint16_t port)
{
    if (peer_count >= MAX_PEERS) {
        return MOSQ_ERR_NOMEM;
    }

    if (find_peer(node_id)) {
        return MOSQ_ERR_SUCCESS; /* Already exists */
    }

    struct transport_peer *peer = &peers[peer_count];
    peer->node_id = node_id;
    peer->address = mosquitto__strdup(address);
    if (!peer->address) {
        return MOSQ_ERR_NOMEM;
    }
    peer->port = port;
    peer->sock = -1;
    peer->state = RAFT_PEER_DISCONNECTED;

    peer->recv_buf = mosquitto__malloc(RECV_BUF_SIZE);
    peer->send_buf = mosquitto__malloc(SEND_BUF_SIZE);
    if (!peer->recv_buf || !peer->send_buf) {
        mosquitto__free(peer->address);
        mosquitto__free(peer->recv_buf);
        mosquitto__free(peer->send_buf);
        return MOSQ_ERR_NOMEM;
    }
    peer->recv_buf_used = 0;
    peer->send_buf_len = 0;
    peer->send_buf_sent = 0;

    peer_count++;

    log__printf(NULL, MOSQ_LOG_INFO, "Raft: Added peer %d at %s:%d", node_id, address, port);

    return MOSQ_ERR_SUCCESS;
}


int raft_transport_remove_peer(int node_id)
{
    for (int i = 0; i < peer_count; i++) {
        if (peers[i].node_id == node_id) {
            if (peers[i].sock >= 0) {
                close(peers[i].sock);
            }
            mosquitto__free(peers[i].address);
            mosquitto__free(peers[i].recv_buf);
            mosquitto__free(peers[i].send_buf);

            /* Move last peer to this slot */
            if (i < peer_count - 1) {
                peers[i] = peers[peer_count - 1];
            }
            peer_count--;
            return MOSQ_ERR_SUCCESS;
        }
    }
    return MOSQ_ERR_NOT_FOUND;
}


int raft_transport_connect_peer(int node_id)
{
    struct transport_peer *peer = find_peer(node_id);
    if (!peer) {
        return MOSQ_ERR_NOT_FOUND;
    }
    return connect_to_peer(peer);
}


bool raft_transport_is_peer_connected(int node_id)
{
    struct transport_peer *peer = find_peer(node_id);
    return peer && peer->state == RAFT_PEER_CONNECTED;
}


/* ============================================================
 * Message Sending
 * ============================================================ */

int raft_transport_send_vote_request(int node_id, uint64_t term, int candidate_id,
                                     uint64_t last_log_index, uint64_t last_log_term)
{
    struct transport_peer *peer = find_peer(node_id);
    if (!peer) {
        return MOSQ_ERR_NOT_FOUND;
    }

    struct raft_msg_vote_request msg;
    msg.header.magic = RAFT_MSG_MAGIC;
    msg.header.msg_len = sizeof(msg);
    msg.header.msg_type = RAFT_MSG_VOTE_REQUEST;
    msg.header.version = 1;
    msg.header.reserved = 0;
    msg.header.from_node = local_node_id;
    msg.header.to_node = node_id;
    msg.term = term;
    msg.candidate_id = candidate_id;
    msg.last_log_index = last_log_index;
    msg.last_log_term = last_log_term;

    return send_to_peer(peer, &msg, sizeof(msg)) == 0 ? MOSQ_ERR_SUCCESS : MOSQ_ERR_UNKNOWN;
}


int raft_transport_send_vote_response(int node_id, uint64_t term, bool vote_granted)
{
    struct transport_peer *peer = find_peer(node_id);
    if (!peer) {
        return MOSQ_ERR_NOT_FOUND;
    }

    struct raft_msg_vote_response msg;
    memset(&msg, 0, sizeof(msg));
    msg.header.magic = RAFT_MSG_MAGIC;
    msg.header.msg_len = sizeof(msg);
    msg.header.msg_type = RAFT_MSG_VOTE_RESPONSE;
    msg.header.version = 1;
    msg.header.from_node = local_node_id;
    msg.header.to_node = node_id;
    msg.term = term;
    msg.vote_granted = vote_granted ? 1 : 0;

    return send_to_peer(peer, &msg, sizeof(msg)) == 0 ? MOSQ_ERR_SUCCESS : MOSQ_ERR_UNKNOWN;
}


int raft_transport_send_append_entries(int node_id, uint64_t term,
                                       uint64_t prev_log_index, uint64_t prev_log_term,
                                       uint64_t leader_commit,
                                       const uint8_t *entry_data, size_t entry_data_len,
                                       int n_entries)
{
    struct transport_peer *peer = find_peer(node_id);
    if (!peer) {
        return MOSQ_ERR_NOT_FOUND;
    }

    /* Calculate total message size including entry wire format:
     * Each entry: uint64_t term + uint32_t data_len + uint8_t data[data_len] */
    size_t entries_size = 0;
    if (n_entries > 0 && entry_data && entry_data_len > 0) {
        entries_size = sizeof(uint64_t) + sizeof(uint32_t) + entry_data_len;
    }

    struct raft_msg_append_entries msg;
    msg.header.magic = RAFT_MSG_MAGIC;
    msg.header.msg_len = sizeof(msg) + entries_size;
    msg.header.msg_type = RAFT_MSG_APPEND_ENTRIES;
    msg.header.version = 1;
    msg.header.reserved = 0;
    msg.header.from_node = local_node_id;
    msg.header.to_node = node_id;
    msg.term = term;
    msg.leader_id = local_node_id;
    msg.prev_log_index = prev_log_index;
    msg.prev_log_term = prev_log_term;
    msg.leader_commit = leader_commit;
    msg.n_entries = (n_entries > 0 && entry_data && entry_data_len > 0) ? n_entries : 0;

    /* Send header first */
    if (send_to_peer(peer, &msg, sizeof(msg)) != 0) {
        return MOSQ_ERR_UNKNOWN;
    }

    /* Send entries in wire format: {term, data_len, data[]} */
    if (entries_size > 0) {
        uint64_t entry_term = term;
        uint32_t data_len = (uint32_t)entry_data_len;

        if (send_to_peer(peer, &entry_term, sizeof(entry_term)) != 0) {
            return MOSQ_ERR_UNKNOWN;
        }
        if (send_to_peer(peer, &data_len, sizeof(data_len)) != 0) {
            return MOSQ_ERR_UNKNOWN;
        }
        if (send_to_peer(peer, entry_data, entry_data_len) != 0) {
            return MOSQ_ERR_UNKNOWN;
        }
    }

    return MOSQ_ERR_SUCCESS;
}


int raft_transport_send_append_entries_response(int node_id, uint64_t term,
                                                bool success, uint64_t current_index)
{
    struct transport_peer *peer = find_peer(node_id);
    if (!peer) {
        return MOSQ_ERR_NOT_FOUND;
    }

    struct raft_msg_append_entries_response msg;
    memset(&msg, 0, sizeof(msg));
    msg.header.magic = RAFT_MSG_MAGIC;
    msg.header.msg_len = sizeof(msg);
    msg.header.msg_type = RAFT_MSG_APPEND_ENTRIES_RESPONSE;
    msg.header.version = 1;
    msg.header.from_node = local_node_id;
    msg.header.to_node = node_id;
    msg.term = term;
    msg.current_index = current_index;
    msg.success = success ? 1 : 0;

    return send_to_peer(peer, &msg, sizeof(msg)) == 0 ? MOSQ_ERR_SUCCESS : MOSQ_ERR_UNKNOWN;
}


/* ============================================================
 * Socket Handling
 * ============================================================ */

int raft_transport_get_listener_sock(void)
{
    return listener_sock;
}


int raft_transport_get_peer_socks(int *socks, int max_socks)
{
    int count = 0;
    for (int i = 0; i < peer_count && count < max_socks; i++) {
        if (peers[i].sock >= 0) {
            socks[count++] = peers[i].sock;
        }
    }
    return count;
}


int raft_transport_handle_read(int sock)
{
    struct transport_peer *peer = find_peer_by_sock(sock);
    if (!peer) {
        return MOSQ_ERR_NOT_FOUND;
    }

    /* Read into buffer */
    size_t available = RECV_BUF_SIZE - peer->recv_buf_used;
    if (available == 0) {
        log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Receive buffer full for peer %d",
                    peer->node_id);
        return MOSQ_ERR_UNKNOWN;
    }

    ssize_t nread = recv(sock, peer->recv_buf + peer->recv_buf_used, available, 0);
    if (nread < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return MOSQ_ERR_SUCCESS;
        }
        log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Read error from peer %d: %s",
                    peer->node_id, strerror(errno));
        return MOSQ_ERR_CONN_LOST;
    }

    if (nread == 0) {
        /* Connection closed */
        log__printf(NULL, MOSQ_LOG_INFO, "Raft: Peer %d disconnected", peer->node_id);
        close(peer->sock);
        peer->sock = -1;
        peer->state = RAFT_PEER_DISCONNECTED;
        peer->recv_buf_used = 0;
        return MOSQ_ERR_CONN_LOST;
    }

    peer->recv_buf_used += nread;

    /* Process complete messages */
    while (peer->recv_buf_used >= sizeof(struct raft_msg_header)) {
        struct raft_msg_header *header = (struct raft_msg_header *)peer->recv_buf;

        if (header->magic != RAFT_MSG_MAGIC) {
            log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Invalid message magic, closing peer %d",
                        peer->node_id);
            close(peer->sock);
            peer->sock = -1;
            peer->state = RAFT_PEER_DISCONNECTED;
            peer->recv_buf_used = 0;
            return MOSQ_ERR_UNKNOWN;
        }

        if (header->msg_len > RECV_BUF_SIZE) {
            log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Message too large from peer %d",
                        peer->node_id);
            close(peer->sock);
            peer->sock = -1;
            peer->state = RAFT_PEER_DISCONNECTED;
            peer->recv_buf_used = 0;
            return MOSQ_ERR_UNKNOWN;
        }

        if (peer->recv_buf_used < header->msg_len) {
            break; /* Need more data */
        }

        /* Process complete message */
        process_message(peer, peer->recv_buf, header->msg_len);

        /* Remove processed message from buffer */
        size_t remaining = peer->recv_buf_used - header->msg_len;
        if (remaining > 0) {
            memmove(peer->recv_buf, peer->recv_buf + header->msg_len, remaining);
        }
        peer->recv_buf_used = remaining;
    }

    return MOSQ_ERR_SUCCESS;
}


int raft_transport_handle_write(int sock)
{
    struct transport_peer *peer = find_peer_by_sock(sock);
    if (!peer) {
        return MOSQ_ERR_NOT_FOUND;
    }

    if (peer->state == RAFT_PEER_CONNECTING) {
        /* Check if connection completed */
        int err = 0;
        socklen_t len = sizeof(err);
        if (getsockopt(sock, SOL_SOCKET, SO_ERROR, &err, &len) < 0 || err != 0) {
            log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Connection to peer %d failed",
                        peer->node_id);
            close(peer->sock);
            peer->sock = -1;
            peer->state = RAFT_PEER_DISCONNECTED;
            return MOSQ_ERR_CONN_LOST;
        }
        peer->state = RAFT_PEER_CONNECTED;
        log__printf(NULL, MOSQ_LOG_INFO, "Raft: Connected to peer %d at %s:%d",
                    peer->node_id, peer->address, peer->port);
        return MOSQ_ERR_SUCCESS;
    }

    /* Send buffered data */
    if (peer->send_buf_len > peer->send_buf_sent) {
        size_t to_send = peer->send_buf_len - peer->send_buf_sent;
        ssize_t sent = send(sock, peer->send_buf + peer->send_buf_sent, to_send, MSG_NOSIGNAL);
        if (sent < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                return MOSQ_ERR_SUCCESS;
            }
            log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Send error to peer %d: %s",
                        peer->node_id, strerror(errno));
            return MOSQ_ERR_CONN_LOST;
        }
        peer->send_buf_sent += sent;

        if (peer->send_buf_sent >= peer->send_buf_len) {
            /* All data sent */
            peer->send_buf_len = 0;
            peer->send_buf_sent = 0;
        }
    }

    return MOSQ_ERR_SUCCESS;
}


int raft_transport_handle_accept(void)
{
    struct sockaddr_storage addr;
    socklen_t addr_len = sizeof(addr);

    int sock = accept(listener_sock, (struct sockaddr *)&addr, &addr_len);
    if (sock < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return MOSQ_ERR_SUCCESS;
        }
        log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Accept error: %s", strerror(errno));
        return MOSQ_ERR_UNKNOWN;
    }

    set_nonblocking(sock);
    set_tcp_nodelay(sock);

    /* We need to receive a message to identify which peer this is */
    /* For now, we'll keep the socket and wait for first message */
    /* TODO: Implement proper handshake */

    /* Find a peer slot that needs a connection */
    for (int i = 0; i < peer_count; i++) {
        if (peers[i].sock < 0 && peers[i].node_id < local_node_id) {
            /* This peer should have connected to us */
            peers[i].sock = sock;
            peers[i].state = RAFT_PEER_CONNECTED;
            log__printf(NULL, MOSQ_LOG_INFO, "Raft: Accepted connection from peer %d",
                        peers[i].node_id);
            return MOSQ_ERR_SUCCESS;
        }
    }

    /* Unknown peer - accept but log warning */
    log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Accepted connection from unknown peer");
    close(sock);

    return MOSQ_ERR_SUCCESS;
}


void raft_transport_process(void)
{
    struct pollfd fds[MAX_PEERS + 1];
    int nfds = 0;
    int peer_fd_map[MAX_PEERS + 1]; /* Map from pollfd index to peer index */

    if (!transport_running) return;

    /* Retry connections to disconnected peers */
    for (int i = 0; i < peer_count; i++) {
        if (peers[i].state == RAFT_PEER_DISCONNECTED) {
            /* Only connect to peers with higher node ID */
            if (peers[i].node_id > local_node_id) {
                connect_to_peer(&peers[i]);
            }
        }
    }

    /* Build pollfd array */
    /* Add listener socket */
    if (listener_sock >= 0) {
        fds[nfds].fd = listener_sock;
        fds[nfds].events = POLLIN;
        fds[nfds].revents = 0;
        peer_fd_map[nfds] = -1; /* -1 means listener */
        nfds++;
    }

    /* Add peer sockets */
    for (int i = 0; i < peer_count; i++) {
        if (peers[i].sock >= 0) {
            fds[nfds].fd = peers[i].sock;
            fds[nfds].events = POLLIN;
            if (peers[i].state == RAFT_PEER_CONNECTING ||
                peers[i].send_buf_len > peers[i].send_buf_sent) {
                fds[nfds].events |= POLLOUT;
            }
            fds[nfds].revents = 0;
            peer_fd_map[nfds] = i;
            nfds++;
        }
    }

    if (nfds == 0) return;

    /* Poll with 0 timeout (non-blocking) */
    int ready = poll(fds, nfds, 0);
    if (ready <= 0) return;

    /* Process events */
    for (int i = 0; i < nfds; i++) {
        if (fds[i].revents == 0) continue;

        if (peer_fd_map[i] == -1) {
            /* Listener socket */
            if (fds[i].revents & POLLIN) {
                raft_transport_handle_accept();
            }
        } else {
            /* Peer socket */
            int peer_idx = peer_fd_map[i];

            if (fds[i].revents & (POLLERR | POLLHUP | POLLNVAL)) {
                /* Socket error, disconnect */
                log__printf(NULL, MOSQ_LOG_WARNING, "Raft: Peer %d socket error",
                            peers[peer_idx].node_id);
                close(peers[peer_idx].sock);
                peers[peer_idx].sock = -1;
                peers[peer_idx].state = RAFT_PEER_DISCONNECTED;
                peers[peer_idx].recv_buf_used = 0;
                continue;
            }

            if (fds[i].revents & POLLOUT) {
                raft_transport_handle_write(fds[i].fd);
            }

            if (fds[i].revents & POLLIN) {
                raft_transport_handle_read(fds[i].fd);
            }
        }
    }
}


/* ============================================================
 * Callbacks
 * ============================================================ */

void raft_transport_set_vote_request_cb(raft_transport_msg_cb cb)
{
    vote_request_cb = cb;
}


void raft_transport_set_vote_response_cb(raft_transport_msg_cb cb)
{
    vote_response_cb = cb;
}


void raft_transport_set_append_entries_cb(raft_transport_msg_cb cb)
{
    append_entries_cb = cb;
}


void raft_transport_set_append_entries_response_cb(raft_transport_msg_cb cb)
{
    append_entries_response_cb = cb;
}

#endif /* WITH_CLUSTER */

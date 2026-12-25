#define _POSIX_C_SOURCE 200809L

#include "upstream.h"
#include "http.h"
#include "logger.h"
#include "net.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define MAX_RESOLVED_ADDRS 8
#define DNS_QUEUE_CAPACITY 512
#define MAX_INTERIM_RESPONSES 16

typedef struct UpstreamTask {
    CacheEntry *entry;
    char host[256];
    char port[16];
    int allow_cache;
    char *req_data;
    size_t req_len;

    struct sockaddr_storage addrs[MAX_RESOLVED_ADDRS];
    socklen_t addr_lens[MAX_RESOLVED_ADDRS];
    int addr_count;

    struct UpstreamTask *next;
} UpstreamTask;

typedef enum {
    UP_STATE_CONNECTING = 0,
    UP_STATE_SENDING,
    UP_STATE_READING_HDR,
    UP_STATE_READING_BODY
} UpstreamConnState;

typedef struct {
    CacheEntry *entry;
    int fd;
    UpstreamConnState state;
    int allow_cache;

    struct sockaddr_storage addrs[MAX_RESOLVED_ADDRS];
    socklen_t addr_lens[MAX_RESOLVED_ADDRS];
    int addr_count;
    int addr_idx;

    char *req_data;
    size_t req_len;
    size_t req_sent;

    char *hdr_buf;
    size_t hdr_read;
    int interim_count;

    HttpResponseMeta meta;
    ChunkedDecoder chunk_dec;
    size_t body_received;

    int paused;
    uint64_t last_activity_ms;
} UpstreamConn;

typedef struct {
    UpstreamPool *pool;
    int id;
    pthread_t thread;
    int running;
    int wake_pipe[2];

    pthread_mutex_t inbox_mutex;
    UpstreamTask *inbox_head;
    UpstreamTask *inbox_tail;
    int wake_pending;
    int stop;

    UpstreamConn **conns;
    size_t conn_count;
    size_t conn_cap;

    struct pollfd *pfds;
    size_t pfds_cap;

    char *io_buf;
    char *decode_buf;
    char *norm_hdr_buf;
} ServerWorker;

struct UpstreamPool {
    int num_workers;
    ServerWorker *workers;

    pthread_mutex_t rr_mutex;
    int next_worker;

    int num_dns_workers;
    pthread_t *dns_threads;
    int dns_running;
    pthread_mutex_t dns_mutex;
    pthread_cond_t dns_cond;
    UpstreamTask *dns_head;
    UpstreamTask *dns_tail;
    int dns_count;
    int dns_stop;
};

static void free_task(UpstreamTask *t) {
    if (!t) return;
    free(t->req_data);
    free(t);
}

static void free_conn(UpstreamConn *c) {
    if (!c) return;
    if (c->fd >= 0) close(c->fd);
    free(c->req_data);
    free(c->hdr_buf);
    free(c);
}

static void worker_wake(ServerWorker *w) {
    int need_write = 0;
    pthread_mutex_lock(&w->inbox_mutex);
    if (!w->wake_pending) {
        w->wake_pending = 1;
        need_write = 1;
    }
    pthread_mutex_unlock(&w->inbox_mutex);

    if (need_write) {
        char b = 1;
        ssize_t r = write(w->wake_pipe[1], &b, 1);
        (void)r;
    }
}

static void enqueue_to_server_worker(UpstreamPool *pool, UpstreamTask *task) {
    pthread_mutex_lock(&pool->rr_mutex);
    int wid = pool->next_worker;
    pool->next_worker = (pool->next_worker + 1) % pool->num_workers;
    pthread_mutex_unlock(&pool->rr_mutex);

    ServerWorker *w = &pool->workers[wid];
    cache_entry_set_upstream_worker(task->entry, wid);

    int drop_stop = 0;
    int need_write = 0;
    pthread_mutex_lock(&w->inbox_mutex);
    if (w->stop) {
        drop_stop = 1;
    } else {
        task->next = NULL;
        if (w->inbox_tail) {
            w->inbox_tail->next = task;
        } else {
            w->inbox_head = task;
        }
        w->inbox_tail = task;
        if (!w->wake_pending) {
            w->wake_pending = 1;
            need_write = 1;
        }
    }
    pthread_mutex_unlock(&w->inbox_mutex);

    if (drop_stop) {
        cache_entry_fail(task->entry, 503, "Service Unavailable",
                         "503 Service Unavailable: proxy is shutting down\n");
        free_task(task);
        return;
    }

    if (need_write) {
        char b = 1;
        ssize_t r = write(w->wake_pipe[1], &b, 1);
        (void)r;
    }
}

static int try_parse_numeric_addr(const char *host, const char *port, UpstreamTask *task) {
    int port_num = atoi(port);
    if (port_num <= 0 || port_num > 65535) return 0;

    struct in_addr v4;
    if (inet_pton(AF_INET, host, &v4) == 1) {
        struct sockaddr_in *sin = (struct sockaddr_in *)&task->addrs[0];
        memset(sin, 0, sizeof(*sin));
        sin->sin_family = AF_INET;
        sin->sin_addr = v4;
        sin->sin_port = htons((uint16_t)port_num);
        task->addr_lens[0] = sizeof(*sin);
        task->addr_count = 1;
        return 1;
    }

    struct in6_addr v6;
    if (inet_pton(AF_INET6, host, &v6) == 1) {
        struct sockaddr_in6 *sin6 = (struct sockaddr_in6 *)&task->addrs[0];
        memset(sin6, 0, sizeof(*sin6));
        sin6->sin6_family = AF_INET6;
        sin6->sin6_addr = v6;
        sin6->sin6_port = htons((uint16_t)port_num);
        task->addr_lens[0] = sizeof(*sin6);
        task->addr_count = 1;
        return 1;
    }

    return 0;
}

static void *dns_worker_main(void *arg) {
    UpstreamPool *pool = (UpstreamPool *)arg;

    while (1) {
        pthread_mutex_lock(&pool->dns_mutex);
        while (!pool->dns_head && !pool->dns_stop) {
            pthread_cond_wait(&pool->dns_cond, &pool->dns_mutex);
        }
        if (pool->dns_stop && !pool->dns_head) {
            pthread_mutex_unlock(&pool->dns_mutex);
            break;
        }
        UpstreamTask *task = pool->dns_head;
        pool->dns_head = task->next;
        if (!pool->dns_head) pool->dns_tail = NULL;
        pool->dns_count--;
        int stopping = pool->dns_stop;
        pthread_mutex_unlock(&pool->dns_mutex);

        if (stopping) {
            cache_entry_fail(task->entry, 503, "Service Unavailable",
                             "503 Service Unavailable: proxy is shutting down\n");
            free_task(task);
            continue;
        }

        if (cache_entry_should_abort_upstream(task->entry)) {
            cache_entry_fail(task->entry, 502, "Bad Gateway",
                             "502 Bad Gateway: client disconnected\n");
            free_task(task);
            continue;
        }

        struct addrinfo hints;
        struct addrinfo *res = NULL;
        memset(&hints, 0, sizeof(hints));
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;

        int gai = getaddrinfo(task->host, task->port, &hints, &res);
        if (gai != 0 || !res) {
            LOG_ERROR(-1, cache_entry_url(task->entry),
                      "DNS resolution failed for %s:%s: %s",
                      task->host, task->port, gai_strerror(gai));
            cache_entry_fail(task->entry, 502, "Bad Gateway",
                             "502 Bad Gateway: failed to resolve target host\n");
            free_task(task);
            continue;
        }

        task->addr_count = 0;
        for (struct addrinfo *rp = res; rp != NULL && task->addr_count < MAX_RESOLVED_ADDRS; rp = rp->ai_next) {
            if (rp->ai_addrlen <= sizeof(task->addrs[0])) {
                memcpy(&task->addrs[task->addr_count], rp->ai_addr, rp->ai_addrlen);
                task->addr_lens[task->addr_count] = rp->ai_addrlen;
                task->addr_count++;
            }
        }
        freeaddrinfo(res);

        if (task->addr_count == 0) {
            LOG_ERROR(-1, cache_entry_url(task->entry),
                      "No usable addresses resolved for %s:%s", task->host, task->port);
            cache_entry_fail(task->entry, 502, "Bad Gateway",
                             "502 Bad Gateway: no usable address for target host\n");
            free_task(task);
            continue;
        }

        enqueue_to_server_worker(pool, task);
    }

    return NULL;
}

static int start_connect_next(UpstreamConn *c) {
    while (c->addr_idx < c->addr_count) {
        struct sockaddr *sa = (struct sockaddr *)&c->addrs[c->addr_idx];
        socklen_t salen = c->addr_lens[c->addr_idx];
        c->addr_idx++;

        int fd = socket(sa->sa_family, SOCK_STREAM, 0);
        if (fd < 0) continue;

        if (set_nonblocking(fd) < 0) {
            close(fd);
            continue;
        }

        int rc = connect(fd, sa, salen);
        if (rc == 0) {
            c->fd = fd;
            c->state = UP_STATE_SENDING;
            c->last_activity_ms = monotonic_ms();
            return 0;
        }
        if (errno == EINPROGRESS) {
            c->fd = fd;
            c->state = UP_STATE_CONNECTING;
            c->last_activity_ms = monotonic_ms();
            return 0;
        }

        close(fd);
    }
    return -1;
}

static int ensure_pfds_capacity(ServerWorker *w, size_t need_pfds) {
    if (need_pfds <= w->pfds_cap) return 0;
    size_t new_cap = w->pfds_cap == 0 ? 32 : w->pfds_cap;
    while (new_cap < need_pfds) {
        if (new_cap > SIZE_MAX / 2) {
            new_cap = need_pfds;
            break;
        }
        new_cap *= 2;
    }
    if (new_cap > SIZE_MAX / sizeof(struct pollfd)) return -1;
    struct pollfd *np = realloc(w->pfds, new_cap * sizeof(struct pollfd));
    if (!np) return -1;
    w->pfds = np;
    w->pfds_cap = new_cap;
    return 0;
}

static void remove_conn_at(ServerWorker *w, size_t idx) {
    free_conn(w->conns[idx]);
    size_t last = w->conn_count - 1;
    if (idx != last) {
        w->conns[idx] = w->conns[last];
        if (idx + 1 < w->pfds_cap && last + 1 < w->pfds_cap) {
            w->pfds[idx + 1] = w->pfds[last + 1];
        }
    }
    if (last + 1 < w->pfds_cap) {
        w->pfds[last + 1].fd = -1;
        w->pfds[last + 1].events = 0;
        w->pfds[last + 1].revents = 0;
    }
    w->conn_count--;
}

static int add_conn(ServerWorker *w, UpstreamConn *c) {
    if (ensure_pfds_capacity(w, w->conn_count + 2) != 0) {
        return -1;
    }
    if (w->conn_count == w->conn_cap) {
        size_t new_cap = w->conn_cap == 0 ? 16 : w->conn_cap * 2;
        if (new_cap > SIZE_MAX / sizeof(UpstreamConn *)) return -1;
        UpstreamConn **nc = realloc(w->conns, new_cap * sizeof(UpstreamConn *));
        if (!nc) return -1;
        w->conns = nc;
        w->conn_cap = new_cap;
    }
    w->conns[w->conn_count] = c;
    w->pfds[w->conn_count + 1].fd = -1;
    w->pfds[w->conn_count + 1].events = 0;
    w->pfds[w->conn_count + 1].revents = 0;
    w->conn_count++;
    return 0;
}

static int process_body_bytes(ServerWorker *w, UpstreamConn *c, const char *buf, size_t len) {
    if (len == 0) return 0;

    if (c->meta.is_chunked) {
        size_t produced = 0;
        int dec_rc = chunked_decoder_feed(&c->chunk_dec, buf, len,
                                          w->decode_buf, IO_BUF_SIZE, &produced);
        if (dec_rc < 0) {
            LOG_ERROR(c->fd, cache_entry_url(c->entry),
                      "Malformed chunked body from upstream");
            cache_entry_fail(c->entry, 502, "Bad Gateway",
                             "502 Bad Gateway: malformed chunked response from upstream\n");
            return -1;
        }
        if (produced > 0) {
            int should_pause = 0;
            if (cache_entry_append(c->entry, w->decode_buf, produced, &should_pause) != 0) {
                LOG_ERROR(c->fd, cache_entry_url(c->entry),
                          "Memory allocation failed appending chunked body");
                cache_entry_fail(c->entry, 500, "Internal Server Error",
                                 "500 Internal Server Error: out of memory\n");
                return -1;
            }
            c->body_received += produced;
            if (should_pause) c->paused = 1;
        }
        if (dec_rc == 1) {
            return 1;
        }
        return 0;
    }

    size_t take = len;
    if (c->meta.has_content_length) {
        if (c->body_received >= c->meta.content_length) {
            return 1;
        }
        size_t rem = c->meta.content_length - c->body_received;
        if (take > rem) take = rem;
    }

    int should_pause = 0;
    if (cache_entry_append(c->entry, buf, take, &should_pause) != 0) {
        LOG_ERROR(c->fd, cache_entry_url(c->entry),
                  "Memory allocation failed appending response body");
        cache_entry_fail(c->entry, 500, "Internal Server Error",
                         "500 Internal Server Error: out of memory\n");
        return -1;
    }

    c->body_received += take;
    if (should_pause) c->paused = 1;

    if (c->meta.has_content_length && c->body_received >= c->meta.content_length) {
        return 1;
    }
    return 0;
}

static void handle_new_tasks(ServerWorker *w) {
    UpstreamTask *list = NULL;
    pthread_mutex_lock(&w->inbox_mutex);
    list = w->inbox_head;
    w->inbox_head = NULL;
    w->inbox_tail = NULL;
    w->wake_pending = 0;
    pthread_mutex_unlock(&w->inbox_mutex);

    while (list) {
        UpstreamTask *t = list;
        list = t->next;
        t->next = NULL;

        UpstreamConn *c = calloc(1, sizeof(UpstreamConn));
        if (!c) {
            LOG_ERROR(-1, cache_entry_url(t->entry), "Failed to allocate UpstreamConn");
            cache_entry_fail(t->entry, 500, "Internal Server Error",
                             "500 Internal Server Error: out of memory\n");
            free_task(t);
            continue;
        }

        c->entry = t->entry;
        c->fd = -1;
        c->allow_cache = t->allow_cache;
        c->addr_count = t->addr_count;
        memcpy(c->addrs, t->addrs, sizeof(c->addrs));
        memcpy(c->addr_lens, t->addr_lens, sizeof(c->addr_lens));
        c->req_data = t->req_data;
        c->req_len = t->req_len;
        t->req_data = NULL;
        free(t);

        if (start_connect_next(c) != 0) {
            LOG_ERROR(-1, cache_entry_url(c->entry),
                      "Failed to initiate TCP connection to upstream");
            cache_entry_fail(c->entry, 502, "Bad Gateway",
                             "502 Bad Gateway: failed to connect to target server\n");
            free_conn(c);
            continue;
        }

        if (add_conn(w, c) != 0) {
            LOG_ERROR(c->fd, cache_entry_url(c->entry),
                      "Failed to grow upstream connection table");
            cache_entry_fail(c->entry, 500, "Internal Server Error",
                             "500 Internal Server Error: out of memory\n");
            free_conn(c);
            continue;
        }
    }
}

static void *server_worker_main(void *arg) {
    ServerWorker *w = (ServerWorker *)arg;

    while (1) {
        pthread_mutex_lock(&w->inbox_mutex);
        int stopping = w->stop;
        pthread_mutex_unlock(&w->inbox_mutex);
        if (stopping) break;

        size_t polled_conns = w->conn_count;
        if (ensure_pfds_capacity(w, polled_conns + 1) != 0) {
            LOG_ERROR(-1, NULL, "Failed to grow upstream pollfd array, capping poll count");
            polled_conns = w->pfds_cap > 0 ? w->pfds_cap - 1 : 0;
        }

        w->pfds[0].fd = w->wake_pipe[0];
        w->pfds[0].events = POLLIN;
        w->pfds[0].revents = 0;

        uint64_t now = monotonic_ms();
        int timeout_ms = -1;

        for (size_t i = 0; i < polled_conns; i++) {
            UpstreamConn *c = w->conns[i];
            w->pfds[i + 1].fd = c->fd;
            w->pfds[i + 1].revents = 0;

            if (c->state == UP_STATE_CONNECTING || c->state == UP_STATE_SENDING) {
                w->pfds[i + 1].events = POLLOUT;
            } else if (c->paused) {
                w->pfds[i + 1].events = 0;
            } else {
                w->pfds[i + 1].events = POLLIN;
            }

            if (!c->paused) {
                uint64_t elapsed = now >= c->last_activity_ms ? (now - c->last_activity_ms) : 0;
                int rem = elapsed >= UPSTREAM_TIMEOUT_MS ? 0 : (int)(UPSTREAM_TIMEOUT_MS - elapsed);
                if (timeout_ms < 0 || rem < timeout_ms) {
                    timeout_ms = rem;
                }
            }
        }

        int rc = poll(w->pfds, (nfds_t)(polled_conns + 1), timeout_ms);
        if (rc < 0) {
            if (errno == EINTR) continue;
            LOG_ERROR(-1, NULL, "ServerWorker poll() failed: %s", strerror(errno));
            break;
        }

        if (w->pfds[0].revents & POLLIN) {
            drain_wake_pipe(w->wake_pipe[0]);
            handle_new_tasks(w);
        }

        now = monotonic_ms();
        size_t i = 0;
        while (i < w->conn_count) {
            UpstreamConn *c = w->conns[i];
            short rev = (i + 1 < w->pfds_cap) ? w->pfds[i + 1].revents : 0;

            if (cache_entry_should_abort_upstream(c->entry)) {
                LOG_INFO(c->fd, cache_entry_url(c->entry),
                         "Aborting uncacheable upstream transfer: no active clients");
                cache_entry_fail(c->entry, 502, "Bad Gateway",
                                 "502 Bad Gateway: client disconnected\n");
                remove_conn_at(w, i);
                continue;
            }

            if (c->paused && !cache_entry_is_paused(c->entry)) {
                c->paused = 0;
                c->last_activity_ms = now;
            }

            if (!c->paused && now >= c->last_activity_ms &&
                now - c->last_activity_ms >= UPSTREAM_TIMEOUT_MS) {
                LOG_ERROR(c->fd, cache_entry_url(c->entry),
                          "Upstream timeout (%d ms) in state %d",
                          UPSTREAM_TIMEOUT_MS, (int)c->state);
                cache_entry_fail(c->entry, 504, "Gateway Timeout",
                                 "504 Gateway Timeout: target server did not respond within 10 seconds\n");
                remove_conn_at(w, i);
                continue;
            }

            if (rev == 0) {
                i++;
                continue;
            }

            if (c->state == UP_STATE_CONNECTING) {
                int so_err = 0;
                socklen_t slen = sizeof(so_err);
                if (getsockopt(c->fd, SOL_SOCKET, SO_ERROR, &so_err, &slen) < 0) {
                    so_err = errno;
                }
                if (so_err != 0) {
                    int old_fd = c->fd;
                    close(c->fd);
                    c->fd = -1;
                    if (start_connect_next(c) == 0) {
                        i++;
                        continue;
                    }
                    LOG_ERROR(old_fd, cache_entry_url(c->entry),
                              "Upstream connect failed: %s", strerror(so_err));
                    cache_entry_fail(c->entry, 502, "Bad Gateway",
                                     "502 Bad Gateway: failed to connect to target server\n");
                    remove_conn_at(w, i);
                    continue;
                }
                c->state = UP_STATE_SENDING;
                c->last_activity_ms = now;
                i++;
                continue;
            }

            if (c->state == UP_STATE_SENDING) {
                ssize_t n = send(c->fd, c->req_data + c->req_sent,
                                 c->req_len - c->req_sent, MSG_NOSIGNAL);
                if (n > 0) {
                    c->req_sent += (size_t)n;
                    c->last_activity_ms = now;
                    if (c->req_sent >= c->req_len) {
                        free(c->req_data);
                        c->req_data = NULL;
                        c->hdr_buf = malloc(MAX_RESP_HDR_SIZE);
                        if (!c->hdr_buf) {
                            LOG_ERROR(c->fd, cache_entry_url(c->entry),
                                      "Failed to allocate response header buffer");
                            cache_entry_fail(c->entry, 500, "Internal Server Error",
                                             "500 Internal Server Error: out of memory\n");
                            remove_conn_at(w, i);
                            continue;
                        }
                        c->state = UP_STATE_READING_HDR;
                    }
                } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
                } else {
                    LOG_ERROR(c->fd, cache_entry_url(c->entry),
                              "Failed sending request to upstream: %s",
                              n < 0 ? strerror(errno) : "closed");
                    cache_entry_fail(c->entry, 502, "Bad Gateway",
                                     "502 Bad Gateway: error sending request to target server\n");
                    remove_conn_at(w, i);
                    continue;
                }
                i++;
                continue;
            }

            if (c->state == UP_STATE_READING_HDR) {
                ssize_t n = recv(c->fd, c->hdr_buf + c->hdr_read,
                                 MAX_RESP_HDR_SIZE - c->hdr_read, 0);
                if (n > 0) {
                    c->hdr_read += (size_t)n;
                    c->last_activity_ms = now;

                    int conn_removed = 0;
                    size_t hdr_end = 0;
                    while (c->state == UP_STATE_READING_HDR &&
                           (hdr_end = http_find_header_end(c->hdr_buf, c->hdr_read)) > 0) {
                        size_t norm_len = 0;
                        if (http_parse_and_build_response(c->hdr_buf, hdr_end,
                                                          &c->meta,
                                                          w->norm_hdr_buf,
                                                          MAX_RESP_HDR_SIZE + 1024,
                                                          &norm_len) != 0) {
                            LOG_ERROR(c->fd, cache_entry_url(c->entry),
                                      "Invalid HTTP response headers from upstream");
                            cache_entry_fail(c->entry, 502, "Bad Gateway",
                                             "502 Bad Gateway: invalid HTTP response from target server\n");
                            remove_conn_at(w, i);
                            conn_removed = 1;
                            break;
                        }

                        if (c->meta.status_code >= 100 && c->meta.status_code < 200) {
                            if (c->meta.status_code == 101 ||
                                ++c->interim_count > MAX_INTERIM_RESPONSES) {
                                LOG_ERROR(c->fd, cache_entry_url(c->entry),
                                          "Unsupported or excessive 1xx response (%d)",
                                          c->meta.status_code);
                                cache_entry_fail(c->entry, 502, "Bad Gateway",
                                                 "502 Bad Gateway: unsupported 1xx response from upstream\n");
                                remove_conn_at(w, i);
                                conn_removed = 1;
                                break;
                            }
                            LOG_DEBUG(c->fd, cache_entry_url(c->entry),
                                      "Skipping interim %d response from upstream",
                                      c->meta.status_code);
                            size_t rem = c->hdr_read - hdr_end;
                            if (rem > 0) {
                                memmove(c->hdr_buf, c->hdr_buf + hdr_end, rem);
                            }
                            c->hdr_read = rem;
                            memset(&c->meta, 0, sizeof(c->meta));
                            continue;
                        }

                        int allow = c->allow_cache && (c->meta.status_code == 200);
                        int has_exp = c->meta.has_content_length;
                        size_t exp_total = norm_len + c->meta.content_length;
                        if (has_exp && exp_total < norm_len) {
                            allow = 0;
                            has_exp = 0;
                        }

                        int cfg_rc = cache_entry_configure_response(c->entry, allow,
                                                                    has_exp, exp_total,
                                                                    w->norm_hdr_buf, norm_len);
                        if (cfg_rc < 0) {
                            LOG_ERROR(c->fd, cache_entry_url(c->entry),
                                      "Failed to store response headers in cache");
                            cache_entry_fail(c->entry, 500, "Internal Server Error",
                                             "500 Internal Server Error: out of memory\n");
                            remove_conn_at(w, i);
                            conn_removed = 1;
                            break;
                        }

                        if (c->meta.is_chunked) {
                            chunked_decoder_init(&c->chunk_dec);
                        }

                        if (c->meta.no_body || (c->meta.has_content_length && c->meta.content_length == 0)) {
                            LOG_INFO(c->fd, cache_entry_url(c->entry),
                                     "Upstream finished (status=%d, bytes=0)", c->meta.status_code);
                            cache_entry_finish(c->entry);
                            remove_conn_at(w, i);
                            conn_removed = 1;
                            break;
                        }

                        size_t extra = c->hdr_read - hdr_end;
                        int body_rc = 0;
                        if (extra > 0) {
                            body_rc = process_body_bytes(w, c, c->hdr_buf + hdr_end, extra);
                        }

                        free(c->hdr_buf);
                        c->hdr_buf = NULL;

                        if (body_rc < 0) {
                            remove_conn_at(w, i);
                            conn_removed = 1;
                            break;
                        }
                        if (body_rc == 1) {
                            LOG_INFO(c->fd, cache_entry_url(c->entry),
                                     "Upstream finished (status=%d, body=%zu bytes)",
                                     c->meta.status_code, c->body_received);
                            cache_entry_finish(c->entry);
                            remove_conn_at(w, i);
                            conn_removed = 1;
                            break;
                        }

                        c->state = UP_STATE_READING_BODY;
                        break;
                    }

                    if (conn_removed) {
                        continue;
                    }
                    if (c->state == UP_STATE_READING_HDR && c->hdr_read >= MAX_RESP_HDR_SIZE) {
                        LOG_ERROR(c->fd, cache_entry_url(c->entry),
                                  "Upstream response headers exceed maximum size");
                        cache_entry_fail(c->entry, 502, "Bad Gateway",
                                         "502 Bad Gateway: response headers too large\n");
                        remove_conn_at(w, i);
                        continue;
                    }
                } else if (n == 0) {
                    LOG_ERROR(c->fd, cache_entry_url(c->entry),
                              "Upstream closed connection before sending headers");
                    cache_entry_fail(c->entry, 502, "Bad Gateway",
                                     "502 Bad Gateway: target server closed connection prematurely\n");
                    remove_conn_at(w, i);
                    continue;
                } else if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                    LOG_ERROR(c->fd, cache_entry_url(c->entry),
                              "Error reading headers from upstream: %s", strerror(errno));
                    cache_entry_fail(c->entry, 502, "Bad Gateway",
                                     "502 Bad Gateway: error reading from target server\n");
                    remove_conn_at(w, i);
                    continue;
                }
                i++;
                continue;
            }

            if (c->state == UP_STATE_READING_BODY) {
                if (c->paused) {
                    i++;
                    continue;
                }
                ssize_t n = recv(c->fd, w->io_buf, IO_BUF_SIZE, 0);
                if (n > 0) {
                    c->last_activity_ms = now;
                    int body_rc = process_body_bytes(w, c, w->io_buf, (size_t)n);
                    if (body_rc < 0) {
                        remove_conn_at(w, i);
                        continue;
                    }
                    if (body_rc == 1) {
                        LOG_INFO(c->fd, cache_entry_url(c->entry),
                                 "Upstream finished (status=%d, body=%zu bytes)",
                                 c->meta.status_code, c->body_received);
                        cache_entry_finish(c->entry);
                        remove_conn_at(w, i);
                        continue;
                    }
                } else if (n == 0) {
                    if (c->meta.is_chunked ||
                        (c->meta.has_content_length && c->body_received < c->meta.content_length)) {
                        LOG_ERROR(c->fd, cache_entry_url(c->entry),
                                  "Upstream closed prematurely (%zu/%zu bytes)",
                                  c->body_received, c->meta.content_length);
                        cache_entry_fail(c->entry, 502, "Bad Gateway",
                                         "502 Bad Gateway: upstream closed prematurely\n");
                    } else {
                        LOG_INFO(c->fd, cache_entry_url(c->entry),
                                 "Upstream finished on EOF (status=%d, body=%zu bytes)",
                                 c->meta.status_code, c->body_received);
                        cache_entry_finish(c->entry);
                    }
                    remove_conn_at(w, i);
                    continue;
                } else if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                    LOG_ERROR(c->fd, cache_entry_url(c->entry),
                              "Error reading body from upstream: %s", strerror(errno));
                    cache_entry_fail(c->entry, 502, "Bad Gateway",
                                     "502 Bad Gateway: error reading body from target server\n");
                    remove_conn_at(w, i);
                    continue;
                }
                i++;
                continue;
            }
        }
    }

    for (size_t i = 0; i < w->conn_count; i++) {
        UpstreamConn *c = w->conns[i];
        cache_entry_fail(c->entry, 503, "Service Unavailable",
                         "503 Service Unavailable: proxy shutting down\n");
        free_conn(c);
    }
    w->conn_count = 0;

    pthread_mutex_lock(&w->inbox_mutex);
    UpstreamTask *rem = w->inbox_head;
    w->inbox_head = NULL;
    w->inbox_tail = NULL;
    pthread_mutex_unlock(&w->inbox_mutex);

    while (rem) {
        UpstreamTask *next = rem->next;
        cache_entry_fail(rem->entry, 503, "Service Unavailable",
                         "503 Service Unavailable: proxy shutting down\n");
        free_task(rem);
        rem = next;
    }

    return NULL;
}

UpstreamPool *upstream_pool_create(int num_workers) {
    UpstreamPool *pool = calloc(1, sizeof(UpstreamPool));
    if (!pool) return NULL;

    pool->num_workers = num_workers > 0 ? num_workers : 4;
    pool->num_dns_workers = pool->num_workers < 4 ? pool->num_workers : 4;
    if (pool->num_dns_workers < 2) pool->num_dns_workers = 2;

    if (pthread_mutex_init(&pool->rr_mutex, NULL) != 0) {
        free(pool);
        return NULL;
    }
    if (pthread_mutex_init(&pool->dns_mutex, NULL) != 0) {
        pthread_mutex_destroy(&pool->rr_mutex);
        free(pool);
        return NULL;
    }
    if (pthread_cond_init(&pool->dns_cond, NULL) != 0) {
        pthread_mutex_destroy(&pool->dns_mutex);
        pthread_mutex_destroy(&pool->rr_mutex);
        free(pool);
        return NULL;
    }

    pool->workers = calloc((size_t)pool->num_workers, sizeof(ServerWorker));
    pool->dns_threads = calloc((size_t)pool->num_dns_workers, sizeof(pthread_t));
    if (!pool->workers || !pool->dns_threads) {
        upstream_pool_destroy(pool);
        return NULL;
    }

    for (int i = 0; i < pool->num_workers; i++) {
        ServerWorker *w = &pool->workers[i];
        w->pool = pool;
        w->id = i;
        w->wake_pipe[0] = -1;
        w->wake_pipe[1] = -1;
        if (pthread_mutex_init(&w->inbox_mutex, NULL) != 0 ||
            create_wake_pipe(w->wake_pipe) != 0) {
            upstream_pool_destroy(pool);
            return NULL;
        }
        w->io_buf = malloc(IO_BUF_SIZE);
        w->decode_buf = malloc(IO_BUF_SIZE);
        w->norm_hdr_buf = malloc(MAX_RESP_HDR_SIZE + 1024);
        w->pfds_cap = 32;
        w->pfds = calloc(w->pfds_cap, sizeof(struct pollfd));
        if (!w->io_buf || !w->decode_buf || !w->norm_hdr_buf || !w->pfds) {
            upstream_pool_destroy(pool);
            return NULL;
        }
    }

    return pool;
}

int upstream_pool_start(UpstreamPool *pool) {
    if (!pool) return -1;

    for (int i = 0; i < pool->num_dns_workers; i++) {
        if (pthread_create(&pool->dns_threads[i], NULL, dns_worker_main, pool) != 0) {
            pool->num_dns_workers = i;
            upstream_pool_stop_and_join(pool);
            return -1;
        }
        pool->dns_running = 1;
    }

    for (int i = 0; i < pool->num_workers; i++) {
        if (pthread_create(&pool->workers[i].thread, NULL, server_worker_main,
                           &pool->workers[i]) != 0) {
            upstream_pool_stop_and_join(pool);
            return -1;
        }
        pool->workers[i].running = 1;
    }

    return 0;
}

int upstream_pool_submit(UpstreamPool *pool,
                         CacheEntry *entry,
                         const char *host,
                         const char *port,
                         int allow_cache,
                         char *req_data,
                         size_t req_len) {
    if (!pool || !entry || !host || !port || !req_data) return -1;

    UpstreamTask *task = calloc(1, sizeof(UpstreamTask));
    if (!task) return -1;

    task->entry = entry;
    snprintf(task->host, sizeof(task->host), "%s", host);
    snprintf(task->port, sizeof(task->port), "%s", port);
    task->allow_cache = allow_cache;
    task->req_data = req_data;
    task->req_len = req_len;

    if (try_parse_numeric_addr(host, port, task)) {
        enqueue_to_server_worker(pool, task);
        return 0;
    }

    pthread_mutex_lock(&pool->dns_mutex);
    if (pool->dns_stop || pool->dns_count >= DNS_QUEUE_CAPACITY) {
        pthread_mutex_unlock(&pool->dns_mutex);
        task->req_data = NULL;
        free(task);
        return -2;
    }
    task->next = NULL;
    if (pool->dns_tail) {
        pool->dns_tail->next = task;
    } else {
        pool->dns_head = task;
    }
    pool->dns_tail = task;
    pool->dns_count++;
    pthread_cond_signal(&pool->dns_cond);
    pthread_mutex_unlock(&pool->dns_mutex);

    return 0;
}

void upstream_pool_wake_worker(void *ctx, int worker_id) {
    UpstreamPool *pool = (UpstreamPool *)ctx;
    if (!pool || worker_id < 0 || worker_id >= pool->num_workers) return;
    worker_wake(&pool->workers[worker_id]);
}

void upstream_pool_stop_and_join(UpstreamPool *pool) {
    if (!pool) return;

    pthread_mutex_lock(&pool->dns_mutex);
    pool->dns_stop = 1;
    pthread_cond_broadcast(&pool->dns_cond);
    pthread_mutex_unlock(&pool->dns_mutex);

    if (pool->dns_running) {
        for (int i = 0; i < pool->num_dns_workers; i++) {
            pthread_join(pool->dns_threads[i], NULL);
        }
        pool->dns_running = 0;
    }

    for (int i = 0; i < pool->num_workers; i++) {
        ServerWorker *w = &pool->workers[i];
        pthread_mutex_lock(&w->inbox_mutex);
        w->stop = 1;
        pthread_mutex_unlock(&w->inbox_mutex);
        worker_wake(w);
    }

    for (int i = 0; i < pool->num_workers; i++) {
        if (pool->workers[i].running) {
            pthread_join(pool->workers[i].thread, NULL);
            pool->workers[i].running = 0;
        }
    }
}

void upstream_pool_destroy(UpstreamPool *pool) {
    if (!pool) return;

    if (pool->workers) {
        for (int i = 0; i < pool->num_workers; i++) {
            ServerWorker *w = &pool->workers[i];
            if (w->wake_pipe[0] >= 0) close(w->wake_pipe[0]);
            if (w->wake_pipe[1] >= 0) close(w->wake_pipe[1]);
            pthread_mutex_destroy(&w->inbox_mutex);
            free(w->conns);
            free(w->pfds);
            free(w->io_buf);
            free(w->decode_buf);
            free(w->norm_hdr_buf);
        }
        free(pool->workers);
    }

    free(pool->dns_threads);
    pthread_cond_destroy(&pool->dns_cond);
    pthread_mutex_destroy(&pool->dns_mutex);
    pthread_mutex_destroy(&pool->rr_mutex);
    free(pool);
}

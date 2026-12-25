#define _POSIX_C_SOURCE 200809L

#include "client_pool.h"
#include "http.h"
#include "logger.h"
#include "net.h"

#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define MAX_REQ_BODY_SIZE (64UL * 1024UL * 1024UL)

typedef enum {
    CS_READ_REQ_HDR = 0,
    CS_READ_REQ_BODY,
    CS_STREAM_CACHE,
    CS_SEND_ERR
} ClientState;

typedef struct {
    int fd;
    ClientState state;

    char *req_buf;
    size_t req_read;

    HttpRequest req;

    char *full_req;
    size_t full_req_len;
    size_t body_offset;
    size_t body_read;

    CacheEntry *entry;
    CacheReaderCursor cursor;
    int want_write;

    char err_buf[1024];
    size_t err_len;
    size_t err_sent;
} ClientSession;

typedef struct {
    ClientPool *pool;
    int id;
    pthread_t thread;
    int running;
    int wake_pipe[2];

    pthread_mutex_t wake_mutex;
    int wake_pending;
    int stop;

    ClientSession **sessions;
    size_t session_count;
    size_t session_cap;

    struct pollfd *pfds;
    size_t pfds_cap;

    char *scratch;
    char *out_req_tmp;
} ClientWorker;

struct ClientPool {
    int num_workers;
    ClientWorker *workers;
    Cache *cache;
    UpstreamPool *upstream;

    pthread_mutex_t queue_mutex;
    int *queue_fds;
    int q_head;
    int q_tail;
    int q_count;
    int q_cap;
    int next_worker;
    int stopping;
};

static void worker_wake(ClientWorker *w) {
    int need_write = 0;
    pthread_mutex_lock(&w->wake_mutex);
    if (!w->wake_pending) {
        w->wake_pending = 1;
        need_write = 1;
    }
    pthread_mutex_unlock(&w->wake_mutex);

    if (need_write) {
        char b = 1;
        ssize_t r = write(w->wake_pipe[1], &b, 1);
        (void)r;
    }
}

static void free_session(ClientSession *s) {
    if (!s) return;
    if (s->entry) {
        cache_release_reader(s->entry, &s->cursor);
        s->entry = NULL;
    }
    if (s->fd >= 0) close(s->fd);
    free(s->req_buf);
    free(s->full_req);
    free(s);
}

static int ensure_pfds_capacity(ClientWorker *w, size_t need_pfds) {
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

static void remove_session_at(ClientWorker *w, size_t idx) {
    free_session(w->sessions[idx]);
    size_t last = w->session_count - 1;
    if (idx != last) {
        w->sessions[idx] = w->sessions[last];
        if (idx + 1 < w->pfds_cap && last + 1 < w->pfds_cap) {
            w->pfds[idx + 1] = w->pfds[last + 1];
        }
    }
    if (last + 1 < w->pfds_cap) {
        w->pfds[last + 1].fd = -1;
        w->pfds[last + 1].events = 0;
        w->pfds[last + 1].revents = 0;
    }
    w->session_count--;
}

static int add_session(ClientWorker *w, ClientSession *s) {
    if (ensure_pfds_capacity(w, w->session_count + 2) != 0) {
        return -1;
    }
    if (w->session_count == w->session_cap) {
        size_t new_cap = w->session_cap == 0 ? 16 : w->session_cap * 2;
        if (new_cap > SIZE_MAX / sizeof(ClientSession *)) return -1;
        ClientSession **ns = realloc(w->sessions, new_cap * sizeof(ClientSession *));
        if (!ns) return -1;
        w->sessions = ns;
        w->session_cap = new_cap;
    }
    w->sessions[w->session_count] = s;
    w->pfds[w->session_count + 1].fd = -1;
    w->pfds[w->session_count + 1].events = 0;
    w->pfds[w->session_count + 1].revents = 0;
    w->session_count++;
    return 0;
}

static void set_session_error(ClientSession *s, int status_code,
                              const char *reason, const char *body_text) {
    if (s->entry) {
        cache_release_reader(s->entry, &s->cursor);
        s->entry = NULL;
    }
    free(s->req_buf);
    s->req_buf = NULL;
    free(s->full_req);
    s->full_req = NULL;

    s->err_len = format_http_error(s->err_buf, sizeof(s->err_buf),
                                   status_code, reason, body_text);
    s->err_sent = 0;
    s->state = CS_SEND_ERR;
}

static void dispatch_request(ClientWorker *w, ClientSession *s) {
    ClientPool *pool = w->pool;
    int can_use_cache = (s->req.method == HTTP_METHOD_GET && !s->req.has_range);

    if (can_use_cache) {
        int is_owner = 0;
        int is_complete_hit = 0;
        CacheEntry *entry = cache_get_or_create(pool->cache, s->req.cache_url,
                                                &s->cursor, &is_owner, &is_complete_hit);
        if (!entry) {
            LOG_ERROR(s->fd, s->req.cache_url, "Failed to allocate cache entry");
            set_session_error(s, 500, "Internal Server Error",
                              "500 Internal Server Error: out of memory\n");
            return;
        }

        s->entry = entry;

        if (!is_owner) {
            free(s->full_req);
            s->full_req = NULL;
            LOG_INFO(s->fd, s->req.cache_url, "Cache HIT (%s)",
                     is_complete_hit ? "complete" : "in-flight");
            s->state = CS_STREAM_CACHE;
            s->want_write = is_complete_hit ? 1 : 0;
            return;
        }

        LOG_INFO(s->fd, s->req.cache_url, "Cache MISS, starting upstream fetch");
        int rc = upstream_pool_submit(pool->upstream, entry,
                                      s->req.host, s->req.port, 1,
                                      s->full_req, s->full_req_len);
        if (rc != 0) {
            if (rc == -2) {
                LOG_WARN(s->fd, s->req.cache_url, "Upstream queue full, returning 503");
                cache_entry_fail(entry, 503, "Service Unavailable",
                                 "503 Service Unavailable: upstream queue is full\n");
            } else {
                LOG_ERROR(s->fd, s->req.cache_url, "Failed to submit upstream task");
                cache_entry_fail(entry, 500, "Internal Server Error",
                                 "500 Internal Server Error: failed to schedule request\n");
            }
            free(s->full_req);
            s->full_req = NULL;
        } else {
            s->full_req = NULL;
        }
        s->state = CS_STREAM_CACHE;
        s->want_write = 0;
        return;
    }

    LOG_INFO(s->fd, s->req.cache_url, "Direct uncached %s request", s->req.method_str);
    CacheEntry *entry = cache_create_private(pool->cache, s->req.cache_url, &s->cursor);
    if (!entry) {
        LOG_ERROR(s->fd, s->req.cache_url, "Failed to allocate private stream entry");
        set_session_error(s, 500, "Internal Server Error",
                          "500 Internal Server Error: out of memory\n");
        return;
    }

    s->entry = entry;
    int rc = upstream_pool_submit(pool->upstream, entry,
                                  s->req.host, s->req.port, 0,
                                  s->full_req, s->full_req_len);
    if (rc != 0) {
        if (rc == -2) {
            LOG_WARN(s->fd, s->req.cache_url, "Upstream queue full, returning 503");
            cache_entry_fail(entry, 503, "Service Unavailable",
                             "503 Service Unavailable: upstream queue is full\n");
        } else {
            LOG_ERROR(s->fd, s->req.cache_url, "Failed to submit direct upstream task");
            cache_entry_fail(entry, 500, "Internal Server Error",
                             "500 Internal Server Error: failed to schedule request\n");
        }
        free(s->full_req);
        s->full_req = NULL;
    } else {
        s->full_req = NULL;
    }
    s->state = CS_STREAM_CACHE;
    s->want_write = 0;
}

static int drive_cache_stream(ClientWorker *w, ClientSession *s) {
    for (int iter = 0; iter < 4; iter++) {
        size_t avail_len = 0;
        int err_status = 502;
        char err_reason[64];
        char err_body[256];

        CacheReadStatus st = cache_entry_peek(s->entry, &s->cursor, w->id,
                                              w->scratch, IO_BUF_SIZE, &avail_len,
                                              &err_status,
                                              err_reason, sizeof(err_reason),
                                              err_body, sizeof(err_body));
        if (st == CACHE_READ_ERROR) {
            set_session_error(s, err_status, err_reason, err_body);
            return 0;
        }
        if (st == CACHE_READ_EOF) {
            return 1;
        }
        if (st == CACHE_READ_WAIT) {
            s->want_write = 0;
            return 0;
        }

        ssize_t n = send(s->fd, w->scratch, avail_len, MSG_NOSIGNAL);
        if (n > 0) {
            cache_entry_advance(s->entry, &s->cursor, (size_t)n);
            if ((size_t)n < avail_len) {
                s->want_write = 1;
                return 0;
            }
            s->want_write = 1;
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
            s->want_write = 1;
            return 0;
        }
        LOG_WARN(s->fd, s->req.cache_url,
                 "Client disconnected during response transfer: %s",
                 n < 0 ? strerror(errno) : "closed");
        return 1;
    }
    return 0;
}

static void drain_pending_clients(ClientWorker *w) {
    ClientPool *pool = w->pool;

    pthread_mutex_lock(&w->wake_mutex);
    w->wake_pending = 0;
    pthread_mutex_unlock(&w->wake_mutex);

    while (1) {
        int fd = -1;
        int remaining = 0;
        int next_wid = -1;

        pthread_mutex_lock(&pool->queue_mutex);
        if (pool->q_count > 0 && !pool->stopping) {
            fd = pool->queue_fds[pool->q_head];
            pool->q_head = (pool->q_head + 1) % pool->q_cap;
            pool->q_count--;
            remaining = pool->q_count;
            if (remaining > 0) {
                next_wid = pool->next_worker;
                pool->next_worker = (pool->next_worker + 1) % pool->num_workers;
            }
        }
        pthread_mutex_unlock(&pool->queue_mutex);

        if (fd < 0) break;

        ClientSession *s = calloc(1, sizeof(ClientSession));
        if (!s) {
            LOG_ERROR(fd, NULL, "Failed to allocate ClientSession");
            send_quick_http_error(fd, 500, "Internal Server Error",
                                  "500 Internal Server Error: out of memory\n");
            close(fd);
            continue;
        }

        s->fd = fd;
        s->state = CS_READ_REQ_HDR;
        s->req_buf = malloc(MAX_REQ_HDR_SIZE + 1);
        if (!s->req_buf) {
            LOG_ERROR(fd, NULL, "Failed to allocate request header buffer");
            send_quick_http_error(fd, 500, "Internal Server Error",
                                  "500 Internal Server Error: out of memory\n");
            free_session(s);
            continue;
        }

        if (add_session(w, s) != 0) {
            LOG_ERROR(fd, NULL, "Failed to expand client session array");
            send_quick_http_error(fd, 500, "Internal Server Error",
                                  "500 Internal Server Error: out of memory\n");
            free_session(s);
            continue;
        }

        if (remaining > 0 && next_wid >= 0 && next_wid != w->id) {
            worker_wake(&pool->workers[next_wid]);
            break;
        }
    }
}

static void *client_worker_main(void *arg) {
    ClientWorker *w = (ClientWorker *)arg;

    while (1) {
        pthread_mutex_lock(&w->wake_mutex);
        int stopping = w->stop;
        pthread_mutex_unlock(&w->wake_mutex);
        if (stopping) break;

        size_t polled_sessions = w->session_count;
        if (ensure_pfds_capacity(w, polled_sessions + 1) != 0) {
            LOG_ERROR(-1, NULL, "Failed to grow client pollfd array, capping poll count");
            polled_sessions = w->pfds_cap > 0 ? w->pfds_cap - 1 : 0;
        }

        w->pfds[0].fd = w->wake_pipe[0];
        w->pfds[0].events = POLLIN;
        w->pfds[0].revents = 0;

        for (size_t i = 0; i < polled_sessions; i++) {
            ClientSession *s = w->sessions[i];
            w->pfds[i + 1].fd = s->fd;
            w->pfds[i + 1].revents = 0;
            if (s->state == CS_READ_REQ_HDR || s->state == CS_READ_REQ_BODY) {
                w->pfds[i + 1].events = POLLIN;
            } else if (s->state == CS_SEND_ERR) {
                w->pfds[i + 1].events = POLLOUT;
            } else if (s->state == CS_STREAM_CACHE) {
                w->pfds[i + 1].events = s->want_write ? (POLLOUT | POLLIN) : POLLIN;
            }
        }

        int rc = poll(w->pfds, (nfds_t)(polled_sessions + 1), -1);
        if (rc < 0) {
            if (errno == EINTR) continue;
            LOG_ERROR(-1, NULL, "ClientWorker poll() failed: %s", strerror(errno));
            break;
        }

        int woke = 0;
        if (w->pfds[0].revents & POLLIN) {
            drain_wake_pipe(w->wake_pipe[0]);
            drain_pending_clients(w);
            woke = 1;
        }

        size_t i = 0;
        while (i < w->session_count) {
            ClientSession *s = w->sessions[i];
            short rev = (i + 1 < w->pfds_cap) ? w->pfds[i + 1].revents : 0;

            if (s->state == CS_READ_REQ_HDR) {
                if (!(rev & (POLLIN | POLLHUP | POLLERR))) {
                    i++;
                    continue;
                }
                ssize_t n = recv(s->fd, s->req_buf + s->req_read,
                                 (MAX_REQ_HDR_SIZE + 1) - s->req_read, 0);
                if (n > 0) {
                    s->req_read += (size_t)n;
                    size_t hdr_end = http_find_header_end(s->req_buf, s->req_read);
                    if (hdr_end > 0) {
                        if (hdr_end > MAX_REQ_HDR_SIZE) {
                            LOG_WARN(s->fd, NULL, "Client request headers exceed 16 KB limit");
                            set_session_error(s, 400, "Bad Request",
                                              "400 Bad Request: request headers exceed 16 KB limit\n");
                            i++;
                            continue;
                        }
                        size_t out_len = 0;
                        HttpParseResult pr = http_parse_and_build_request(
                            s->req_buf, hdr_end, &s->req,
                            w->out_req_tmp, MAX_REQ_HDR_SIZE + 1024, &out_len);
                        if (pr == HTTP_PARSE_BAD_REQUEST) {
                            LOG_WARN(s->fd, NULL, "Malformed HTTP request from client");
                            set_session_error(s, 400, "Bad Request",
                                              "400 Bad Request: malformed HTTP request\n");
                            i++;
                            continue;
                        }
                        if (pr == HTTP_PARSE_UNSUPPORTED_METHOD) {
                            LOG_WARN(s->fd, NULL, "Unsupported HTTP method or transfer encoding");
                            set_session_error(s, 501, "Not Implemented",
                                              "501 Not Implemented: method is not supported\n");
                            i++;
                            continue;
                        }
                        if (pr != HTTP_PARSE_OK) {
                            LOG_ERROR(s->fd, NULL, "Internal error rebuilding client request");
                            set_session_error(s, 500, "Internal Server Error",
                                              "500 Internal Server Error: failed to build request\n");
                            i++;
                            continue;
                        }

                        size_t body_len = s->req.has_content_length ? s->req.content_length : 0;
                        if (body_len > MAX_REQ_BODY_SIZE) {
                            LOG_WARN(s->fd, s->req.cache_url, "Client request body too large");
                            set_session_error(s, 400, "Bad Request",
                                              "400 Bad Request: request body too large\n");
                            i++;
                            continue;
                        }

                        s->full_req = malloc(out_len + body_len);
                        if (!s->full_req) {
                            LOG_ERROR(s->fd, s->req.cache_url, "Failed to allocate request buffer");
                            set_session_error(s, 500, "Internal Server Error",
                                              "500 Internal Server Error: out of memory\n");
                            i++;
                            continue;
                        }

                        memcpy(s->full_req, w->out_req_tmp, out_len);
                        s->body_offset = out_len;
                        s->full_req_len = out_len + body_len;
                        s->body_read = 0;

                        size_t extra = s->req_read - hdr_end;
                        if (extra > 0 && body_len > 0) {
                            size_t copy = extra < body_len ? extra : body_len;
                            memcpy(s->full_req + out_len, s->req_buf + hdr_end, copy);
                            s->body_read = copy;
                        }

                        free(s->req_buf);
                        s->req_buf = NULL;

                        if (s->body_read < body_len) {
                            s->state = CS_READ_REQ_BODY;
                            i++;
                            continue;
                        }

                        dispatch_request(w, s);
                        if (s->state == CS_STREAM_CACHE) {
                            if (drive_cache_stream(w, s) != 0) {
                                remove_session_at(w, i);
                                continue;
                            }
                        }
                        i++;
                        continue;
                    } else if (s->req_read > MAX_REQ_HDR_SIZE) {
                        LOG_WARN(s->fd, NULL, "Client request headers exceed 16 KB limit");
                        set_session_error(s, 400, "Bad Request",
                                          "400 Bad Request: request headers exceed 16 KB limit\n");
                        i++;
                        continue;
                    }
                } else if (n == 0) {
                    if (s->req_read > 0) {
                        LOG_WARN(s->fd, NULL, "Client closed connection with incomplete headers");
                    }
                    remove_session_at(w, i);
                    continue;
                } else if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                    LOG_WARN(s->fd, NULL, "Error reading client request: %s", strerror(errno));
                    remove_session_at(w, i);
                    continue;
                }
                i++;
                continue;
            }

            if (s->state == CS_READ_REQ_BODY) {
                if (!(rev & (POLLIN | POLLHUP | POLLERR))) {
                    i++;
                    continue;
                }
                size_t rem = (s->full_req_len - s->body_offset) - s->body_read;
                ssize_t n = recv(s->fd, s->full_req + s->body_offset + s->body_read, rem, 0);
                if (n > 0) {
                    s->body_read += (size_t)n;
                    if (s->body_read >= (s->full_req_len - s->body_offset)) {
                        dispatch_request(w, s);
                        if (s->state == CS_STREAM_CACHE) {
                            if (drive_cache_stream(w, s) != 0) {
                                remove_session_at(w, i);
                                continue;
                            }
                        }
                    }
                } else if (n == 0) {
                    LOG_WARN(s->fd, s->req.cache_url,
                             "Client closed connection before sending full request body");
                    remove_session_at(w, i);
                    continue;
                } else if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                    LOG_WARN(s->fd, s->req.cache_url,
                             "Error reading client request body: %s", strerror(errno));
                    remove_session_at(w, i);
                    continue;
                }
                i++;
                continue;
            }

            if (s->state == CS_STREAM_CACHE) {
                if (rev & (POLLERR | POLLHUP)) {
                    LOG_WARN(s->fd, s->req.cache_url, "Client disconnected while streaming");
                    remove_session_at(w, i);
                    continue;
                }
                if (rev & POLLIN) {
                    char peek_ch;
                    ssize_t pr = recv(s->fd, &peek_ch, 1, MSG_PEEK);
                    if (pr == 0 || (pr < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)) {
                        LOG_WARN(s->fd, s->req.cache_url, "Client closed connection early");
                        remove_session_at(w, i);
                        continue;
                    }
                }
                if (woke || (rev & POLLOUT)) {
                    if (drive_cache_stream(w, s) != 0) {
                        remove_session_at(w, i);
                        continue;
                    }
                }
                i++;
                continue;
            }

            if (s->state == CS_SEND_ERR) {
                if (!(rev & (POLLOUT | POLLHUP | POLLERR))) {
                    i++;
                    continue;
                }
                ssize_t n = send(s->fd, s->err_buf + s->err_sent,
                                 s->err_len - s->err_sent, MSG_NOSIGNAL);
                if (n > 0) {
                    s->err_sent += (size_t)n;
                    if (s->err_sent >= s->err_len) {
                        shutdown(s->fd, SHUT_WR);
                        char drain[4096];
                        for (int d = 0; d < 16; d++) {
                            ssize_t dn = recv(s->fd, drain, sizeof(drain), 0);
                            if (dn <= 0) break;
                        }
                        remove_session_at(w, i);
                        continue;
                    }
                } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
                } else {
                    remove_session_at(w, i);
                    continue;
                }
                i++;
                continue;
            }
        }
    }

    for (size_t i = 0; i < w->session_count; i++) {
        free_session(w->sessions[i]);
    }
    w->session_count = 0;

    return NULL;
}

ClientPool *client_pool_create(int num_workers, int backlog,
                               Cache *cache, UpstreamPool *upstream) {
    ClientPool *pool = calloc(1, sizeof(ClientPool));
    if (!pool) return NULL;

    pool->num_workers = num_workers > 0 ? num_workers : 4;
    pool->q_cap = backlog > 0 ? backlog : 128;
    pool->cache = cache;
    pool->upstream = upstream;

    if (pthread_mutex_init(&pool->queue_mutex, NULL) != 0) {
        free(pool);
        return NULL;
    }

    pool->queue_fds = malloc((size_t)pool->q_cap * sizeof(int));
    pool->workers = calloc((size_t)pool->num_workers, sizeof(ClientWorker));
    if (!pool->queue_fds || !pool->workers) {
        client_pool_destroy(pool);
        return NULL;
    }

    for (int i = 0; i < pool->num_workers; i++) {
        ClientWorker *w = &pool->workers[i];
        w->pool = pool;
        w->id = i;
        w->wake_pipe[0] = -1;
        w->wake_pipe[1] = -1;
        if (pthread_mutex_init(&w->wake_mutex, NULL) != 0 ||
            create_wake_pipe(w->wake_pipe) != 0) {
            client_pool_destroy(pool);
            return NULL;
        }
        w->scratch = malloc(IO_BUF_SIZE);
        w->out_req_tmp = malloc(MAX_REQ_HDR_SIZE + 1024);
        w->pfds_cap = 32;
        w->pfds = calloc(w->pfds_cap, sizeof(struct pollfd));
        if (!w->scratch || !w->out_req_tmp || !w->pfds) {
            client_pool_destroy(pool);
            return NULL;
        }
    }

    return pool;
}

int client_pool_start(ClientPool *pool) {
    if (!pool) return -1;
    for (int i = 0; i < pool->num_workers; i++) {
        if (pthread_create(&pool->workers[i].thread, NULL, client_worker_main,
                           &pool->workers[i]) != 0) {
            client_pool_stop_and_join(pool);
            return -1;
        }
        pool->workers[i].running = 1;
    }
    return 0;
}

int client_pool_submit(ClientPool *pool, int client_fd) {
    if (!pool || client_fd < 0) return -1;

    int wid = -1;
    pthread_mutex_lock(&pool->queue_mutex);
    if (pool->stopping || pool->q_count >= pool->q_cap) {
        pthread_mutex_unlock(&pool->queue_mutex);
        return -1;
    }
    pool->queue_fds[pool->q_tail] = client_fd;
    pool->q_tail = (pool->q_tail + 1) % pool->q_cap;
    pool->q_count++;
    wid = pool->next_worker;
    pool->next_worker = (pool->next_worker + 1) % pool->num_workers;
    pthread_mutex_unlock(&pool->queue_mutex);

    worker_wake(&pool->workers[wid]);
    return 0;
}

void client_pool_wake_worker(void *ctx, int worker_id) {
    ClientPool *pool = (ClientPool *)ctx;
    if (!pool || worker_id < 0 || worker_id >= pool->num_workers) return;
    worker_wake(&pool->workers[worker_id]);
}

void client_pool_stop_and_join(ClientPool *pool) {
    if (!pool) return;

    pthread_mutex_lock(&pool->queue_mutex);
    pool->stopping = 1;
    while (pool->q_count > 0) {
        int fd = pool->queue_fds[pool->q_head];
        pool->q_head = (pool->q_head + 1) % pool->q_cap;
        pool->q_count--;
        close(fd);
    }
    pthread_mutex_unlock(&pool->queue_mutex);

    for (int i = 0; i < pool->num_workers; i++) {
        ClientWorker *w = &pool->workers[i];
        pthread_mutex_lock(&w->wake_mutex);
        w->stop = 1;
        pthread_mutex_unlock(&w->wake_mutex);
        worker_wake(w);
    }

    for (int i = 0; i < pool->num_workers; i++) {
        if (pool->workers[i].running) {
            pthread_join(pool->workers[i].thread, NULL);
            pool->workers[i].running = 0;
        }
    }
}

void client_pool_destroy(ClientPool *pool) {
    if (!pool) return;

    if (pool->workers) {
        for (int i = 0; i < pool->num_workers; i++) {
            ClientWorker *w = &pool->workers[i];
            if (w->wake_pipe[0] >= 0) close(w->wake_pipe[0]);
            if (w->wake_pipe[1] >= 0) close(w->wake_pipe[1]);
            pthread_mutex_destroy(&w->wake_mutex);
            free(w->sessions);
            free(w->pfds);
            free(w->scratch);
            free(w->out_req_tmp);
        }
        free(pool->workers);
    }

    free(pool->queue_fds);
    pthread_mutex_destroy(&pool->queue_mutex);
    free(pool);
}

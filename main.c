#define _POSIX_C_SOURCE 200809L

#include "cache.h"
#include "client_pool.h"
#include "config.h"
#include "logger.h"
#include "net.h"
#include "upstream.h"

#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define ACCEPT_EMFILE_BACKOFF_MS 100

typedef struct {
    sigset_t sigset;
    int notify_fd;
} SignalWatcherArgs;

static void *signal_watcher_thread(void *arg) {
    SignalWatcherArgs *sw = (SignalWatcherArgs *)arg;
    int sig = 0;
    if (sigwait(&sw->sigset, &sig) == 0) {
        char b = 1;
        ssize_t r = write(sw->notify_fd, &b, 1);
        (void)r;
    }
    return NULL;
}

int main(int argc, char *argv[]) {
    ProxyConfig cfg;
    if (config_parse(argc, argv, &cfg) != 0) {
        config_print_help(argv[0]);
        return 1;
    }
    if (cfg.show_help) {
        config_print_help(argv[0]);
        return 0;
    }

    if (logger_init(cfg.log_level) != 0) {
        fprintf(stderr, "Failed to initialize logger\n");
        return 1;
    }

    signal(SIGPIPE, SIG_IGN);

    SignalWatcherArgs sw_args;
    sigemptyset(&sw_args.sigset);
    sigaddset(&sw_args.sigset, SIGINT);
    sigaddset(&sw_args.sigset, SIGTERM);
    if (pthread_sigmask(SIG_BLOCK, &sw_args.sigset, NULL) != 0) {
        LOG_ERROR(-1, NULL, "pthread_sigmask failed");
        logger_destroy();
        return 1;
    }

    int shutdown_pipe[2] = {-1, -1};
    if (create_wake_pipe(shutdown_pipe) != 0) {
        LOG_ERROR(-1, NULL, "Failed to create shutdown pipe: %s", strerror(errno));
        logger_destroy();
        return 1;
    }
    sw_args.notify_fd = shutdown_pipe[1];

    pthread_t sig_thread;
    int sig_thread_started = 0;
    if (pthread_create(&sig_thread, NULL, signal_watcher_thread, &sw_args) != 0) {
        LOG_ERROR(-1, NULL, "Failed to start signal watcher thread");
        close(shutdown_pipe[0]);
        close(shutdown_pipe[1]);
        logger_destroy();
        return 1;
    }
    sig_thread_started = 1;

    Cache *cache = cache_create(cfg.cache_initial_size, cfg.cache_max_size, cfg.cache_ttl_sec);
    UpstreamPool *upstream = upstream_pool_create(cfg.max_client_threads);
    ClientPool *clients = client_pool_create(cfg.max_client_threads, cfg.backlog, cache, upstream);
    int listen_fd = -1;
    int exit_code = 0;

    if (!cache || !upstream || !clients) {
        LOG_ERROR(-1, NULL, "Failed to allocate proxy subsystems");
        exit_code = 1;
        goto shutdown;
    }

    cache_set_wake_callbacks(cache,
                             client_pool_wake_worker, clients,
                             upstream_pool_wake_worker, upstream);

    if (cache_start_gc(cache) != 0 ||
        upstream_pool_start(upstream) != 0 ||
        client_pool_start(clients) != 0) {
        LOG_ERROR(-1, NULL, "Failed to start worker threads");
        exit_code = 1;
        goto shutdown;
    }

    listen_fd = create_listen_socket(cfg.port, cfg.backlog);
    if (listen_fd < 0) {
        exit_code = 1;
        goto shutdown;
    }

    LOG_NOTICE(listen_fd, NULL,
               "HTTP/1.0 caching proxy listening on port %d (threads=%d, cache=%zu..%zu bytes, ttl=%ds, backlog=%d)",
               cfg.port, cfg.max_client_threads,
               cfg.cache_initial_size, cfg.cache_max_size,
               cfg.cache_ttl_sec, cfg.backlog);

    uint64_t accept_backoff_until_ms = 0;

    while (1) {
        struct pollfd pfds[2];
        int poll_timeout = -1;

        if (accept_backoff_until_ms > 0) {
            uint64_t now = monotonic_ms();
            if (now < accept_backoff_until_ms) {
                uint64_t rem = accept_backoff_until_ms - now;
                poll_timeout = rem > 1000 ? 1000 : (int)rem;
                pfds[0].fd = -1;
                pfds[0].events = 0;
                pfds[0].revents = 0;
            } else {
                accept_backoff_until_ms = 0;
                pfds[0].fd = listen_fd;
                pfds[0].events = POLLIN;
                pfds[0].revents = 0;
            }
        } else {
            pfds[0].fd = listen_fd;
            pfds[0].events = POLLIN;
            pfds[0].revents = 0;
        }

        pfds[1].fd = shutdown_pipe[0];
        pfds[1].events = POLLIN;
        pfds[1].revents = 0;

        int rc = poll(pfds, 2, poll_timeout);
        if (rc < 0) {
            if (errno == EINTR) continue;
            LOG_ERROR(listen_fd, NULL, "Accept poll() failed: %s", strerror(errno));
            exit_code = 1;
            break;
        }

        if (pfds[1].revents & POLLIN) {
            drain_wake_pipe(shutdown_pipe[0]);
            LOG_NOTICE(-1, NULL, "Received shutdown signal");
            break;
        }

        if (pfds[0].fd >= 0 && (pfds[0].revents & POLLIN)) {
            while (1) {
                int client_fd = accept(listen_fd, NULL, NULL);
                if (client_fd < 0) {
                    if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                    if (errno == EINTR) continue;
                    if (errno == EMFILE || errno == ENFILE) {
                        LOG_WARN(listen_fd, NULL,
                                 "File descriptor limit reached (%s), pausing accept() for %d ms",
                                 strerror(errno), ACCEPT_EMFILE_BACKOFF_MS);
                        accept_backoff_until_ms = monotonic_ms() + ACCEPT_EMFILE_BACKOFF_MS;
                        break;
                    }
                    LOG_ERROR(listen_fd, NULL, "accept() failed: %s", strerror(errno));
                    break;
                }

                if (set_nonblocking(client_fd) != 0) {
                    LOG_ERROR(client_fd, NULL, "set_nonblocking(client_fd) failed: %s",
                              strerror(errno));
                    send_quick_http_error(client_fd, 500, "Internal Server Error",
                                          "500 Internal Server Error: socket configuration failed\n");
                    close(client_fd);
                    continue;
                }

                if (client_pool_submit(clients, client_fd) != 0) {
                    LOG_WARN(client_fd, NULL,
                             "Pending connection queue overflow (backlog=%d), returning 503",
                             cfg.backlog);
                    send_quick_http_error(client_fd, 503, "Service Unavailable",
                                          "503 Service Unavailable: connection queue is full\n");
                    close(client_fd);
                }
            }
        }
    }

shutdown:
    if (listen_fd >= 0) {
        close(listen_fd);
        listen_fd = -1;
    }

    if (clients) {
        client_pool_stop_and_join(clients);
    }
    if (upstream) {
        upstream_pool_stop_and_join(upstream);
    }
    LOG_NOTICE(-1, NULL, "All connections closed");

    if (cache) {
        cache_destroy(cache);
        cache = NULL;
    }

    if (sig_thread_started) {
        if (exit_code != 0) {
            pthread_kill(sig_thread, SIGTERM);
        }
        pthread_join(sig_thread, NULL);
    }
    LOG_NOTICE(-1, NULL, "All threads have finished");

    client_pool_destroy(clients);
    upstream_pool_destroy(upstream);

    close(shutdown_pipe[0]);
    close(shutdown_pipe[1]);

    LOG_NOTICE(-1, NULL, "Proxy finished");
    logger_destroy();
    return exit_code;
}

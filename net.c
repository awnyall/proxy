#define _POSIX_C_SOURCE 200809L

#include "net.h"
#include "logger.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -1;
    if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) return -1;
    return 0;
}

int create_listen_socket(int port, int backlog) {
    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) {
        LOG_ERROR(-1, NULL, "socket() failed: %s", strerror(errno));
        return -1;
    }

    int opt = 1;
    if (setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        LOG_WARN(listen_fd, NULL, "setsockopt(SO_REUSEADDR) failed: %s", strerror(errno));
    }

    if (set_nonblocking(listen_fd) < 0) {
        LOG_ERROR(listen_fd, NULL, "set_nonblocking(listen_fd) failed: %s", strerror(errno));
        close(listen_fd);
        return -1;
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons((uint16_t)port);

    if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        LOG_ERROR(listen_fd, NULL, "bind(port=%d) failed: %s", port, strerror(errno));
        close(listen_fd);
        return -1;
    }

    int listen_backlog = backlog > 128 ? backlog : 128;
    if (listen(listen_fd, listen_backlog) < 0) {
        LOG_ERROR(listen_fd, NULL, "listen() failed: %s", strerror(errno));
        close(listen_fd);
        return -1;
    }

    return listen_fd;
}

int create_wake_pipe(int pipefd[2]) {
    if (pipe(pipefd) < 0) {
        return -1;
    }
    if (set_nonblocking(pipefd[0]) < 0 || set_nonblocking(pipefd[1]) < 0) {
        close(pipefd[0]);
        close(pipefd[1]);
        return -1;
    }
    return 0;
}

void drain_wake_pipe(int fd) {
    char tmp[64];
    while (1) {
        ssize_t n = read(fd, tmp, sizeof(tmp));
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            break;
        }
    }
}

uint64_t monotonic_ms(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        return 0;
    }
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)(ts.tv_nsec / 1000000L);
}

size_t format_http_error(char *buf, size_t cap, int status_code,
                         const char *reason, const char *body_text) {
    const char *safe_reason = reason ? reason : "Error";
    const char *safe_body = body_text ? body_text : safe_reason;
    size_t body_len = strlen(safe_body);

    int n = snprintf(buf, cap,
                     "HTTP/1.0 %d %s\r\n"
                     "Content-Type: text/plain; charset=utf-8\r\n"
                     "Content-Length: %zu\r\n"
                     "Connection: close\r\n\r\n"
                     "%s",
                     status_code, safe_reason, body_len, safe_body);
    if (n < 0) return 0;
    if ((size_t)n >= cap) return cap - 1;
    return (size_t)n;
}

void send_quick_http_error(int client_fd, int status_code,
                           const char *reason, const char *body_text) {
    char buf[1024];
    size_t len = format_http_error(buf, sizeof(buf), status_code, reason, body_text);
    if (len == 0) return;

    size_t sent = 0;
    uint64_t deadline = monotonic_ms() + 200;
    while (sent < len) {
        ssize_t n = send(client_fd, buf + sent, len - sent, MSG_NOSIGNAL);
        if (n > 0) {
            sent += (size_t)n;
            continue;
        }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            uint64_t now = monotonic_ms();
            if (now >= deadline) break;
            struct pollfd pfd;
            pfd.fd = client_fd;
            pfd.events = POLLOUT;
            pfd.revents = 0;
            int r = poll(&pfd, 1, (int)(deadline - now));
            if (r <= 0) break;
            continue;
        }
        break;
    }
}

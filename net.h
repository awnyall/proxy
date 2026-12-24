#ifndef NET_H
#define NET_H

#include <stddef.h>
#include <stdint.h>
#include <sys/socket.h>

#define IO_BUF_SIZE 65536
#define UPSTREAM_TIMEOUT_MS 10000

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

int create_listen_socket(int port, int backlog);
int set_nonblocking(int fd);
int create_wake_pipe(int pipefd[2]);
void drain_wake_pipe(int fd);
uint64_t monotonic_ms(void);
size_t format_http_error(char *buf, size_t cap, int status_code,
                         const char *reason, const char *body_text);
void send_quick_http_error(int client_fd, int status_code,
                           const char *reason, const char *body_text);

#endif

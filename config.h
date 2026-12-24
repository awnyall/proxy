#ifndef CONFIG_H
#define CONFIG_H

#include "logger.h"

#include <stddef.h>

#define DEFAULT_PORT 8080
#define DEFAULT_MAX_CLIENT_THREADS 4
#define DEFAULT_CACHE_INITIAL_SIZE (1024UL * 1024UL)
#define DEFAULT_CACHE_MAX_SIZE (10UL * 1024UL * 1024UL)
#define DEFAULT_CACHE_TTL_SEC 5
#define DEFAULT_BACKLOG 128

typedef struct {
    int port;
    int max_client_threads;
    size_t cache_initial_size;
    size_t cache_max_size;
    int cache_ttl_sec;
    int backlog;
    LogLevel log_level;
    int show_help;
} ProxyConfig;

int config_parse(int argc, char *argv[], ProxyConfig *cfg);
void config_print_help(const char *prog_name);

#endif

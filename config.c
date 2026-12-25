#define _POSIX_C_SOURCE 200809L

#include "config.h"

#include <ctype.h>
#include <errno.h>
#include <getopt.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int parse_int_range(const char *str, int min_v, int max_v, int *out) {
    if (!str || str[0] == '\0') return -1;
    errno = 0;
    char *end = NULL;
    long val = strtol(str, &end, 10);
    if (errno != 0 || end == str || *end != '\0') return -1;
    if (val < min_v || val > max_v) return -1;
    *out = (int)val;
    return 0;
}

static int parse_size_bytes(const char *str, size_t *out) {
    if (!str) return -1;
    while (isspace((unsigned char)*str)) {
        str++;
    }
    if (*str == '\0' || *str == '-' || *str == '+' || !isdigit((unsigned char)*str)) {
        return -1;
    }

    errno = 0;
    char *end = NULL;
    unsigned long long val = strtoull(str, &end, 10);
    if (errno != 0 || end == str) return -1;

    unsigned long long mult = 1;
    if (*end != '\0') {
        char suffix = (char)toupper((unsigned char)*end);
        if (end[1] != '\0') {
            if (!((end[1] == 'B' || end[1] == 'b') && end[2] == '\0')) {
                return -1;
            }
        }
        if (suffix == 'K') {
            mult = 1024ULL;
        } else if (suffix == 'M') {
            mult = 1024ULL * 1024ULL;
        } else if (suffix == 'G') {
            mult = 1024ULL * 1024ULL * 1024ULL;
        } else if (suffix == 'B' && end[1] == '\0') {
            mult = 1ULL;
        } else {
            return -1;
        }
    }

    if (val == 0 || val > (unsigned long long)(SIZE_MAX / mult)) {
        return -1;
    }

    *out = (size_t)(val * mult);
    return 0;
}

void config_print_help(const char *prog_name) {
    printf("Usage: %s [OPTIONS]\n\n"
           "Multithreaded caching HTTP/1.0 proxy server.\n\n"
           "Options:\n"
           "  -p, --port PORT                 Listening port (default: %d)\n"
           "  -t, --max-client-threads NUM    Client thread pool size (default: %d)\n"
           "      --cache-initial-size SIZE   Initial cache size, supports K/M/G (default: 1M)\n"
           "      --cache-max-size SIZE       Maximum cache size, supports K/M/G (default: 10M)\n"
           "      --cache-ttl SECONDS         Cache entry TTL in seconds (default: %d)\n"
           "      --backlog NUM               Max pending connection queue size (default: %d)\n"
           "      --log-level LEVEL           Log level: ERROR, WARN, NOTICE, LOG, DEBUG (default: LOG)\n"
           "  -h, --help                      Show this help message and exit\n",
           prog_name,
           DEFAULT_PORT,
           DEFAULT_MAX_CLIENT_THREADS,
           DEFAULT_CACHE_TTL_SEC,
           DEFAULT_BACKLOG);
}

int config_parse(int argc, char *argv[], ProxyConfig *cfg) {
    memset(cfg, 0, sizeof(*cfg));
    cfg->port = DEFAULT_PORT;
    cfg->max_client_threads = DEFAULT_MAX_CLIENT_THREADS;
    cfg->cache_initial_size = DEFAULT_CACHE_INITIAL_SIZE;
    cfg->cache_max_size = DEFAULT_CACHE_MAX_SIZE;
    cfg->cache_ttl_sec = DEFAULT_CACHE_TTL_SEC;
    cfg->backlog = DEFAULT_BACKLOG;
    cfg->log_level = LOG_LEVEL_LOG;
    cfg->show_help = 0;

    int initial_set = 0;

    enum {
        OPT_CACHE_INITIAL = 1000,
        OPT_CACHE_MAX,
        OPT_CACHE_TTL,
        OPT_BACKLOG,
        OPT_LOG_LEVEL
    };

    static const struct option long_opts[] = {
        {"port",               required_argument, NULL, 'p'},
        {"max-client-threads", required_argument, NULL, 't'},
        {"cache-initial-size", required_argument, NULL, OPT_CACHE_INITIAL},
        {"cache-max-size",     required_argument, NULL, OPT_CACHE_MAX},
        {"cache-ttl",          required_argument, NULL, OPT_CACHE_TTL},
        {"backlog",            required_argument, NULL, OPT_BACKLOG},
        {"log-level",          required_argument, NULL, OPT_LOG_LEVEL},
        {"help",               no_argument,       NULL, 'h'},
        {NULL,                 0,                 NULL, 0}
    };

    optind = 1;
    int opt;
    while ((opt = getopt_long(argc, argv, "p:t:h", long_opts, NULL)) != -1) {
        switch (opt) {
            case 'p':
                if (parse_int_range(optarg, 1, 65535, &cfg->port) != 0) {
                    fprintf(stderr, "Invalid port: %s\n", optarg);
                    return -1;
                }
                break;
            case 't':
                if (parse_int_range(optarg, 1, 64, &cfg->max_client_threads) != 0) {
                    fprintf(stderr, "Invalid max-client-threads (1..64): %s\n", optarg);
                    return -1;
                }
                break;
            case OPT_CACHE_INITIAL:
                if (parse_size_bytes(optarg, &cfg->cache_initial_size) != 0) {
                    fprintf(stderr, "Invalid cache-initial-size: %s\n", optarg);
                    return -1;
                }
                initial_set = 1;
                break;
            case OPT_CACHE_MAX:
                if (parse_size_bytes(optarg, &cfg->cache_max_size) != 0) {
                    fprintf(stderr, "Invalid cache-max-size: %s\n", optarg);
                    return -1;
                }
                break;
            case OPT_CACHE_TTL:
                if (parse_int_range(optarg, 0, 86400, &cfg->cache_ttl_sec) != 0) {
                    fprintf(stderr, "Invalid cache-ttl: %s\n", optarg);
                    return -1;
                }
                break;
            case OPT_BACKLOG:
                if (parse_int_range(optarg, 1, 4096, &cfg->backlog) != 0) {
                    fprintf(stderr, "Invalid backlog (1..4096): %s\n", optarg);
                    return -1;
                }
                break;
            case OPT_LOG_LEVEL:
                if (logger_parse_level(optarg, &cfg->log_level) != 0) {
                    fprintf(stderr, "Invalid log-level: %s\n", optarg);
                    return -1;
                }
                break;
            case 'h':
                cfg->show_help = 1;
                return 0;
            default:
                return -1;
        }
    }

    if (optind < argc) {
        fprintf(stderr, "Unexpected positional argument: %s\n", argv[optind]);
        return -1;
    }

    if (cfg->cache_initial_size > cfg->cache_max_size) {
        if (!initial_set) {
            cfg->cache_initial_size = cfg->cache_max_size;
        } else {
            fprintf(stderr, "cache-initial-size cannot exceed cache-max-size\n");
            return -1;
        }
    }

    return 0;
}

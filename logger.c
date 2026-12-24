#define _POSIX_C_SOURCE 200809L

#include "logger.h"

#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <time.h>

static pthread_mutex_t g_log_mutex = PTHREAD_MUTEX_INITIALIZER;
static LogLevel g_log_level = LOG_LEVEL_LOG;

static const char *level_to_str(LogLevel level) {
    switch (level) {
        case LOG_LEVEL_ERROR:  return "ERROR";
        case LOG_LEVEL_WARN:   return "WARN";
        case LOG_LEVEL_NOTICE: return "NOTICE";
        case LOG_LEVEL_LOG:    return "LOG";
        case LOG_LEVEL_DEBUG:  return "DEBUG";
        default:               return "LOG";
    }
}

int logger_init(LogLevel level) {
    if (pthread_mutex_lock(&g_log_mutex) != 0) {
        return -1;
    }
    g_log_level = level;
    pthread_mutex_unlock(&g_log_mutex);
    return 0;
}

void logger_destroy(void) {
    pthread_mutex_lock(&g_log_mutex);
    fflush(stdout);
    pthread_mutex_unlock(&g_log_mutex);
}

void logger_set_level(LogLevel level) {
    pthread_mutex_lock(&g_log_mutex);
    g_log_level = level;
    pthread_mutex_unlock(&g_log_mutex);
}

int logger_parse_level(const char *str, LogLevel *out_level) {
    if (!str || !out_level) return -1;
    if (strcasecmp(str, "ERROR") == 0) {
        *out_level = LOG_LEVEL_ERROR;
        return 0;
    }
    if (strcasecmp(str, "WARN") == 0) {
        *out_level = LOG_LEVEL_WARN;
        return 0;
    }
    if (strcasecmp(str, "NOTICE") == 0) {
        *out_level = LOG_LEVEL_NOTICE;
        return 0;
    }
    if (strcasecmp(str, "LOG") == 0 || strcasecmp(str, "INFO") == 0) {
        *out_level = LOG_LEVEL_LOG;
        return 0;
    }
    if (strcasecmp(str, "DEBUG") == 0) {
        *out_level = LOG_LEVEL_DEBUG;
        return 0;
    }
    return -1;
}

void logger_log(LogLevel level, int fd, const char *url, const char *fmt, ...) {
    pthread_mutex_lock(&g_log_mutex);
    if (level > g_log_level) {
        pthread_mutex_unlock(&g_log_mutex);
        return;
    }

    time_t now = time(NULL);
    struct tm tm_buf;
    char ts[32];
    if (localtime_r(&now, &tm_buf) != NULL) {
        strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", &tm_buf);
    } else {
        snprintf(ts, sizeof(ts), "0000-00-00 00:00:00");
    }

    unsigned long tid = (unsigned long)pthread_self();
    const char *safe_url = (url && url[0] != '\0') ? url : "-";

    if (fd >= 0 || (url && url[0] != '\0')) {
        fprintf(stdout, "[%s] [%s] [tid=%lu] [fd=%d] [url=%s] ",
                ts, level_to_str(level), tid, fd, safe_url);
    } else {
        fprintf(stdout, "[%s] [%s] [tid=%lu] ",
                ts, level_to_str(level), tid);
    }

    va_list ap;
    va_start(ap, fmt);
    vfprintf(stdout, fmt, ap);
    va_end(ap);

    fputc('\n', stdout);
    fflush(stdout);
    pthread_mutex_unlock(&g_log_mutex);
}

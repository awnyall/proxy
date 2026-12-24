#ifndef LOGGER_H
#define LOGGER_H

#include <stddef.h>

typedef enum {
    LOG_LEVEL_ERROR = 0,
    LOG_LEVEL_WARN = 1,
    LOG_LEVEL_NOTICE = 2,
    LOG_LEVEL_LOG = 3,
    LOG_LEVEL_DEBUG = 4
} LogLevel;

int logger_init(LogLevel level);
void logger_destroy(void);
void logger_set_level(LogLevel level);
int logger_parse_level(const char *str, LogLevel *out_level);
void logger_log(LogLevel level, int fd, const char *url, const char *fmt, ...)
    __attribute__((format(printf, 4, 5)));

#define LOG_ERROR(fd, url, ...)  logger_log(LOG_LEVEL_ERROR, (fd), (url), __VA_ARGS__)
#define LOG_WARN(fd, url, ...)   logger_log(LOG_LEVEL_WARN, (fd), (url), __VA_ARGS__)
#define LOG_NOTICE(fd, url, ...) logger_log(LOG_LEVEL_NOTICE, (fd), (url), __VA_ARGS__)
#define LOG_INFO(fd, url, ...)   logger_log(LOG_LEVEL_LOG, (fd), (url), __VA_ARGS__)
#define LOG_DEBUG(fd, url, ...)  logger_log(LOG_LEVEL_DEBUG, (fd), (url), __VA_ARGS__)

#endif

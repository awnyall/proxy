#ifndef CACHE_H
#define CACHE_H

#include <stddef.h>
#include <stdint.h>

#define CACHE_CHUNK_SIZE 65536
#define CACHE_UNCACHEABLE_HIGH_WATER (512UL * 1024UL)
#define CACHE_UNCACHEABLE_LOW_WATER (256UL * 1024UL)

typedef struct Cache Cache;
typedef struct CacheEntry CacheEntry;
typedef struct CacheChunk CacheChunk;

typedef struct CacheReaderCursor {
    size_t offset;
    CacheChunk *cur_chunk;
    size_t cur_chunk_offset;
    struct CacheReaderCursor *prev;
    struct CacheReaderCursor *next;
} CacheReaderCursor;

typedef enum {
    CACHE_READ_DATA = 0,
    CACHE_READ_WAIT,
    CACHE_READ_EOF,
    CACHE_READ_ERROR
} CacheReadStatus;

typedef void (*CacheWakeCb)(void *ctx, int worker_id);

Cache *cache_create(size_t initial_size, size_t max_size, int ttl_sec);
void cache_set_wake_callbacks(Cache *cache,
                              CacheWakeCb client_cb, void *client_ctx,
                              CacheWakeCb upstream_cb, void *upstream_ctx);
int cache_start_gc(Cache *cache);
void cache_destroy(Cache *cache);

size_t cache_get_max_size(Cache *cache);

CacheEntry *cache_get_or_create(Cache *cache, const char *url,
                                CacheReaderCursor *cursor,
                                int *is_owner, int *is_complete_hit);

CacheEntry *cache_create_private(Cache *cache, const char *url,
                                 CacheReaderCursor *cursor);

void cache_release_reader(CacheEntry *entry, CacheReaderCursor *cursor);

void cache_entry_set_upstream_worker(CacheEntry *entry, int upstream_worker_id);

int cache_entry_configure_response(CacheEntry *entry,
                                   int allow_cache,
                                   int has_expected_total,
                                   size_t expected_total,
                                   const char *hdr_data,
                                   size_t hdr_len);

int cache_entry_append(CacheEntry *entry, const char *data, size_t len,
                       int *out_should_pause);

void cache_entry_finish(CacheEntry *entry);

void cache_entry_fail(CacheEntry *entry, int status_code,
                      const char *reason, const char *body_text);

int cache_entry_should_abort_upstream(CacheEntry *entry);
int cache_entry_is_paused(CacheEntry *entry);
const char *cache_entry_url(CacheEntry *entry);

CacheReadStatus cache_entry_peek(CacheEntry *entry,
                                 CacheReaderCursor *cursor,
                                 int client_worker_id,
                                 char *out_buf, size_t out_cap,
                                 size_t *out_len,
                                 int *out_err_status,
                                 char *out_err_reason, size_t reason_cap,
                                 char *out_err_body, size_t body_cap);

void cache_entry_advance(CacheEntry *entry, CacheReaderCursor *cursor, size_t n);

#endif

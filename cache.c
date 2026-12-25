#define _POSIX_C_SOURCE 200809L

#include "cache.h"
#include "logger.h"
#include "net.h"

#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define CACHE_BUCKETS 1024

typedef enum {
    CACHE_STATE_LOADING = 0,
    CACHE_STATE_READY,
    CACHE_STATE_FAILED
} CacheState;

struct CacheChunk {
    char *data;
    size_t len;
    size_t cap;
    struct CacheChunk *next;
};

struct CacheEntry {
    char *url;
    uint32_t hash;
    Cache *owner_cache;

    int in_table;
    int loading;
    int ready;
    int readers;
    int pending_cursors;
    int cacheable_meta;
    int upstream_worker_id_meta;
    size_t accounted_bytes;
    uint64_t last_used;
    uint64_t completed_at_ms;
    struct CacheEntry *hash_next;

    pthread_mutex_t mutex;
    CacheState state;
    int headers_ready;
    int cacheable;
    int can_reclaim;
    int error_status;
    char error_reason[64];
    char error_body[256];

    CacheChunk *head;
    CacheChunk *tail;
    size_t base_offset;
    size_t total_bytes;
    size_t buffered_bytes;

    CacheReaderCursor *cursor_head;
    uint64_t waiting_worker_mask;
    int upstream_worker_id;
    int upstream_paused;
};

struct Cache {
    CacheEntry *buckets[CACHE_BUCKETS];
    size_t initial_size;
    size_t current_limit;
    size_t max_size;
    size_t used_bytes;
    uint64_t ttl_ms;
    uint64_t global_tick;

    pthread_mutex_t mutex;
    pthread_cond_t gc_cond;
    pthread_t gc_thread;
    int gc_running;
    int shutdown;

    CacheWakeCb wake_client_cb;
    void *wake_client_ctx;
    CacheWakeCb wake_upstream_cb;
    void *wake_upstream_ctx;
};

static uint32_t hash_url(const char *s) {
    uint32_t h = 2166136261u;
    while (*s) {
        h ^= (unsigned char)(*s++);
        h *= 16777619u;
    }
    return h;
}

static void free_chunks(CacheChunk *head) {
    while (head) {
        CacheChunk *next = head->next;
        free(head->data);
        free(head);
        head = next;
    }
}

static void destroy_entry(CacheEntry *e) {
    if (!e) return;
    pthread_mutex_destroy(&e->mutex);
    free_chunks(e->head);
    free(e->url);
    free(e);
}

static void wake_client_workers(Cache *cache, uint64_t mask) {
    if (!cache || !cache->wake_client_cb || mask == 0) return;
    for (int i = 0; i < 64; i++) {
        if (mask & (1ULL << i)) {
            cache->wake_client_cb(cache->wake_client_ctx, i);
        }
    }
}

static void wake_upstream_worker(Cache *cache, int worker_id) {
    if (!cache || !cache->wake_upstream_cb || worker_id < 0) return;
    cache->wake_upstream_cb(cache->wake_upstream_ctx, worker_id);
}

static void unlink_entry_locked(Cache *cache, CacheEntry *target) {
    if (!target->in_table) return;
    uint32_t b = target->hash % CACHE_BUCKETS;
    CacheEntry *prev = NULL;
    CacheEntry *cur = cache->buckets[b];
    while (cur) {
        if (cur == target) {
            if (prev) {
                prev->hash_next = cur->hash_next;
            } else {
                cache->buckets[b] = cur->hash_next;
            }
            cur->hash_next = NULL;
            cur->in_table = 0;
            cache->used_bytes -= cur->accounted_bytes;
            cur->accounted_bytes = 0;
            return;
        }
        prev = cur;
        cur = cur->hash_next;
    }
}

static CacheEntry *find_entry_locked(Cache *cache, const char *url, uint32_t h) {
    uint32_t b = h % CACHE_BUCKETS;
    for (CacheEntry *e = cache->buckets[b]; e != NULL; e = e->hash_next) {
        if (e->hash == h && strcmp(e->url, url) == 0) {
            return e;
        }
    }
    return NULL;
}

static void cursor_link_locked(CacheEntry *entry, CacheReaderCursor *cursor) {
    cursor->offset = 0;
    cursor->cur_chunk = entry->head;
    cursor->cur_chunk_offset = entry->base_offset;
    cursor->prev = NULL;
    cursor->next = entry->cursor_head;
    if (entry->cursor_head) {
        entry->cursor_head->prev = cursor;
    }
    entry->cursor_head = cursor;
}

static void cursor_unlink_locked(CacheEntry *entry, CacheReaderCursor *cursor) {
    if (cursor->prev) {
        cursor->prev->next = cursor->next;
    } else if (entry->cursor_head == cursor) {
        entry->cursor_head = cursor->next;
    }
    if (cursor->next) {
        cursor->next->prev = cursor->prev;
    }
    cursor->prev = NULL;
    cursor->next = NULL;
    cursor->cur_chunk = NULL;
}

static int reclaim_uncacheable_chunks_locked(CacheEntry *entry) {
    if (entry->cacheable || !entry->can_reclaim) return -1;

    size_t min_offset = entry->total_bytes;
    if (entry->cursor_head) {
        min_offset = entry->cursor_head->offset;
        for (CacheReaderCursor *c = entry->cursor_head->next; c != NULL; c = c->next) {
            if (c->offset < min_offset) {
                min_offset = c->offset;
            }
        }
    }

    while (entry->head && entry->base_offset + entry->head->len <= min_offset) {
        CacheChunk *old = entry->head;
        entry->base_offset += old->len;
        entry->buffered_bytes -= old->len;
        entry->head = old->next;
        if (!entry->head) {
            entry->tail = NULL;
        }
        for (CacheReaderCursor *c = entry->cursor_head; c != NULL; c = c->next) {
            if (c->cur_chunk == old) {
                c->cur_chunk = entry->head;
                c->cur_chunk_offset = entry->base_offset;
            }
        }
        free(old->data);
        free(old);
    }

    if (entry->upstream_paused && entry->buffered_bytes <= CACHE_UNCACHEABLE_LOW_WATER) {
        entry->upstream_paused = 0;
        return entry->upstream_worker_id;
    }
    return -1;
}

static int append_data_locked(CacheEntry *entry, const char *data, size_t len) {
    size_t pos = 0;
    while (pos < len) {
        if (!entry->tail || entry->tail->len == entry->tail->cap) {
            CacheChunk *ch = malloc(sizeof(CacheChunk));
            if (!ch) return -1;
            ch->data = malloc(CACHE_CHUNK_SIZE);
            if (!ch->data) {
                free(ch);
                return -1;
            }
            ch->len = 0;
            ch->cap = CACHE_CHUNK_SIZE;
            ch->next = NULL;

            if (entry->tail) {
                entry->tail->next = ch;
            } else {
                entry->head = ch;
                for (CacheReaderCursor *c = entry->cursor_head; c != NULL; c = c->next) {
                    if (!c->cur_chunk) {
                        c->cur_chunk = ch;
                        c->cur_chunk_offset = entry->base_offset;
                    }
                }
            }
            entry->tail = ch;
        }

        size_t space = entry->tail->cap - entry->tail->len;
        size_t take = (len - pos) < space ? (len - pos) : space;
        memcpy(entry->tail->data + entry->tail->len, data + pos, take);
        entry->tail->len += take;
        entry->total_bytes += take;
        entry->buffered_bytes += take;
        pos += take;
    }
    return 0;
}

static CacheEntry *alloc_entry(Cache *cache, const char *url, uint32_t h, int cacheable) {
    CacheEntry *e = calloc(1, sizeof(CacheEntry));
    if (!e) return NULL;
    e->url = strdup(url);
    if (!e->url) {
        free(e);
        return NULL;
    }
    if (pthread_mutex_init(&e->mutex, NULL) != 0) {
        free(e->url);
        free(e);
        return NULL;
    }
    e->hash = h;
    e->owner_cache = cache;
    e->state = CACHE_STATE_LOADING;
    e->cacheable = cacheable;
    e->cacheable_meta = cacheable;
    e->loading = 1;
    e->readers = 1;
    e->upstream_worker_id = -1;
    e->upstream_worker_id_meta = -1;
    return e;
}

static void *cache_gc_thread(void *arg) {
    Cache *cache = (Cache *)arg;

    while (1) {
        CacheEntry *to_free_head = NULL;

        pthread_mutex_lock(&cache->mutex);
        if (!cache->shutdown) {
            struct timespec ts;
            if (clock_gettime(CLOCK_MONOTONIC, &ts) == 0) {
                ts.tv_sec += 1;
                pthread_cond_timedwait(&cache->gc_cond, &cache->mutex, &ts);
            }
        }
        if (cache->shutdown) {
            pthread_mutex_unlock(&cache->mutex);
            break;
        }

        uint64_t now = monotonic_ms();
        for (int b = 0; b < CACHE_BUCKETS; b++) {
            CacheEntry *prev = NULL;
            CacheEntry *cur = cache->buckets[b];
            while (cur) {
                CacheEntry *next = cur->hash_next;
                int expired = cur->ready && (now >= cur->completed_at_ms) &&
                              (now - cur->completed_at_ms >= cache->ttl_ms);
                if (expired && cur->readers == 0 && !cur->loading) {
                    if (prev) {
                        prev->hash_next = next;
                    } else {
                        cache->buckets[b] = next;
                    }
                    cur->in_table = 0;
                    size_t freed_sz = cur->accounted_bytes;
                    cache->used_bytes -= freed_sz;
                    cur->accounted_bytes = 0;
                    cur->hash_next = to_free_head;
                    to_free_head = cur;
                    LOG_DEBUG(-1, cur->url, "GC expired entry (%zu bytes)", freed_sz);
                } else {
                    prev = cur;
                }
                cur = next;
            }
        }

        while (cache->used_bytes > cache->current_limit &&
               cache->current_limit < cache->max_size) {
            size_t next_limit = cache->current_limit * 2;
            if (next_limit < cache->current_limit || next_limit > cache->max_size) {
                next_limit = cache->max_size;
            }
            cache->current_limit = next_limit;
            LOG_NOTICE(-1, NULL, "Cache GC expanded active limit to %zu bytes (max: %zu bytes)",
                       cache->current_limit, cache->max_size);
        }

        while (cache->used_bytes > cache->current_limit) {
            CacheEntry *victim = NULL;
            CacheEntry *victim_prev = NULL;
            int victim_bucket = -1;

            for (int b = 0; b < CACHE_BUCKETS; b++) {
                CacheEntry *prev = NULL;
                CacheEntry *cur = cache->buckets[b];
                while (cur) {
                    if (cur->readers == 0 && !cur->loading) {
                        if (!victim || cur->last_used < victim->last_used) {
                            victim = cur;
                            victim_prev = prev;
                            victim_bucket = b;
                        }
                    }
                    prev = cur;
                    cur = cur->hash_next;
                }
            }

            if (!victim) {
                break;
            }

            if (victim_prev) {
                victim_prev->hash_next = victim->hash_next;
            } else {
                cache->buckets[victim_bucket] = victim->hash_next;
            }
            victim->in_table = 0;
            size_t evicted_sz = victim->accounted_bytes;
            cache->used_bytes -= evicted_sz;
            victim->accounted_bytes = 0;
            victim->hash_next = to_free_head;
            to_free_head = victim;
            LOG_INFO(-1, victim->url, "Cache GC evicted LRU entry (%zu bytes, used=%zu/%zu)",
                     evicted_sz, cache->used_bytes, cache->current_limit);
        }

        pthread_mutex_unlock(&cache->mutex);

        while (to_free_head) {
            CacheEntry *next = to_free_head->hash_next;
            destroy_entry(to_free_head);
            to_free_head = next;
        }
    }

    return NULL;
}

Cache *cache_create(size_t initial_size, size_t max_size, int ttl_sec) {
    Cache *cache = calloc(1, sizeof(Cache));
    if (!cache) return NULL;

    cache->initial_size = initial_size;
    cache->current_limit = initial_size;
    cache->max_size = max_size;
    cache->ttl_ms = (uint64_t)ttl_sec * 1000ULL;

    if (pthread_mutex_init(&cache->mutex, NULL) != 0) {
        free(cache);
        return NULL;
    }

    pthread_condattr_t cattr;
    if (pthread_condattr_init(&cattr) != 0) {
        pthread_mutex_destroy(&cache->mutex);
        free(cache);
        return NULL;
    }
    pthread_condattr_setclock(&cattr, CLOCK_MONOTONIC);
    int rc = pthread_cond_init(&cache->gc_cond, &cattr);
    pthread_condattr_destroy(&cattr);
    if (rc != 0) {
        pthread_mutex_destroy(&cache->mutex);
        free(cache);
        return NULL;
    }

    return cache;
}

void cache_set_wake_callbacks(Cache *cache,
                              CacheWakeCb client_cb, void *client_ctx,
                              CacheWakeCb upstream_cb, void *upstream_ctx) {
    if (!cache) return;
    cache->wake_client_cb = client_cb;
    cache->wake_client_ctx = client_ctx;
    cache->wake_upstream_cb = upstream_cb;
    cache->wake_upstream_ctx = upstream_ctx;
}

int cache_start_gc(Cache *cache) {
    if (!cache) return -1;
    if (pthread_create(&cache->gc_thread, NULL, cache_gc_thread, cache) != 0) {
        return -1;
    }
    cache->gc_running = 1;
    return 0;
}

void cache_destroy(Cache *cache) {
    if (!cache) return;

    if (cache->gc_running) {
        pthread_mutex_lock(&cache->mutex);
        cache->shutdown = 1;
        pthread_cond_signal(&cache->gc_cond);
        pthread_mutex_unlock(&cache->mutex);
        pthread_join(cache->gc_thread, NULL);
        cache->gc_running = 0;
    }

    for (int b = 0; b < CACHE_BUCKETS; b++) {
        CacheEntry *cur = cache->buckets[b];
        while (cur) {
            CacheEntry *next = cur->hash_next;
            destroy_entry(cur);
            cur = next;
        }
        cache->buckets[b] = NULL;
    }

    pthread_cond_destroy(&cache->gc_cond);
    pthread_mutex_destroy(&cache->mutex);
    free(cache);
}

size_t cache_get_max_size(Cache *cache) {
    return cache ? cache->max_size : 0;
}

CacheEntry *cache_get_or_create(Cache *cache, const char *url,
                                CacheReaderCursor *cursor,
                                int *is_owner, int *is_complete_hit) {
    *is_owner = 0;
    *is_complete_hit = 0;

    uint32_t h = hash_url(url);
    uint64_t now = monotonic_ms();
    CacheEntry *expired_to_free = NULL;
    CacheEntry *result = NULL;

    pthread_mutex_lock(&cache->mutex);

    CacheEntry *existing = find_entry_locked(cache, url, h);
    if (existing) {
        int expired = existing->ready && (now >= existing->completed_at_ms) &&
                      (now - existing->completed_at_ms >= cache->ttl_ms);
        if (expired) {
            unlink_entry_locked(cache, existing);
            if (existing->readers == 0 && !existing->loading) {
                expired_to_free = existing;
            }
            LOG_INFO(-1, url, "Cache entry expired by TTL, refetching");
            existing = NULL;
        }
    }

    if (existing) {
        existing->readers++;
        existing->pending_cursors++;
        existing->last_used = ++cache->global_tick;
        *is_owner = 0;
        *is_complete_hit = existing->ready;
        result = existing;
        pthread_mutex_unlock(&cache->mutex);

        pthread_mutex_lock(&result->mutex);
        cursor_link_locked(result, cursor);
        pthread_mutex_unlock(&result->mutex);

        int ready_to_reclaim = 0;
        pthread_mutex_lock(&cache->mutex);
        result->pending_cursors--;
        if (!result->in_table && result->pending_cursors == 0) {
            ready_to_reclaim = 1;
        }
        pthread_mutex_unlock(&cache->mutex);

        if (ready_to_reclaim) {
            pthread_mutex_lock(&result->mutex);
            result->can_reclaim = 1;
            int wake_up_id = reclaim_uncacheable_chunks_locked(result);
            pthread_mutex_unlock(&result->mutex);
            if (wake_up_id >= 0) {
                wake_upstream_worker(cache, wake_up_id);
            }
        }
        return result;
    }

    CacheEntry *created = alloc_entry(cache, url, h, 1);
    if (!created) {
        pthread_mutex_unlock(&cache->mutex);
        if (expired_to_free) destroy_entry(expired_to_free);
        return NULL;
    }

    cursor_link_locked(created, cursor);

    created->in_table = 1;
    created->last_used = ++cache->global_tick;
    uint32_t b = h % CACHE_BUCKETS;
    created->hash_next = cache->buckets[b];
    cache->buckets[b] = created;
    *is_owner = 1;
    *is_complete_hit = 0;

    pthread_mutex_unlock(&cache->mutex);

    if (expired_to_free) {
        destroy_entry(expired_to_free);
    }

    return created;
}

CacheEntry *cache_create_private(Cache *cache, const char *url,
                                 CacheReaderCursor *cursor) {
    uint32_t h = hash_url(url);
    CacheEntry *created = alloc_entry(cache, url, h, 0);
    if (!created) return NULL;

    created->can_reclaim = 1;
    cursor_link_locked(created, cursor);

    return created;
}

void cache_release_reader(CacheEntry *entry, CacheReaderCursor *cursor) {
    if (!entry) return;
    Cache *cache = entry->owner_cache;

    int wake_up_id = -1;
    pthread_mutex_lock(&entry->mutex);
    if (cursor) {
        cursor_unlink_locked(entry, cursor);
    }
    wake_up_id = reclaim_uncacheable_chunks_locked(entry);
    pthread_mutex_unlock(&entry->mutex);

    int should_free = 0;
    int notify_abort_up = -1;
    pthread_mutex_lock(&cache->mutex);
    if (entry->readers > 0) {
        entry->readers--;
    }
    if (!entry->cacheable_meta && entry->readers == 0 && entry->loading) {
        notify_abort_up = entry->upstream_worker_id_meta;
    }
    if (!entry->in_table && entry->readers == 0 && !entry->loading) {
        should_free = 1;
    }
    pthread_mutex_unlock(&cache->mutex);

    if (wake_up_id >= 0) {
        wake_upstream_worker(cache, wake_up_id);
    } else if (notify_abort_up >= 0) {
        wake_upstream_worker(cache, notify_abort_up);
    }

    if (should_free) {
        destroy_entry(entry);
    }
}

void cache_entry_set_upstream_worker(CacheEntry *entry, int upstream_worker_id) {
    if (!entry) return;
    Cache *cache = entry->owner_cache;

    pthread_mutex_lock(&entry->mutex);
    entry->upstream_worker_id = upstream_worker_id;
    pthread_mutex_unlock(&entry->mutex);

    pthread_mutex_lock(&cache->mutex);
    entry->upstream_worker_id_meta = upstream_worker_id;
    pthread_mutex_unlock(&cache->mutex);
}

int cache_entry_configure_response(CacheEntry *entry,
                                   int allow_cache,
                                   int has_expected_total,
                                   size_t expected_total,
                                   const char *hdr_data,
                                   size_t hdr_len) {
    Cache *cache = entry->owner_cache;
    int final_cacheable = allow_cache;
    int no_pending = 0;

    if (final_cacheable) {
        if (hdr_len > cache->max_size) {
            final_cacheable = 0;
        } else if (has_expected_total && expected_total > cache->max_size) {
            final_cacheable = 0;
        }
    }

    pthread_mutex_lock(&cache->mutex);
    if (final_cacheable && entry->in_table) {
        size_t need = has_expected_total ? expected_total : hdr_len;
        if (cache->used_bytes + need > cache->max_size) {
            size_t evictable = 0;
            for (int b = 0; b < CACHE_BUCKETS; b++) {
                for (CacheEntry *e = cache->buckets[b]; e != NULL; e = e->hash_next) {
                    if (e != entry && e->readers == 0 && !e->loading) {
                        evictable += e->accounted_bytes;
                    }
                }
            }
            if (cache->used_bytes - evictable + need > cache->max_size) {
                final_cacheable = 0;
            }
        }
    }

    if (!final_cacheable) {
        unlink_entry_locked(cache, entry);
        entry->cacheable_meta = 0;
        no_pending = (entry->pending_cursors == 0);
    } else if (entry->in_table) {
        entry->accounted_bytes += hdr_len;
        cache->used_bytes += hdr_len;
        if (cache->used_bytes > cache->current_limit) {
            pthread_cond_signal(&cache->gc_cond);
        }
    }
    pthread_mutex_unlock(&cache->mutex);

    uint64_t wake_mask = 0;
    int append_rc = 0;

    pthread_mutex_lock(&entry->mutex);
    entry->cacheable = final_cacheable;
    if (!final_cacheable && no_pending) {
        entry->can_reclaim = 1;
    }
    append_rc = append_data_locked(entry, hdr_data, hdr_len);
    if (append_rc == 0) {
        entry->headers_ready = 1;
        wake_mask = entry->waiting_worker_mask;
        entry->waiting_worker_mask = 0;
    }
    pthread_mutex_unlock(&entry->mutex);

    if (append_rc != 0) {
        return -1;
    }

    wake_client_workers(cache, wake_mask);
    return final_cacheable ? 1 : 0;
}

int cache_entry_append(CacheEntry *entry, const char *data, size_t len,
                       int *out_should_pause) {
    if (out_should_pause) *out_should_pause = 0;
    if (len == 0) return 0;

    Cache *cache = entry->owner_cache;
    int dropped_from_cache = 0;
    int no_pending = 0;

    pthread_mutex_lock(&cache->mutex);
    if (entry->in_table) {
        if (entry->accounted_bytes + len > cache->max_size) {
            unlink_entry_locked(cache, entry);
            entry->cacheable_meta = 0;
            dropped_from_cache = 1;
            no_pending = (entry->pending_cursors == 0);
        } else {
            entry->accounted_bytes += len;
            cache->used_bytes += len;
            if (cache->used_bytes > cache->current_limit) {
                pthread_cond_signal(&cache->gc_cond);
            }
        }
    }
    pthread_mutex_unlock(&cache->mutex);

    uint64_t wake_mask = 0;
    pthread_mutex_lock(&entry->mutex);
    if (dropped_from_cache) {
        entry->cacheable = 0;
        if (no_pending) {
            entry->can_reclaim = 1;
        }
    }
    if (append_data_locked(entry, data, len) != 0) {
        pthread_mutex_unlock(&entry->mutex);
        return -1;
    }
    if (!entry->cacheable) {
        (void)reclaim_uncacheable_chunks_locked(entry);
    }
    if (!entry->cacheable && entry->buffered_bytes >= CACHE_UNCACHEABLE_HIGH_WATER) {
        entry->upstream_paused = 1;
        if (out_should_pause) *out_should_pause = 1;
    }
    wake_mask = entry->waiting_worker_mask;
    entry->waiting_worker_mask = 0;
    pthread_mutex_unlock(&entry->mutex);

    wake_client_workers(cache, wake_mask);
    return 0;
}

void cache_entry_finish(CacheEntry *entry) {
    if (!entry) return;
    Cache *cache = entry->owner_cache;
    uint64_t now = monotonic_ms();

    uint64_t wake_mask = 0;
    pthread_mutex_lock(&entry->mutex);
    entry->state = CACHE_STATE_READY;
    entry->upstream_paused = 0;
    wake_mask = entry->waiting_worker_mask;
    entry->waiting_worker_mask = 0;
    pthread_mutex_unlock(&entry->mutex);

    int should_free = 0;
    pthread_mutex_lock(&cache->mutex);
    entry->loading = 0;
    if (entry->in_table) {
        entry->ready = 1;
        entry->completed_at_ms = now;
        if (cache->used_bytes > cache->current_limit) {
            pthread_cond_signal(&cache->gc_cond);
        }
    }
    if (!entry->in_table && entry->readers == 0 && !entry->loading) {
        should_free = 1;
    }
    pthread_mutex_unlock(&cache->mutex);

    wake_client_workers(cache, wake_mask);

    if (should_free) {
        destroy_entry(entry);
    }
}

void cache_entry_fail(CacheEntry *entry, int status_code,
                      const char *reason, const char *body_text) {
    if (!entry) return;
    Cache *cache = entry->owner_cache;

    uint64_t wake_mask = 0;
    pthread_mutex_lock(&entry->mutex);
    entry->state = CACHE_STATE_FAILED;
    entry->upstream_paused = 0;
    entry->error_status = status_code;
    snprintf(entry->error_reason, sizeof(entry->error_reason), "%s",
             reason ? reason : "Bad Gateway");
    snprintf(entry->error_body, sizeof(entry->error_body), "%s",
             body_text ? body_text : "Upstream request failed\n");
    wake_mask = entry->waiting_worker_mask;
    entry->waiting_worker_mask = 0;
    pthread_mutex_unlock(&entry->mutex);

    int should_free = 0;
    pthread_mutex_lock(&cache->mutex);
    entry->loading = 0;
    if (entry->in_table) {
        unlink_entry_locked(cache, entry);
    }
    if (!entry->in_table && entry->readers == 0 && !entry->loading) {
        should_free = 1;
    }
    pthread_mutex_unlock(&cache->mutex);

    wake_client_workers(cache, wake_mask);

    if (should_free) {
        destroy_entry(entry);
    }
}

int cache_entry_should_abort_upstream(CacheEntry *entry) {
    if (!entry) return 1;
    Cache *cache = entry->owner_cache;
    int abort_flag = 0;
    pthread_mutex_lock(&cache->mutex);
    if (!entry->cacheable_meta && entry->readers == 0) {
        abort_flag = 1;
    }
    pthread_mutex_unlock(&cache->mutex);
    return abort_flag;
}

int cache_entry_is_paused(CacheEntry *entry) {
    if (!entry) return 0;
    int paused = 0;
    pthread_mutex_lock(&entry->mutex);
    paused = entry->upstream_paused;
    pthread_mutex_unlock(&entry->mutex);
    return paused;
}

const char *cache_entry_url(CacheEntry *entry) {
    return entry ? entry->url : "";
}

CacheReadStatus cache_entry_peek(CacheEntry *entry,
                                 CacheReaderCursor *cursor,
                                 int client_worker_id,
                                 char *out_buf, size_t out_cap,
                                 size_t *out_len,
                                 int *out_err_status,
                                 char *out_err_reason, size_t reason_cap,
                                 char *out_err_body, size_t body_cap) {
    *out_len = 0;
    pthread_mutex_lock(&entry->mutex);

    if (!entry->headers_ready) {
        if (entry->state == CACHE_STATE_FAILED) {
            if (out_err_status) *out_err_status = entry->error_status;
            if (out_err_reason && reason_cap > 0) {
                snprintf(out_err_reason, reason_cap, "%s", entry->error_reason);
            }
            if (out_err_body && body_cap > 0) {
                snprintf(out_err_body, body_cap, "%s", entry->error_body);
            }
            pthread_mutex_unlock(&entry->mutex);
            return CACHE_READ_ERROR;
        }
        if (client_worker_id >= 0 && client_worker_id < 64) {
            entry->waiting_worker_mask |= (1ULL << client_worker_id);
        }
        pthread_mutex_unlock(&entry->mutex);
        return CACHE_READ_WAIT;
    }

    if (cursor->offset < entry->total_bytes) {
        if (!cursor->cur_chunk || cursor->offset < cursor->cur_chunk_offset) {
            cursor->cur_chunk = entry->head;
            cursor->cur_chunk_offset = entry->base_offset;
        }
        CacheChunk *ch = cursor->cur_chunk;
        size_t ch_off = cursor->cur_chunk_offset;
        while (ch && ch_off + ch->len <= cursor->offset) {
            ch_off += ch->len;
            ch = ch->next;
        }
        cursor->cur_chunk = ch;
        cursor->cur_chunk_offset = ch_off;

        if (!ch || cursor->offset < ch_off) {
            if (out_err_status) *out_err_status = 502;
            if (out_err_reason && reason_cap > 0) {
                snprintf(out_err_reason, reason_cap, "Bad Gateway");
            }
            if (out_err_body && body_cap > 0) {
                snprintf(out_err_body, body_cap, "502 Bad Gateway: stream buffer underflow\n");
            }
            pthread_mutex_unlock(&entry->mutex);
            return CACHE_READ_ERROR;
        }

        size_t copied = 0;
        size_t cur_pos = cursor->offset;
        while (ch && copied < out_cap) {
            size_t in_ch = cur_pos - ch_off;
            size_t avail = ch->len - in_ch;
            size_t take = avail < (out_cap - copied) ? avail : (out_cap - copied);
            memcpy(out_buf + copied, ch->data + in_ch, take);
            copied += take;
            cur_pos += take;
            if (in_ch + take == ch->len) {
                ch_off += ch->len;
                ch = ch->next;
            }
        }
        *out_len = copied;
        pthread_mutex_unlock(&entry->mutex);
        return CACHE_READ_DATA;
    }

    if (entry->state == CACHE_STATE_LOADING) {
        if (client_worker_id >= 0 && client_worker_id < 64) {
            entry->waiting_worker_mask |= (1ULL << client_worker_id);
        }
        pthread_mutex_unlock(&entry->mutex);
        return CACHE_READ_WAIT;
    }

    pthread_mutex_unlock(&entry->mutex);
    return CACHE_READ_EOF;
}

void cache_entry_advance(CacheEntry *entry, CacheReaderCursor *cursor, size_t n) {
    if (!entry || !cursor || n == 0) return;
    Cache *cache = entry->owner_cache;

    pthread_mutex_lock(&entry->mutex);
    cursor->offset += n;
    while (cursor->cur_chunk &&
           cursor->cur_chunk_offset + cursor->cur_chunk->len <= cursor->offset) {
        cursor->cur_chunk_offset += cursor->cur_chunk->len;
        cursor->cur_chunk = cursor->cur_chunk->next;
    }
    int wake_up_id = reclaim_uncacheable_chunks_locked(entry);
    pthread_mutex_unlock(&entry->mutex);

    if (wake_up_id >= 0) {
        wake_upstream_worker(cache, wake_up_id);
    }
}

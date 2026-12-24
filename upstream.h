#ifndef UPSTREAM_H
#define UPSTREAM_H

#include "cache.h"

#include <stddef.h>

typedef struct UpstreamPool UpstreamPool;

UpstreamPool *upstream_pool_create(int num_workers);
int upstream_pool_start(UpstreamPool *pool);
int upstream_pool_submit(UpstreamPool *pool,
                         CacheEntry *entry,
                         const char *host,
                         const char *port,
                         int allow_cache,
                         char *req_data,
                         size_t req_len);
void upstream_pool_wake_worker(void *ctx, int worker_id);
void upstream_pool_stop_and_join(UpstreamPool *pool);
void upstream_pool_destroy(UpstreamPool *pool);

#endif

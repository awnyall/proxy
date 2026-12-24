#ifndef CLIENT_POOL_H
#define CLIENT_POOL_H

#include "cache.h"
#include "upstream.h"

typedef struct ClientPool ClientPool;

ClientPool *client_pool_create(int num_workers, int backlog,
                               Cache *cache, UpstreamPool *upstream);
int client_pool_start(ClientPool *pool);
int client_pool_submit(ClientPool *pool, int client_fd);
void client_pool_wake_worker(void *ctx, int worker_id);
void client_pool_stop_and_join(ClientPool *pool);
void client_pool_destroy(ClientPool *pool);

#endif

# Кэширующий многопоточный HTTP/1.0 прокси (C / POSIX)
## Сборка

```bash
make            # релизная сборка ./proxy (-O2)
make debug      # отладочная сборка для Valgrind (-g -O0)
make tsan       # сборка с ThreadSanitizer (-g -O1 -fsanitize=thread)
make clean      # очистка бинарника и объектных файлов
```
Пример запуска (все параметры: `./proxy --help`):

```bash
./proxy --port 8080 --max-client-threads 4 --cache-initial-size 1M --cache-max-size 10M --cache-ttl 5
```

| Флаг | По умолчанию | Описание |
|---|---|---|
| `-p`, `--port` | `8080` | Порт прослушивания (`1..65535`) |
| `-t`, `--max-client-threads` | `4` | Размер пулов клиентских и серверных воркеров (`1..64`) |
| `--cache-initial-size` | `1M` | Начальный лимит кэша (`B`/`K`/`M`/`G`) |
| `--cache-max-size` | `10M` | Максимальный лимит кэша (`B`/`K`/`M`/`G`) |
| `--cache-ttl` | `5` | TTL готовой записи в секундах (`0..86400`) |
| `--backlog` | `128` | Размер очереди ожидающих подключений (`1..4096`) |
| `--log-level` | `LOG` | `ERROR`, `WARN`, `NOTICE`, `LOG`, `DEBUG` |

---

## Архитектура и потоки

Все сетевые операции выполняются в неблокирующем режиме через `poll()`, поэтому прокси обслуживает значительно больше одновременных соединений, чем число потоков `-t`.

```mermaid
flowchart TB
    C["Клиенты (TCP)"] -->|"accept()"| M["main.c<br/>poll(listen_fd, shutdown_pipe)"]
    SIG["signal_watcher_thread<br/>sigwait(SIGINT, SIGTERM)"] -->|"1 байт"| M
    M -->|"кольцевая очередь (backlog)"| CP["ClientPool (-t потоков)<br/>poll(wake_pipe, client_fd...)"]
    M -.->|"переполнение"| E503["503 Service Unavailable"]

    CP -->|"GET без Range"| K["Cache (1024 бакета, FNV-1a)<br/>чанки 64 КБ + курсоры"]
    CP -->|"PUT/POST/DELETE или Range"| KP["Приватный поток<br/>(не кэшируется)"]
    K -->|"MISS"| UPQ{"IP-адрес?"}
    KP --> UPQ

    UPQ -->|"Нет (домен)"| DNS["DNS-пул (2..4 потока)<br/>очередь 512, getaddrinfo()"]
    UPQ -->|"Да (inet_pton)"| UP["UpstreamPool (-t потоков)<br/>poll(wake_pipe, upstream_fd...)"]
    DNS -->|"до 8 адресов"| UP

    UP -->|"HTTP/1.0, Connection: close"| S["Целевые серверы"]
    UP -->|"чанки + wake_client_cb"| K
    UP -.->|"backpressure / abort"| K
    GC["cache_gc_thread<br/>TTL, рост x2, LRU"] --- K
```

### Роли модулей

* **`main.c`** — инициализация подсистем, обработка сигналов через `signal_watcher_thread`, цикл `accept()`, graceful shutdown.
* **`config.c` / `config.h`** — разбор аргументов (`getopt_long`), проверка границ и суффиксов размеров.
* **`client_pool.c` / `client_pool.h`** — клиентский пул, очередь `fd`, конечный автомат `ClientSession` (`CS_READ_REQ_HDR` → `CS_READ_REQ_BODY` → `CS_STREAM_CACHE` / `CS_SEND_ERR`).
* **`upstream.c` / `upstream.h`** — серверный пул, DNS-воркеры, перебор адресов при `connect()`, таймаут активности `10` с, FSM `UpstreamConn`.
* **`cache.c` / `cache.h`** — потокобезопасный кэш в RAM, курсоры `CacheReaderCursor`, backpressure и фоновый GC.
* **`http.c` / `http.h`** — парсер HTTP/1.0–1.1, нормализация заголовков в HTTP/1.0, потоковый `ChunkedDecoder`.
* **`net.c` / `net.h`** — настройка сокетов (`SO_REUSEADDR`, `O_NONBLOCK`), `wake_pipe`, `CLOCK_MONOTONIC`, отправка ответов-ошибок.
* **`logger.c` / `logger.h`** — потокобезопасный логгер в `stdout` с `tid`, `fd` и `url`.

---

## Потоковая раздача и кэширование

Ключ кэша имеет вид `http://<host_lower>:<port><path?query>` (фрагмент `#...` отбрасывается, query string сохраняется). Кэшируются только ответы `200 OK` на `GET` без заголовка `Range`.

```mermaid
sequenceDiagram
    participant C1 as Клиент 1
    participant C2 as Клиент 2
    participant CP as ClientWorker
    participant K as CacheEntry
    participant UP as ServerWorker
    participant S as Сервер

    C1->>CP: GET URL
    CP->>K: cache_get_or_create() → MISS
    CP->>UP: upstream_pool_submit()
    C2->>CP: GET URL (параллельно)
    CP->>K: cache_get_or_create() → HIT (in-flight)

    UP->>S: GET (HTTP/1.0, Connection: close)
    S-->>UP: 200 OK + заголовки
    UP->>K: cache_entry_configure_response()
    K-->>CP: wake_client_cb
    CP-->>C1: заголовки
    CP-->>C2: заголовки

    loop тело (чанки по 64 КБ)
        S-->>UP: байты (вкл. chunked decode)
        UP->>K: cache_entry_append()
        K-->>CP: wake_client_cb
        CP-->>C1: send() + advance курсора
        CP-->>C2: send() + advance курсора
    end

    UP->>K: cache_entry_finish() (запуск TTL)
```

### Жизненный цикл записи `CacheEntry`

```mermaid
stateDiagram-v2
    [*] --> LOADING: cache_get_or_create / private
    LOADING --> LOADING: headers_ready=1, append() (cacheable=0 при нехватке места)
    LOADING --> READY: cache_entry_finish() (старт TTL)
    LOADING --> FAILED: cache_entry_fail() (снятие с таблицы)
    READY --> [*]: TTL истёк или LRU (readers==0)
    FAILED --> [*]: все читатели отключились (readers==0)
```

* **Устойчивость к обрыву:** отключение клиента от кэшируемого `GET` не останавливает докачку в кэш; для некэшируемой записи уход последнего читателя немедленно прерывает upstream.
* **Рост и вытеснение (GC):** лимит стартует с `--cache-initial-size`, удваивается до `--cache-max-size`, затем вытесняются старейшие завершённые записи без читателей (`readers == 0 && !loading`).
* **Крупные ресурсы:** при превышении `--cache-max-size` запись снимается с хэш-таблицы (`cacheable = 0`), прочитанные всеми чанки освобождаются, а буфер регулируется окном backpressure (`512 КБ` пауза / `256 КБ` продолжение).

---

## Синхронизация и остановка

В коде нет `sleep()` и циклов активного ожидания - только `poll()`, `pthread_cond_wait`/`timedwait` (`CLOCK_MONOTONIC`) и `sigwait()`.

| Примитив | Назначение |
|---|---|
| `Cache::mutex` | Хэш-таблица, учёт памяти, лимиты, метаданные записей (`readers`, `loading`, `ready`, `last_used`) |
| `Cache::gc_cond` | Пробуждение GC (таймаут 1 с, превышение лимита, остановка) |
| `CacheEntry::mutex` | Список чанков, курсоры, `waiting_worker_mask`, флаг `upstream_paused` |
| `ClientPool::queue_mutex` | Кольцевая очередь принятых `fd` |
| `ClientWorker::wake_mutex` / `ServerWorker::inbox_mutex` | Подавление повторных пробуждений через `wake_pipe[2]` и флаг `stop` |
| `UpstreamPool::dns_mutex` + `dns_cond` | Очередь DNS-задач (лимит `512`) |
| `g_log_mutex` | Листовой мьютекс записи в `stdout` |

`Cache::mutex` и `CacheEntry::mutex` **никогда не захватываются вложенно**, а пробуждение воркеров и освобождение памяти (`destroy_entry`) выполняются вне мьютексов.

### Порядок завершения (`SIGINT` / `SIGTERM`)

```mermaid
flowchart LR
    A["sigwait → shutdown_pipe"] --> B["close(listen_fd)"]
    B --> C["client_pool_stop_and_join()"]
    C --> D["upstream_pool_stop_and_join()"]
    D --> E["cache_destroy() + join GC"]
    E --> F["join signal_watcher_thread"]
```

Этапы в логе: `Received shutdown signal` → `All connections closed` → `All threads have finished` → `Proxy finished`.

---

## Ошибки и лимиты протокола

Поддерживаются `HTTP/1.0` и `HTTP/1.1` (`GET`, `PUT`, `POST`, `DELETE`). Ответы `Transfer-Encoding: chunked` декодируются на лету (`ChunkedDecoder`). Ограничения: URL ≤ `4 КБ`, заголовки запроса ≤ `16 КБ`, тело запроса ≤ `64 МБ`, заголовки ответа ≤ `64 КБ`, таймаут upstream `10` с.

| Код | Причина |
|---|---|
| `400` | Ошибка синтаксиса/версии HTTP, нет `Host`, невалидный `Content-Length`, заголовки > `16 КБ`, тело > `64 МБ` |
| `500` | Ошибка выделения памяти, настройки сокета или постановки задачи |
| `501` | Неподдерживаемый метод (напр. `HEAD`, `CONNECT`) или `Transfer-Encoding: chunked` в запросе |
| `502` | Ошибка DNS, отказ/обрыв upstream, невалидный ответ, заголовки > `64 КБ` или битый `chunked` |
| `503` | Переполнение очереди (`backlog` / `512` DNS) или остановка прокси |
| `504` | Таймаут `10` с при работе с целевым сервером |

---

## Тестирование

* **`os-proxy-tests`:** пройдены `1-sequential.sh`, `2-concurrent-batches.sh`, `3-cache-invalidation.sh`, `5-incremental-interrupt.sh` (побайтовая сверка `diff` — `PASSED`).
* **Valgrind Memcheck (`make debug`):** `in use at exit: 0 bytes in 0 blocks`, `ERROR SUMMARY: 0 errors from 0 contexts`.
* **ThreadSanitizer (`make tsan`):** `0` гонок данных (`data race`) и `0` дедлоков под параллельной нагрузкой, обрывами клиентов и `SIGINT`.

# Multithreaded Caching HTTP/1.0 Proxy Server

Событийно-ориентированный многопоточный кэширующий HTTP/1.0 прокси-сервер на языке C (POSIX, `pthreads`, `poll`) без сторонних библиотек. Прокси обслуживает произвольное число одновременных клиентов фиксированным пулом потоков, раздаёт данные по мере их загрузки с целевого сервера (singleflight), управляет памятью кэша в фоне (TTL, динамическое расширение лимита, LRU) и корректно завершается по сигналам `SIGINT`/`SIGTERM`.

## Содержание

- [Структура проекта](#структура-проекта)
- [Сборка и быстрый старт](#сборка-и-быстрый-старт)
- [Параметры командной строки](#параметры-командной-строки)
- [Архитектура и модель многопоточности](#архитектура-и-модель-многопоточности)
- [Обработка HTTP и ошибок](#обработка-http-и-ошибок)
- [Подсистема кэширования и потоковая раздача](#подсистема-кэширования-и-потоковая-раздача)
- [Синхронизация и защита от гонок данных](#синхронизация-и-защита-от-гонок-данных)
- [Корректное завершение работы](#корректное-завершение-работы)
- [Тестирование и верификация](#тестирование-и-верификация)

---

## Структура проекта

```text
.
├── Makefile
├── main.c                 # Точка входа, сигналы, accept()-цикл, graceful shutdown
├── config.h / config.c    # Разбор и валидация CLI-аргументов (getopt_long)
├── client_pool.h / .c     # Пул клиентских воркеров (poll + wake_pipe), FSM клиента
├── upstream.h / .c        # Пул серверных воркеров, DNS-пул, неблокирующий connect(), chunked
├── cache.h / cache.c      # Хэш-кэш в RAM, чанки 64 КБ, курсоры, backpressure, GC-поток
├── http.h / http.c        # Парсинг/нормализация HTTP/1.0–1.1, потоковый ChunkedDecoder
├── net.h / net.c          # Listening-сокет, O_NONBLOCK, wake_pipe, монотонные часы, ошибки
└── logger.h / logger.c    # Потокобезопасный логгер в stdout (g_log_mutex)
```

| Модуль | Ответственность |
|---|---|
| `main.c` | Настройка `SIGPIPE`/`SIGINT`/`SIGTERM`, запуск `signal_watcher_thread`, `poll`-цикл `accept()`, отказ `503` при переполнении очереди, пошаговый graceful shutdown |
| `config.h` / `config.c` | Структура `ProxyConfig`, парсинг флагов, валидация диапазонов и суффиксов размеров (`B`/`K`/`M`/`G`), вывод `--help` |
| `client_pool.h` / `client_pool.c` | Кольцевая очередь входящих `fd`, мультиплексирование клиентских сокетов через `poll()`, чтение заголовков и тела запроса, потоковая передача из кэша и отправка HTTP-ошибок |
| `upstream.h` / `upstream.c` | Пул DNS-воркеров (`getaddrinfo`), быстрый обход DNS для числовых IPv4/IPv6 (`inet_pton`), неблокирующий `connect()` с перебором до 8 адресов, таймаут активности 10 с, декодирование `chunked`, пауза по backpressure |
| `cache.h` / `cache.c` | Хэш-таблица (`1024` бакета, FNV-1a), чанки по 64 КБ, курсоры читателей (`CacheReaderCursor`), singleflight, приватные некэшируемые потоки, backpressure (`512 КБ` / `256 КБ`), фоновый `cache_gc_thread` (TTL, рост `×2`, LRU) |
| `http.h` / `http.c` | Валидация и парсинг HTTP/1.0–1.1 запросов и ответов, нормализация заголовков в HTTP/1.0 (`Connection: close`), конечный автомат `ChunkedDecoder` |
| `net.h` / `net.c` | Неблокирующий TCP-сокет (`SO_REUSEADDR`), `O_NONBLOCK`, `wake_pipe`, `CLOCK_MONOTONIC`, быстрая отправка ответов-ошибок (`send_quick_http_error`) |
| `logger.h` / `logger.c` | Потокобезопасная запись в `stdout` под `g_log_mutex` в формате `[timestamp] [LEVEL] [tid=...] [fd=...] [url=...] message` |

---

## Сборка и быстрый старт

### Требования

- Linux / POSIX-совместимая ОС
- `gcc` с поддержкой `pthreads` и `make`

### Цели `Makefile`

Компиляция выполняется `gcc` с флагами `-Wall -Wextra -Werror -pthread` (макрос `_POSIX_C_SOURCE 200809L`). Все цели сборки создают исполняемый файл `./proxy`.

| Команда | Артефакт | Основные флаги | Назначение |
|---|---|---|---|
| `make` / `make all` | `./proxy` | `-O2` | Рабочая оптимизированная сборка |
| `make debug` | `./proxy` | `-g -O0` | Отладочная сборка для Valgrind Memcheck |
| `make tsan` | `./proxy` | `-g -O1 -fsanitize=thread` | Сборка с ThreadSanitizer для поиска гонок данных и дедлоков |
| `make clean` | — | — | Удаление объектных файлов и `./proxy` |

### Запуск и быстрая проверка

```bash
make
./proxy --port 8080 --max-client-threads 4 --cache-initial-size 1M --cache-max-size 10M --cache-ttl 5
```

Проверка запроса через прокси в другом терминале:

```bash
curl -x [http://127.0.0.1:8080](http://127.0.0.1:8080) -o /dev/null -s -w "%{http_code} %{time_total}s\n" [http://132.243.22.106/5MB.zip](http://132.243.22.106/5MB.zip)
```

Остановка выполняется сигналом `SIGINT` (`Ctrl+C`) или `SIGTERM`.

---

## Параметры командной строки

| Параметр | Диапазон / формат | По умолчанию | Описание |
|---|---|---|---|
| `-p`, `--port PORT` | `1..65535` | `8080` | TCP-порт прослушивания |
| `-t`, `--max-client-threads NUM` | `1..64` | `4` | Размер пулов клиентских и серверных воркеров |
| `--cache-initial-size SIZE` | байты, суффиксы `B`/`K`/`M`/`G` | `1M` | Начальный активный предел кэша |
| `--cache-max-size SIZE` | байты, суффиксы `B`/`K`/`M`/`G` | `10M` | Верхний предел объёма кэша |
| `--cache-ttl SECONDS` | `0..86400` | `5` | Время жизни завершённой записи кэша (секунды) |
| `--backlog NUM` | `1..4096` | `128` | Максимальный размер очереди ожидающих подключений |
| `--log-level LEVEL` | `ERROR`, `WARN`, `NOTICE`, `LOG`, `DEBUG` | `LOG` | Уровень детализации логов в `stdout` |
| `-h`, `--help` | — | — | Вывод справки и завершение |

Если `--cache-initial-size` не указан явно, а `--cache-max-size` задан меньше `1M`, начальный предел автоматически приравнивается к максимальному. Если же `--cache-initial-size` задан явно и превышает `--cache-max-size`, запуск завершится с ошибкой валидации.

---

## Архитектура и модель многопоточности

Прокси построен на раздельных событийных пулах: каждый рабочий поток мультиплексирует произвольное число неблокирующих сокетов через `poll()` и пробуждается по индивидуальному `wake_pipe` при поступлении новых соединений, готовых данных или команды остановки. За счёт этого число одновременно активных соединений не ограничено значением `--max-client-threads`.

```mermaid
flowchart TB
    Clients["Клиенты (TCP)"] -->|"accept() (non-blocking)"| Main["Главный поток (main.c)<br/>poll: listen_fd + shutdown_pipe"]
    Sig["signal_watcher_thread<br/>sigwait(SIGINT, SIGTERM)"] -->|"shutdown_pipe"| Main

    Main -->|"client_pool_submit()<br/>кольцевая очередь (backlog)"| CP["ClientPool (N потоков)<br/>poll: wake_pipe + клиентские fd"]
    Main -.->|"очередь заполнена"| Err503["503 Service Unavailable"]

    CP -->|"GET без Range:<br/>cache_get_or_create()"| Cache["Cache (хэш-таблица + чанки 64 КБ)"]
    CP -->|"PUT/POST/DELETE или Range:<br/>cache_create_private()"| Cache

    CP -->|"Cache MISS / приватный запрос"| UPQ{"IP-адрес?"}
    UPQ -->|"Нет (домен)"| DNS["DNS-воркеры (2..4 потока)<br/>очередь до 512, getaddrinfo()"]
    UPQ -->|"Да (inet_pton)"| UP["UpstreamPool (N потоков)<br/>poll: wake_pipe + серверные fd"]
    DNS -->|"до 8 адресов"| UP

    UP -->|"HTTP/1.0, Connection: close"| Origin["Целевые HTTP-серверы"]
    Origin -->|"ответ (вкл. chunked decode)"| UP
    UP -->|"cache_entry_configure_response / append / finish"| Cache
    Cache -->|"wake_client_cb (wake_pipe)"| CP
    Cache -.->|"wake_upstream_cb (backpressure / abort)"| UP

    GC["cache_gc_thread<br/>TTL + рост x2 + LRU"] --- Cache
```

### Потоки процесса

- **Главный поток (`main.c`):** принимает входящие TCP-соединения в неблокирующем режиме и передаёт дескрипторы в кольцевую очередь `ClientPool` (распределение по воркерам по round-robin).
- **`signal_watcher_thread` (1 поток):** ожидает заблокированные во всех потоках `SIGINT` и `SIGTERM` через `sigwait()` и уведомляет главный поток через `shutdown_pipe`.
- **`ClientPool` (`--max-client-threads` потоков):** обслуживают полный жизненный цикл клиентских сессий без блокирующих вызовов.
- **DNS-пул (`2..4` потока, `clamp(num_workers, 2, 4)`):** выносит блокирующий `getaddrinfo()` за пределы `poll()`-циклов (очередь до `512` задач); числовые IPv4/IPv6-адреса разбираются мгновенно через `inet_pton()` в обход DNS-очереди.
- **`UpstreamPool` (`--max-client-threads` потоков):** выполняют неблокирующий обмен с целевыми серверами (до `8` адресов с автоматическим перебором при ошибке `connect()`).
- **`cache_gc_thread` (1 поток):** фоновый менеджер кэша — удаляет истёкшие по TTL записи, масштабирует лимит памяти и вытесняет неиспользуемые записи по LRU.

---

## Обработка HTTP и ошибок

### Поддерживаемые возможности протокола (`http.c`)

- **Версии HTTP:** `HTTP/1.0` и `HTTP/1.1` (absolute-form `http://host/path` и origin-form `/path` с обязательным заголовком `Host`).
- **Методы:** `GET`, `PUT`, `POST`, `DELETE`. Прочие методы отклоняются с `501 Not Implemented`.
- **Нормализация запросов к серверу:** строка запроса переписывается в `HTTP/1.0`, фрагмент `#...` отбрасывается, удаляются hop-by-hop заголовки (`Connection`, `Proxy-Connection`, `Keep-Alive`, `Upgrade`, `TE`, `Trailers`) и `Accept-Encoding`, при отсутствии добавляется `Host`, в конец дописывается `Connection: close`.
- **Нормализация ответов клиенту:** статус-строка переписывается в `HTTP/1.0`, добавляется `Connection: close`. Ответы с `Transfer-Encoding: chunked` декодируются на лету конечным автоматом `ChunkedDecoder` (заголовки `Transfer-Encoding` и `Content-Length` при этом удаляются из ответа). Ответы `1xx`, `204` и `304` корректно обрабатываются без тела.
- **Ограничения размеров и таймауты:**
  - длина URL: до `4096` байт (`MAX_URL_LEN`);
  - заголовки запроса: до `16 КБ` (`MAX_REQ_HDR_SIZE`);
  - тело запроса (`POST`/`PUT`): до `64 МБ` (`MAX_REQ_BODY_SIZE`);
  - заголовки ответа сервера: до `64 КБ` (`MAX_RESP_HDR_SIZE`);
  - таймаут активности upstream: `10` с (`UPSTREAM_TIMEOUT_MS = 10000`).

### Конечные автоматы соединений

- **`ClientSession`:** `CS_READ_REQ_HDR` → *(при `Content-Length > 0`)* `CS_READ_REQ_BODY` → `CS_STREAM_CACHE` (или `CS_SEND_ERR` при ошибке). В состоянии `CS_STREAM_CACHE` проверяется `POLLIN` с `MSG_PEEK` для раннего обнаружения закрытия соединения клиентом. После отправки ответа с ошибкой выполняется `shutdown(fd, SHUT_WR)` и вычитывается остаток входного буфера.
- **`UpstreamConn`:** `UP_STATE_CONNECTING` → `UP_STATE_SENDING` → `UP_STATE_READING_HDR` → `UP_STATE_READING_BODY`. Таймаут `10` с контролируется на каждом активном (не приостановленном backpressure) этапе.

### Коды HTTP-ошибок

Все ошибки отправляются в формате `HTTP/1.0` с `Content-Type: text/plain; charset=utf-8`, `Content-Length` и `Connection: close`, и логируются (`WARN`/`ERROR`) с `fd` и URL.

| Код | Условия генерации |
|---|---|
| `400 Bad Request` | Некорректный синтаксис запроса или версия HTTP, отсутствие `Host` для origin-form, невалидный `Content-Length`, неподдерживаемый не-chunked `Transfer-Encoding`, заголовки > `16 КБ`, тело > `64 МБ` |
| `500 Internal Server Error` | Ошибки выделения памяти, ошибки настройки сокета (`O_NONBLOCK`), внутренний сбой сборки запроса или постановки задачи |
| `501 Not Implemented` | Неподдерживаемый HTTP-метод или входящий запрос с `Transfer-Encoding: chunked` |
| `502 Bad Gateway` | Ошибка DNS (`getaddrinfo`), неуспешный `connect()` по всем адресам, ошибка ввода-вывода на upstream, невалидные заголовки ответа (> `64 КБ`), битый `chunked`-поток, преждевременный разрыв соединения сервером |
| `503 Service Unavailable` | Переполнение очереди клиентских соединений (`backlog`), переполнение DNS-очереди (`512` задач) или активная остановка прокси |
| `504 Gateway Timeout` | Отсутствие активности от целевого сервера более `10` с |

---

## Подсистема кэширования и потоковая раздача

### Singleflight и потоковая передача

```mermaid
sequenceDiagram
    participant C1 as Клиент 1
    participant C2 as Клиент 2
    participant CP as ClientWorker
    participant K as Cache / CacheEntry
    participant UP as ServerWorker
    participant S as Сервер

    C1->>CP: GET http://host/file
    CP->>K: cache_get_or_create(url)
    K-->>CP: is_owner=1 (Cache MISS, новая запись)
    CP->>UP: upstream_pool_submit()

    C2->>CP: GET http://host/file (параллельно)
    CP->>K: cache_get_or_create(url)
    K-->>CP: is_owner=0, complete=0 (Cache HIT in-flight)

    UP->>S: GET /file HTTP/1.0
    S-->>UP: 200 OK + заголовки
    UP->>K: cache_entry_configure_response()
    K-->>CP: wake_client_cb (заголовки готовы)
    CP-->>C1: HTTP/1.0 200 OK + заголовки
    CP-->>C2: HTTP/1.0 200 OK + заголовки

    loop По мере поступления данных
        S-->>UP: порция байт (до 64 КБ)
        UP->>K: cache_entry_append()
        K-->>CP: wake_client_cb (waiting_worker_mask)
        CP-->>C1: send() + cache_entry_advance()
        CP-->>C2: send() + cache_entry_advance()
    end

    UP->>K: cache_entry_finish() (старт TTL)
```

### Основные правила и устройство (`cache.c`)

- **Ключ кэша:** `http://<host_lower>:<port><path_and_query>` (порт всегда явный, например `http://132.243.22.106:80/5MB.zip`; `#fragment` отбрасывается; query string входит в ключ).
- **Критерии кэширования:** кэшируются только ответы `200 OK` на `GET` без заголовка `Range`. Запросы `PUT`, `POST`, `DELETE`, `GET` с `Range`, а также ответы со статусом != `200` обслуживаются как приватные/некэшируемые потоки без сохранения в хэш-таблице.
- **Хранение данных:** хэш-таблица из `1024` бакетов (FNV-1a: offset `2166136261`, prime `16777619`). Тело записи хранится в связном списке чанков по `64 КБ` (`CACHE_CHUNK_SIZE`). Каждый читатель использует курсор `CacheReaderCursor` (`offset`, указатель на текущий чанк `cur_chunk`, смещение внутри него) для чтения за $O(1)$.
- **Обрыв клиента:** при отключении клиента от кэшируемой `GET`-записи `cache_release_reader()` уменьшает `readers`, а `ServerWorker` продолжает докачивать объект в кэш для последующих клиентов. Для некэшируемой записи при `readers == 0` загрузка с upstream немедленно прерывается.
- **TTL, динамическое расширение и LRU (`cache_gc_thread`):**
  - TTL (`--cache-ttl`) отсчитывается по `CLOCK_MONOTONIC` с момента `cache_entry_finish()`; просроченные записи отсеиваются как при обращении в `cache_get_or_create()`, так и в фоновом GC.
  - Активный лимит `current_limit` стартует с `--cache-initial-size` и при росте `used_bytes` удваивается в GC (`current_limit * 2`) вплоть до `--cache-max-size`.
  - При превышении `current_limit` GC вытесняет записи с минимальным `last_used` (счётчик `global_tick`), выбирая только завершённые нечитаемые записи (`readers == 0 && !loading`). Освобождение памяти (`destroy_entry`) выполняется после снятия `cache->mutex`.
- **Backpressure для крупных и некэшируемых ресурсов:**
  - Если `expected_total` (по `Content-Length`) или накопленный размер превышает `--cache-max-size`, либо в кэше недостаточно вытесняемого места, запись снимается с хэш-таблицы и переводится в `cacheable = 0`.
  - Прочитанные всеми активными курсорами чанки освобождаются в `reclaim_uncacheable_chunks_locked()`.
  - При росте буфера до `512 КБ` (`CACHE_UNCACHEABLE_HIGH_WATER`) чтение из upstream приостанавливается (без срабатывания таймаута); после сдвига курсоров и снижения буфера до `256 КБ` (`CACHE_UNCACHEABLE_LOW_WATER`) `wake_upstream_cb` возобновляет чтение.

### Состояния записи `CacheEntry`

```mermaid
stateDiagram-v2
    [*] --> LOADING: cache_get_or_create / cache_create_private
    LOADING --> LOADING: headers_ready=1, append() (перевод в cacheable=0 при нехватке лимита)
    LOADING --> READY: cache_entry_finish() (запуск TTL, если in_table)
    LOADING --> FAILED: cache_entry_fail() (снятие с хэш-таблицы)
    READY --> [*]: истёк TTL или вытеснена LRU при readers==0
    FAILED --> [*]: все читатели отключились (readers==0)
```

---

## Синхронизация и защита от гонок данных

В коде нет циклов активного ожидания (`busy-wait`) и `sleep()`. Все ожидания построены на `poll()`, `pthread_cond_wait()` / `pthread_cond_timedwait()` (`CLOCK_MONOTONIC`) и `sigwait()`.

| Примитив | Защищаемые данные | Механизм пробуждения |
|---|---|---|
| `Cache::mutex` | `buckets`, `used_bytes`, `current_limit`, `global_tick`, метаданные записей (`in_table`, `loading`, `ready`, `readers`, `last_used`, `completed_at_ms`) | — |
| `Cache::gc_cond` | Ожидание `cache_gc_thread` | `pthread_cond_timedwait` (1 с, `CLOCK_MONOTONIC`) + `pthread_cond_signal` |
| `CacheEntry::mutex` | Состояние записи, список чанков, курсоры `cursor_head`, маска `waiting_worker_mask`, флаг `upstream_paused` | Вне мьютекса: вызов `wake_client_cb` / `wake_upstream_cb` |
| `ClientPool::queue_mutex` | Кольцевая очередь принятых `fd`, `next_worker`, флаг `stopping` | `worker_wake()` через `ClientWorker::wake_pipe` |
| `ClientWorker::wake_mutex` | `wake_pending` (коалесцирование записей в pipe), `stop` | Запись 1 байта в `wake_pipe[1]` при переходе `wake_pending: 0 -> 1` |
| `UpstreamPool::dns_mutex` + `dns_cond` | Очередь DNS-задач (лимит `512`), флаг `dns_stop` | `pthread_cond_signal` / `pthread_cond_broadcast` |
| `UpstreamPool::rr_mutex` | Счётчик round-robin `next_worker` для `ServerWorker` | — |
| `ServerWorker::inbox_mutex` | Очередь `UpstreamTask`, `wake_pending`, `stop` | Запись 1 байта в `ServerWorker::wake_pipe[1]` |
| `g_log_mutex` | Форматирование и атомарный вывод строк в `stdout` | Листовой мьютекс (другие блокировки внутри не захватываются) |

**Отсутствие взаимоблокировок (deadlock-free):** `Cache::mutex` и `CacheEntry::mutex` никогда не захватываются вложенно — операции над кэшем берут их строго последовательно (захват → обновление полей → освобождение → захват следующего мьютекса). Вызовы пробуждения и освобождение памяти (`destroy_entry`) всегда выполняются после снятия всех мьютексов.

---

## Корректное завершение работы

1. При старте `main()` игнорирует `SIGPIPE` (`SIG_IGN`), блокирует `SIGINT` и `SIGTERM` для всех потоков (`pthread_sigmask`) и запускает `signal_watcher_thread`.
2. При получении `SIGINT`/`SIGTERM` поток `signal_watcher_thread` выходит из `sigwait()` и записывает 1 байт в `shutdown_pipe[1]`.
3. Главный поток выходит из `poll()`, пишет `Received shutdown signal` и закрывает `listen_fd`.
4. `client_pool_stop_and_join()` закрывает неразобранные `fd` из очереди, выставляет `stop = 1`, будит всех `ClientWorker`, закрывает активные клиентские сессии (освобождая курсоры) и выполняет `pthread_join()`.
5. `upstream_pool_stop_and_join()` останавливает и джойнит DNS-воркеров и всех `ServerWorker` (лог: `All connections closed`).
6. `cache_destroy()` пробуждает `cache_gc_thread`, выполняет `pthread_join()` и освобождает все записи кэша.
7. Выполняется `pthread_join()` для `signal_watcher_thread` (лог: `All threads have finished`).
8. Уничтожаются пулы, закрывается `shutdown_pipe`, выводится `Proxy finished`, закрывается логгер.

---

## Тестирование и верификация

### Функциональные и нагрузочные тесты (`borodun/os-proxy-tests`)

Запуск на `http://132.243.22.106/5MB.zip` с параметрами `--port 8080 --max-client-threads 4 --cache-initial-size 1M --cache-max-size 10M --cache-ttl 5`:

| Тест | Параметры | Результат | Ключевые наблюдения |
|---|---|---|---|
| `1-sequential.sh` | `--requests 10 --timeout 60` | **PASSED** | 1-й запрос: `Cache MISS` (`2.87s`), GC расширил лимит `1M -> 2M -> 4M -> 8M`; запросы 2–10: `Cache HIT (complete)` за `0.01–0.02s`; сверка `diff` пройдена |
| `2-concurrent-batches.sh` | `--requests 50 --concurrency 20 --timeout 10` | **PASSED** | Первая пачка из 20 клиентов разделила один upstream-запрос (`1 MISS + 19 HIT in-flight`), остальные 30 отданы из кэша; все 50 файлов совпали |
| `3-cache-invalidation.sh` | `--requests 10 --timeout 10` | **PASSED** | Подтверждены ускорение кэша (`Cache is working`) и повторная загрузка после паузы `5s` (`Cache invalidation is working`); все 20 файлов совпали |
| `5-incremental-interrupt.sh` | `--requests 30 --timeout 60` *(без `set -e` из-за кода `124` у `timeout`)* | **PASSED** | 1-й запрос прерван через `1s` на `1.3%` (`Client closed connection early`), загрузка продолжилась в фоне; 2-й клиент подключился к `Cache HIT (in-flight)` (`1.47s`), запросы 3–30 отданы за `0.01–0.02s`; файлы 2–30 совпали |

### Проверка памяти (Valgrind Memcheck)

```bash
make clean && make debug
valgrind --leak-check=full --show-leak-kinds=all --track-origins=yes ./proxy --port 8080
```

Прогон под последовательной, конкурентной нагрузкой, сбросом по TTL, обрывом клиента и остановкой по `SIGINT`:

```text
HEAP SUMMARY:
    in use at exit: 0 bytes in 0 blocks
  total heap usage: 641 allocs, 641 frees, 17,849,158 bytes allocated

All heap blocks were freed -- no leaks are possible
ERROR SUMMARY: 0 errors from 0 contexts (suppressed: 0 from 0)
```

### Проверка потокобезопасности (ThreadSanitizer)

```bash
make clean && make tsan
./proxy --port 8080 --max-client-threads 4 --cache-initial-size 1M --cache-max-size 10M --cache-ttl 5
```

Прогнаны многопоточные сценарии (`2-concurrent-batches.sh`, `3-cache-invalidation.sh`, `5-incremental-interrupt.sh` с тремя последовательными обрывами клиентов на `in-flight` загрузке и остановкой по `SIGINT`):

- `ThreadSanitizer: data race`: **0**.
- `ThreadSanitizer: lock-order-inversion (potential deadlock)`: **0**.
- В тесте 5 под TSan возможно срабатывание порога сравнения скорости с нативным `curl` из-за накладных расходов санитайзера, но логи подтверждают корректное частичное кэширование и единый upstream-запрос для серии прерванных клиентов.

> **Troubleshooting (Linux 6.6+ и старые версии `libtsan`):** если при запуске `./proxy` появляется `FATAL: ThreadSanitizer: unexpected memory mapping`, причина в значении энтропии ASLR `vm.mmap_rnd_bits = 32`. Исправляется одним из способов:
> - снизить энтропию ASLR: `sudo sysctl -w vm.mmap_rnd_bits=28` (навсегда — через `/etc/sysctl.d/99-tsan.conf`);
> - запустить конкретный процесс без ASLR: `setarch "$(uname -m)" -R ./proxy ...`;
> - пересобрать более свежим компилятором (например, `make tsan CC=gcc-14` или `CC=clang`).

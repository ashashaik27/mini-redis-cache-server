# Mini Redis-Style In-Memory Cache Server

A lightweight, Redis-inspired in-memory key-value cache server built in pure Python using only the standard library. It features a from-scratch **LRU cache** (hash map + doubly linked list), optional **per-key TTL expiration**, a **multi-threaded TCP server**, **thread safety with locks**, **atomic JSON persistence**, a **CLI client**, and a **load testing script**.

> This project is designed to be simple, readable, and easy to study. It does **not** use `collections.OrderedDict` or `functools.lru_cache`.

---

## Problem Statement & Objectives

Fetching data repeatedly from disk or a database is slow. An in-memory cache keeps frequently accessed data in RAM so reads and writes finish quickly.

**Objectives:**
- Implement `O(1)` average-time `get`, `put`, and `delete` with configurable capacity and Least Recently Used (LRU) eviction.
- Support optional Time To Live (TTL) expiration per key.
- Serve multiple clients concurrently over TCP with a simple newline-terminated text protocol.
- Keep shared cache state consistent across concurrent threads.
- Persist cache data, LRU order, capacity, and expiry times across server restarts using safe atomic file writes.
- Verify correctness with `unittest` and measure throughput with a reproducible load test.

---

## Features

- **From-scratch LRU Cache (`cache.py`)**: `dict` hash map paired with a doubly linked list and sentinel `head`/`tail` nodes (`DEFAULT_CAPACITY = 100`).
- **TTL-based Expiration (`cache.py`)**: Optional positive numeric TTL in seconds stored as an absolute Unix timestamp (`time.time() + ttl`). Expired keys are removed lazily when accessed via `GET` or `DELETE`.
- **Multi-threaded TCP Server (`server.py`)**: Listens on `127.0.0.1:6380` by default, spawning one daemon thread per connected client.
- **Thread Safety (`cache.py`, `server.py`)**: Protects all cache mutations, reads, and stats with `threading.Lock()`, and serializes disk saves with a separate `_save_lock`.
- **Atomic JSON Persistence (`persistence.py`)**: Saves periodically in a background thread and on graceful shutdown using a same-directory temp file, `flush()`, `os.fsync()`, and `os.replace()`. Reloads on startup while validating schema, capacity, duplicate keys, and expiry timestamps.
- **Interactive CLI Client (`client.py`)**: Connects over TCP with a `mini-redis> ` prompt.
- **Load Testing (`load_test.py`)**: Simulates concurrent clients sending `SET`, `GET`, and `DELETE` commands and reports elapsed time, failures, and requests per second (RPS).

---

## Request Flow

```text
+-------------+       "SET a 1 10\n"       +------------------+
|  client.py  | -------------------------> |    server.py     |
| (or TCP app)| <------------------------- | 1 thread/client  |
+-------------+           "OK\n"           +--------+---------+
                                                    |
                                           with self._lock:
                                                    v
+------------------+   snapshot() / restore()  +----+-------------+
|  persistence.py  | <-----------------------> |    cache.py      |
| temp -> fsync -> |                           | dict + doubly    |
| os.replace()     |                           | linked list      |
+--------+---------+                           +------------------+
         |
         v
   cache_data.json
```

---

## Technology Stack & Prerequisites

- **Language:** Python 3 (tested on **Python 3.12.3**)
- **Libraries:** Python Standard Library only (`socket`, `threading`, `json`, `os`, `tempfile`, `time`, `math`, `signal`, `argparse`, `unittest`)
- **External dependencies:** None

---

## Project Folder Structure

```text
Mini-Redis-cache-server/
├── cache.py                  # Node and thread-safe LRUCache (hash map + doubly linked list + TTL)
├── persistence.py            # Validation, atomic JSON save_cache(), and safe load_cache()
├── server.py                 # Multi-threaded TCP server, command parser, periodic & shutdown saves
├── client.py                 # Interactive command-line TCP client
├── load_test.py              # Multi-threaded load generator reporting RPS and failures
├── tests/
│   ├── __init__.py           # Marks tests/ as a Python package for unittest discovery
│   ├── test_cache.py         # Unit tests for LRU eviction, updates, deletion, stats, and TTL
│   ├── test_server.py        # Integration tests for TCP commands, framing, and invalid inputs
│   ├── test_concurrency.py   # Multi-threaded cache and concurrent TCP client invariant tests
│   └── test_persistence.py   # Persistence, validation, atomic replace, and restart recovery tests
├── .gitignore                # Excludes Python cache files, venvs, .env, temp files, and cache_data.json
├── README.md                 # Project overview, usage, commands, tests, and benchmark report
└── EXPLANATION.md            # Deep walkthrough, complexity, race conditions, and interview Q&A
```

---

## Setup & Installation

No package installation is required. Clone or navigate to the project directory and confirm Python 3 is available:

```powershell
cd d:\Mini-Redis-cache-server
python --version
```

---

## Running the Server

Start the server with default settings (`127.0.0.1:6380`, capacity `100`, saving to `cache_data.json` every `30.0` seconds):

```powershell
python server.py
```

### Server CLI Options

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--host` | `127.0.0.1` | Bind IP address |
| `--port` | `6380` | TCP listening port |
| `--capacity` | `100` | Maximum number of cached keys |
| `--persistence-file` | `cache_data.json` | Path to the JSON persistence file |
| `--save-interval` | `30.0` | Seconds between periodic background saves |

Example with custom settings:

```powershell
python server.py --host 127.0.0.1 --port 6380 --capacity 250 --persistence-file my_cache.json --save-interval 15
```

Stop the server cleanly with `Ctrl+C` (`SIGINT` / `SIGTERM`) so it performs a final save to disk.

---

## Using the CLI Client

In a second terminal, run:

```powershell
python client.py
```

To connect to a custom host or port:

```powershell
python client.py --host 127.0.0.1 --port 6380
```

---

## Supported Commands

All commands are **newline-terminated** UTF-8 strings. Command names are case-insensitive (`set` and `SET` both work). Keys and values must not contain spaces.

| Command | Syntax | Success Response | Missing / Expired |
| :--- | :--- | :--- | :--- |
| `SET` | `SET key value [ttl]` | `OK` | — |
| `GET` | `GET key` | `<value>` | `(nil)` |
| `DELETE` | `DELETE key` | `OK` | `(nil)` |
| `STATS` | `STATS` | `keys=... capacity=... hits=... misses=... evictions=... expired=...` | — |
| `EXIT` | `EXIT` | `BYE` (closes connection) | — |

Invalid commands, wrong argument counts, non-numeric or non-positive TTLs, and invalid UTF-8 bytes return:

```text
ERROR: <clear reason>
```

### Example Session

```text
mini-redis> SET user alice
OK
mini-redis> GET user
alice
mini-redis> SET session token123 5
OK
mini-redis> GET session
token123
mini-redis> STATS
keys=2 capacity=100 hits=2 misses=0 evictions=0 expired=0
mini-redis> DELETE user
OK
mini-redis> GET user
(nil)
mini-redis> SET a b -1
ERROR: ttl must be a positive finite number of seconds
mini-redis> EXIT
BYE
```

---

## Configuring Persistence

- When launched via `python server.py`, persistence is enabled automatically using `--persistence-file` (default `cache_data.json`) and `--save-interval` (default `30.0` seconds).
- On startup, `server.py` calls `load_cache()` to restore saved capacity, keys, values, absolute `expires_at` timestamps, and exact LRU order (skipping already-expired keys).
- If the file is missing, contains corrupted JSON, or fails schema validation (duplicate keys, entry count exceeding saved capacity, invalid or overflowing timestamps), the server prints a clear message and starts safely without crashing or modifying existing cache state.
- When `CacheServer` is instantiated directly in Python (such as in tests), `persistence_path` defaults to `None` so callers opt in explicitly.

---

## Running Tests

Run the full `unittest` suite (unit, integration, concurrency, and persistence tests):

```powershell
python -m unittest discover -s tests -v
```

*(Latest verified run: **40 passed**, **0 failed**, **0 errors** in `0.692s`.)*

---

## Running the Load Test

With `server.py` running in another terminal:

```powershell
python load_test.py
```

### Load Test CLI Options

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--host` | `127.0.0.1` | Target server host |
| `--port` | `6380` | Target server port (`1–65535`) |
| `--clients` | `10` | Number of concurrent client threads |
| `--requests` | `200` | Requests sent by each client (grouped as `SET`, `GET`, `DELETE` on the same key) |
| `--timeout` | `5.0` | Socket connect/read timeout in seconds (positive finite number) |
| `--key-space` | `100` | Number of distinct keys cycled by clients |

Example:

```powershell
python load_test.py --host 127.0.0.1 --port 6380 --clients 10 --requests 200
```

### Actual Load Test Result (Single Benchmark Run)

> **Note:** These numbers are from **one benchmark run on my local Windows machine using Python 3.12.3 and localhost**. They are **not** guaranteed or universal performance and will vary across hardware, operating systems, network conditions, and workloads.

| Metric | Measured Value |
| :--- | :--- |
| Concurrent clients | `10` |
| Requests per client | `10,000` |
| Total completed requests | `100,000` |
| Failed requests | `0` |
| Total elapsed time | `2.0169 s` |
| Throughput | `49,582.10 RPS` |

---

## Key Design Decisions & Limitations

- **Why hash map + doubly linked list?** Gives `O(1)` average lookup, update, delete, and LRU eviction without relying on `OrderedDict` or `lru_cache`.
- **Why sentinel nodes (`_head`, `_tail`)?** Eliminates `None` edge cases during node insertion and removal.
- **Why lazy TTL expiry?** Keeps every cache operation `O(1)` without a background reaper scanning keys. *Limitation:* unaccessed expired keys continue to occupy capacity until accessed or evicted, and may count toward `keys` in `STATS` until read/deleted or skipped during save/load.
- **Why absolute Unix timestamps?** Preserves exact expiry deadlines across restarts (`time.time() + ttl`). *Limitation:* sensitive to system wall-clock jumps (e.g., NTP adjustments).
- **Why one lock + thread-per-client?** Simple, readable, and completely safe against data races. *Limitation:* one OS thread per connection and a single global lock do not scale to tens of thousands of simultaneous clients the way an `asyncio`/epoll event loop (like real Redis) does.
- **Why JSON snapshots instead of AOF?** Easy to inspect and debug. *Limitation:* writes the whole snapshot on each save and loses writes between the last save and an unexpected crash (`SIGKILL`).
- **Simple text protocol:** Keys and values cannot contain spaces, and there is no authentication or TLS.

For a full beginner-friendly walkthrough, complexity analysis, race condition study, and 15 interview questions with answers, read [EXPLANATION.md](EXPLANATION.md).

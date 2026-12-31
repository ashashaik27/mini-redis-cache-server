# Technical Explanation & Interview Guide

This document explains how the **Mini Redis-Style In-Memory Cache Server** works from top to bottom in simple, accurate English. It is written so a student can understand every design choice and confidently walk through the entire project in a technical interview.

---

## 1. Overall Architecture

```mermaid
flowchart TD
    C1["CLI Client (client.py)"] -->|"TCP newline-terminated text"| S["CacheServer (server.py)"]
    C2["Load Tester (load_test.py)"] -->|"Concurrent TCP sockets"| S
    S -->|"Spawns 1 daemon thread per client"| H["Client Handler (_handle_client)"]
    H -->|"Parses command"| P["Command Router (process_command)"]
    P -->|"get / put / delete / stats"| L["LRUCache (cache.py)"]
    L -->|"Protected by threading.Lock"| M["Hash Map (dict) + Doubly Linked List"]
    BG["Periodic Saver Thread"] -->|"Every save_interval s"| SV["save_now() (_save_lock)"]
    SH["Graceful Shutdown (stop)"] --> SV
    SV -->|"Calls save_cache()"| PM["persistence.py"]
    PM -->|"snapshot() under _lock"| L
    PM -->|"temp file + fsync + os.replace"| D["cache_data.json"]
    ST["Server Startup (start)"] -->|"Calls load_cache()"| PM
    D -->|"Reads & validates JSON"| PM
    PM -->|"restore() preserves LRU + TTL"| L
```

The codebase splits responsibility into four clean runtime modules:
1. **`cache.py`** — Pure data structure logic (LRU, TTL, stats, locking, snapshot/restore).
2. **`persistence.py`** — Validation and atomic JSON disk storage.
3. **`server.py`** — Networking, command parsing, thread-per-client loop, and persistence scheduling.
4. **`client.py`** — Interactive terminal client.

Plus **`load_test.py`** for multi-threaded benchmarking and **`tests/`** for automated verification.

---

## 2. How a Client Communicates with the TCP Server

TCP is a **byte stream**, not a message queue. If a client sends `"SET a 1\n"`, the operating system might deliver `"SET a "` first and `"1\n"` a moment later — or combine two commands into one packet.

To solve this framing problem cleanly:
- **Client side (`client.py`):** Sends `(command + "\n").encode("utf-8")` and calls `reader.readline()` on `sock.makefile("r", encoding="utf-8", newline="\n")`.
- **Server side (`server.py`):** Calls `client_sock.makefile("rb")` and reads one complete line at a time with `reader.readline()`.
  - If `raw_line == b""`, the client disconnected.
  - Otherwise, it decodes UTF-8 (returning `ERROR: Invalid UTF-8 encoding` on bad bytes instead of crashing), runs `process_command(line)`, and sends `(response + "\n").encode("utf-8")` with `sendall()`.

Each accepted connection runs inside its own daemon `threading.Thread`, so the main thread immediately loops back to `accept()` for the next client.

---

## 3. Explanation of Every Python File

| File | Role |
| :--- | :--- |
| [cache.py](cache.py) | Defines `DEFAULT_CAPACITY = 100`, `Node`, and thread-safe `LRUCache` with `O(1)` average operations, TTL expiry, stats counters, and snapshot/restore helpers. |
| [persistence.py](persistence.py) | Validates loaded JSON (`_validate_snapshot_data`), writes snapshots atomically (`save_cache`), and safely loads them on startup (`load_cache`). |
| [server.py](server.py) | Implements `CacheServer` (default `127.0.0.1:6380`), newline command parsing (`SET`, `GET`, `DELETE`, `STATS`, `EXIT`), periodic background saving, and `SIGINT`/`SIGTERM` shutdown saving. |
| [client.py](client.py) | Connects to the server over TCP and runs an interactive `mini-redis> ` prompt loop. |
| [load_test.py](load_test.py) | Spawns multiple client threads sending grouped `SET`/`GET`/`DELETE` commands, handles failures/timeouts, and prints a real measured RPS report. |
| [tests/__init__.py](tests/__init__.py) | Empty file marking `tests/` as a package for `unittest discover`. |
| [tests/test_cache.py](tests/test_cache.py) | 18 unit tests covering capacity validation, LRU ordering, updates, deletions, stats, and TTL behavior (both mocked clock and real clock). |
| [tests/test_server.py](tests/test_server.py) | 6 integration tests using real TCP sockets for commands, TTL over TCP, malformed input, TCP fragmentation, invalid UTF-8, and shared state across clients. |
| [tests/test_concurrency.py](tests/test_concurrency.py) | 3 concurrency tests checking internal linked-list/dict invariants under heavy multi-threaded `put`/`get`/`delete`, TTL churn, and 10 simultaneous TCP clients. |
| [tests/test_persistence.py](tests/test_persistence.py) | 13 persistence tests covering save/load, LRU order, TTL preservation, missing/corrupt/invalid files, overflowing integer timestamps, duplicate keys, over-capacity snapshots, atomic replacement cleanup, periodic saves, server restarts, and concurrent saves. |

---

## 4. Important Classes and Functions

### `cache.py`
- **`Node(key, value, expires_at=None)`**: Stores one cache entry plus `prev` and `next` pointers. Storing `key` on the node lets `_evict_lru()` delete the evicted key from `self._map` in `O(1)` time without searching the dict.
- **`LRUCache.__init__(capacity=100)`**: Validates `capacity` (positive `int`, rejecting `bool`), initializes `self._map`, creates `self._lock = threading.Lock()`, links sentinel nodes `_head <-> _tail`, and zeroes counters (`_hits`, `_misses`, `_evictions`, `_expired`).
- **`get(key)`**: Locks, looks up node, checks TTL expiry (lazily removing if expired), moves hit node to front, updates counters, returns value or `None`.
- **`put(key, value, ttl=None)`**: Validates `ttl` *before* taking the lock, then locks and either updates an existing node (moving it to front and overwriting/clearing `expires_at`) or evicts the LRU node when full and inserts a new node at the front.
- **`delete(key)`**: Locks, removes node if present. Returns `True` only if a live (non-expired) key was removed; returns `False` if missing or already expired (still removing expired node and incrementing `_expired`).
- **`stats()`**: Returns a fresh dictionary snapshot of `keys`, `capacity`, `hits`, `misses`, `evictions`, and `expired` under the lock.
- **`__len__()`**: Returns `len(self._map)` under the lock.
- **`snapshot()`**: Locks, walks `_tail.prev` → `_head` (LRU → MRU), skips expired entries, returns `{"capacity": ..., "entries": [...]}`.
- **`restore(entries, capacity=None)`**: Locks, resets `_map` and sentinels, optionally updates `self.capacity`, re-inserts live entries at the front in LRU → MRU order preserving exact `expires_at`, returns `len(self._map)`.
- **Private helpers** (caller already holds `self._lock`):
  - `_compute_expires_at(ttl)`: Converts positive finite seconds into `time.time() + ttl` (or `None`).
  - `_is_expired(node, now=None)`: Returns `True` if `expires_at is not None` and `now >= expires_at`.
  - `_remove_entry(node)`: Unlinks node from the list and deletes `node.key` from `_map`.
  - `_add_to_front(node)`, `_remove_node(node)`, `_move_to_front(node)`, `_evict_lru()`: Pure `O(1)` pointer updates.

### `persistence.py`
- **`_validate_snapshot_data(data)`**: Verifies root dict, required keys (`capacity`, `entries`), positive non-bool `capacity`, `entries` list, `len(entries) <= capacity`, string keys, no duplicate keys, and `expires_at` being `None` or a finite non-bool number (catching `OverflowError` on huge integers like `10**400`).
- **`save_cache(cache, file_path)`**: Calls `cache.snapshot()`, writes JSON to a temp file in the same directory, flushes and `os.fsync()`s, then calls `os.replace()` atomically. Cleans up temp file on error.
- **`load_cache(cache, file_path)`**: Handles missing files, `JSONDecodeError`, `OSError`, and `ValueError` gracefully, returning `(loaded_ok, status_message)` without modifying the cache on failure.

### `server.py`
- **`CacheServer`**: Manages socket lifecycle (`start`, `serve_forever`, `stop`), command routing (`process_command`, `_handle_set`, `_handle_get`, `_handle_delete`, `_format_stats`), client handling (`_handle_client`), and persistence (`save_now`, `_periodic_save_loop`).
- **`parse_args()` / `main()`**: Parses CLI flags, registers `SIGINT`/`SIGTERM` handlers, starts the server, and shuts down cleanly in a `finally` block.

### `client.py`
- **`run_client(host, port)`**: Connects, reads user input with `input("mini-redis> ")`, skips blank lines locally, sends commands, prints responses, and exits on `EXIT` → `BYE`, `EOF`, `Ctrl+C`, or disconnect.
- **`parse_args()` / `main()`**: Handles `--host`, `--port`, and clean `ConnectionRefusedError` messaging.

### `load_test.py`
- **`_build_command(client_id, step, key_space)`**: Uses `group_index = step // 3` so every group of 3 commands runs `SET`, `GET`, and `DELETE` on the same key.
- **`_run_client_worker(...)`**: Opens one socket with timeout, executes `requests_per_client` commands, tracks completed/failed counts and first error, then sends `EXIT`.
- **`run_load_test(...)`**: Starts and joins all threads, measures elapsed wall time with `time.perf_counter()`, computes RPS.
- **`print_report(report)`**: Formats the summary output.
- **`_positive_int`, `_valid_port`, `_positive_finite_float`, `parse_args()`**: Validates CLI input (`port` in `1–65535`, finite positive `timeout`, positive ints).

---

## 5. How the Hash Map and Doubly Linked List Work Together

Neither structure alone gives `O(1)` LRU caching:
- A **hash map (`dict`)** finds any key in `O(1)` average time, but does not track recency order on its own (without `OrderedDict`).
- A **doubly linked list** inserts, removes, and moves any node to the front in `O(1)` time, but takes `O(n)` time to *find* a key by scanning.

Combining them gives the best of both:

```text
self._map = {
    "a": NodeA,
    "b": NodeB,
    "c": NodeC,
}

_head (dummy) <-> [NodeC: "c" (MRU)] <-> [NodeB: "b"] <-> [NodeA: "a" (LRU)] <-> _tail (dummy)
```

### Why Sentinel Nodes?
`_head` and `_tail` are permanent dummy nodes containing `(None, None)`. Every real node always sits *between* two valid nodes, so `_remove_node()` and `_add_to_front()` never need `if node.prev is None` or `if list_is_empty` branches:

```python
def _add_to_front(self, node: Node) -> None:
    first = self._head.next
    node.prev = self._head
    node.next = first
    self._head.next = node
    first.prev = node
```

Notice the order matters: saving `first = self._head.next` happens *before* updating `self._head.next = node`, otherwise the reference to the old first node would be lost.

---

## 6. Step-by-Step LRU Operations

Suppose `capacity = 2`:

1. **Insert `"a" = "1"` (`put("a", "1")`):**
   - `"a"` not in `_map`. Cache size `0 < 2` (no eviction).
   - Create `Node("a", "1")`, store in `_map["a"]`, insert after `_head`.
   - List: `_head <-> a <-> _tail`.
2. **Insert `"b" = "2"` (`put("b", "2")`):**
   - Cache size `1 < 2`. Insert `b` after `_head`.
   - List: `_head <-> b <-> a <-> _tail` (`b` is MRU, `a` is LRU).
3. **Retrieve `"a"` (`get("a")`):**
   - Found in `_map["a"]`. Not expired.
   - `_move_to_front(NodeA)` unlinks `a` and inserts it after `_head`.
   - `_hits += 1`. Returns `"1"`.
   - List: `_head <-> a <-> b <-> _tail` (`a` is now MRU, `b` is LRU).
4. **Update `"b"` (`put("b", "20")`):**
   - Found in `_map["b"]`. Updates `node.value = "20"` and `node.expires_at = None`.
   - Moves `b` to front. Does **not** increase size or evict.
   - List: `_head <-> b <-> a <-> _tail`.
5. **Insert `"c" = "3"` (`put("c", "3")`):**
   - `"c"` not in `_map`. Cache size `2 >= 2` → **eviction triggered!**
   - `_evict_lru()` grabs `self._tail.prev` (`NodeA`), removes it from the list, deletes `"a"` from `_map`, and increments `_evictions`.
   - Inserts `c` at the front.
   - List: `_head <-> c <-> b <-> _tail`.
6. **Delete `"b"` (`delete("b")`):**
   - Found in `_map["b"]` and not expired.
   - `_remove_entry(NodeB)` unlinks `b` and deletes `"b"` from `_map`.
   - Returns `True`. List: `_head <-> c <-> _tail`.

---

## 7. TTL Implementation and Expiration Logic

Each `Node` has an `expires_at` attribute:
- `None` → key never expires.
- `float` → absolute Unix timestamp calculated as `time.time() + ttl`.

**Why absolute timestamps instead of remaining seconds?**
If you saved `"ttl": 10` to disk and restarted the server 6 seconds later, reloading with `10` seconds would wrongly extend the key's lifetime. Saving `expires_at = 1700000010.0` means when the server reloads at `1700000006.0`, the key still expires exactly 4 seconds later.

**Validation (`_compute_expires_at`):**
Allows `None` (no expiry), and rejects `bool` (because `isinstance(True, int)` is `True` in Python), non-numbers, `NaN`, `Inf`, and values `<= 0` *before* acquiring the lock or mutating the cache.

**Lazy Expiration:**
- On `get(key)`: if `time.time() >= node.expires_at`, the node is removed from both `_map` and the linked list, `_expired` and `_misses` are both incremented, and `None` is returned.
- On `delete(key)`: if expired, the node is removed, `_expired` is incremented, and `False` is returned (the key was already logically gone).
- On `put(key, value, ttl=None)`: updating an existing key replaces its `expires_at`; omitting `ttl` (`None`) clears the previous expiry (matching Redis `SET`).

---

## 8. Thread Safety, Locks, and Race Conditions

Because `server.py` creates one thread per client, multiple threads share the exact same `LRUCache` object.

### Where Race Conditions Would Occur Without Locks
1. **Corrupted linked list pointers:** Thread A and Thread B both call `_add_to_front()` at the same time. One overwrites `self._head.next`, breaking the chain, creating cycles, or dropping a node.
2. **Dictionary/list desynchronization:** Thread A deletes a key from `_map` while Thread B evicts or reads that same node — causing `KeyError` or leaving a ghost node in the list forever.
3. **Capacity overflow:** Both Thread A and Thread B check `len(self._map) >= self.capacity` (seeing `99 < 100`), then both insert — pushing size to `101`.
4. **Lost counter updates:** `_hits += 1` is actually read → add → write. Two threads can read `10`, both write `11`, losing one increment.
5. **Stale snapshot overwriting newer snapshot:** A periodic save captures an older snapshot at `t=10`, pauses, and finishes `os.replace()` *after* a shutdown save at `t=11`.

### How Our Code Prevents Them
- **Single non-reentrant `threading.Lock()` in `LRUCache`:** Acquired once at the top of every public method (`get`, `put`, `delete`, `stats`, `__len__`, `snapshot`, `restore`). Private helpers never acquire the lock, and public methods never call one another — so self-deadlock is impossible.
- **No disk I/O inside `cache._lock`:** `snapshot()` copies data quickly in memory and releases `cache._lock` *before* JSON serialization and `os.fsync()`. Clients are not stalled while the disk writes.
- **Separate `self._save_lock` in `CacheServer`:** Serializes `save_now()` calls so an older periodic save can never overwrite a newer shutdown save.
- **Note on Python's GIL:** Even though CPython has a Global Interpreter Lock, multi-step operations (like reading/updating linked list pointers or check-then-insert) are **not** atomic across thread switches. Explicit locking with `threading.Lock()` is still mandatory.

---

## 9. JSON Persistence and Atomic File Replacement

Writing directly to `cache_data.json` with `open("cache_data.json", "w")` is risky: if the server crashes or loses power halfway through writing, the file is left truncated and unreadable — destroying the previous backup too.

`save_cache()` avoids this using **write-to-temp + fsync + atomic replace**:

```python
with tempfile.NamedTemporaryFile(
    mode="w",
    encoding="utf-8",
    dir=parent_dir,
    prefix=".cache_",
    suffix=".tmp",
    delete=False,
) as tmp_file:
    tmp_path = tmp_file.name
    json.dump(snapshot, tmp_file, indent=2)
    tmp_file.flush()
    os.fsync(tmp_file.fileno())

os.replace(tmp_path, abs_path)
```

1. **Same directory (`dir=parent_dir`):** `os.replace()` is only guaranteed to be atomic when source and destination are on the same filesystem/volume.
2. **`flush()` + `os.fsync()`:** Forces data from Python's user-space buffer and the OS page cache onto disk before renaming.
3. **`os.replace()`:** Atomically replaces the target file name. At any instant, readers see either the complete old file or the complete new file — never half a JSON file.
4. **`finally` cleanup:** If anything fails before `os.replace()`, the leftover `.tmp` file is deleted and the previous `cache_data.json` remains intact.

### Saved JSON Format Example

```json
{
  "capacity": 3,
  "entries": [
    {"key": "k2", "value": "v2", "expires_at": null},
    {"key": "k3", "value": "v3", "expires_at": 1767085000.5},
    {"key": "k1", "value": "v1", "expires_at": null}
  ]
}
```

Entries are stored **LRU → MRU** (`k2` is oldest, `k1` is newest).

---

## 10. How the Server Restores Data After Restart

1. `server.start()` calls `load_cache(self.cache, self.persistence_path)`.
2. `load_cache()` checks if the file exists, parses JSON, and runs `_validate_snapshot_data()`.
   - If the file is missing, corrupted, or invalid (duplicate keys, more entries than saved capacity, bad types, or huge integer timestamps that trigger `OverflowError`), it returns `(False, error_message)` and leaves the cache untouched.
3. If valid, `cache.restore(entries, capacity=capacity)` runs under `self._lock`:
   - Updates `self.capacity` to the saved capacity.
   - Clears `_map` and resets `_head <-> _tail`.
   - Loops through `entries` in **LRU → MRU** order:
     - Skips any entry already expired at `now = time.time()`.
     - Calls `_add_to_front()` so the oldest item goes in first and the newest ends up right after `_head`.
     - Keeps each entry's exact `expires_at` timestamp.
   - Returns `len(self._map)` (the actual count of restored live keys).

---

## 11. How Load Testing Works and How RPS Is Calculated

`load_test.py` opens `clients` concurrent TCP connections (one thread per client). Each client sends `requests_per_client` commands grouped in threes on the same key:
- Step `0`: `SET load_k0 val_0_0`
- Step `1`: `GET load_k0`
- Step `2`: `DELETE load_k0`
- Step `3`: `SET load_k1 val_0_1` (and so on, wrapping modulo `--key-space`)

Each thread waits for one newline-terminated response per command. `EXIT` is sent at the end to close gracefully and is **not** counted in the workload total.

**Timing & Formula:**
- `start_time = time.perf_counter()` before starting client threads.
- `elapsed = time.perf_counter() - start_time` after joining all client threads.
- `RPS = total_completed_requests / elapsed` (guarded against division by zero).

Using `time.perf_counter()` ensures accurate monotonic timing unaffected by system clock adjustments.

In one benchmark run on my local Windows machine using Python 3.12.3 and localhost (`10` clients, `10,000` requests/client):
- `100,000` completed, `0` failed, `2.0169 s` elapsed → `100,000 / 2.0169 ≈ 49,582.10 RPS`.
- Note: These numbers are from a single local run, not guaranteed performance. RPS depends heavily on CPU, OS socket latency, client count, payload size, and whether disk saves run during the window.

---

## 12. Time and Space Complexity

Let `n` = number of keys currently in the cache (`n <= capacity`).

| Operation | Time Complexity | Space Complexity | Notes |
| :--- | :--- | :--- | :--- |
| `get(key)` | `O(1)` average | `O(1)` | Dict lookup + optional unlink + move to front |
| `put(key, value, ttl)` | `O(1)` average | `O(1)` | Dict lookup/insert + optional LRU eviction |
| `delete(key)` | `O(1)` average | `O(1)` | Dict lookup/delete + unlink |
| `stats()` | `O(1)` | `O(1)` | Copies 6 integers into a small dict |
| `__len__()` | `O(1)` | `O(1)` | Reads `len(self._map)` |
| `snapshot()` | `O(n)` | `O(n)` | Walks entire linked list once and copies live entries |
| `restore(entries)` | `O(n)` | `O(n)` | Inserts each live entry at front once |
| `save_cache()` | `O(n)` | `O(n)` | Snapshot + JSON serialization + disk write |
| `load_cache()` | `O(n)` | `O(n)` | JSON parse + validation + restore |
| Overall cache memory | — | `O(capacity)` | One `Node` and one dict entry per live key |

---

## 13. Design Decisions, Limitations & Future Improvements

### Design Decisions
- **Standard library only:** Zero install friction; focuses on core CS concepts.
- **Single-line text protocol:** Easy to test with `client.py`, `nc`, or Python sockets.
- **Fail-fast validation:** Both `put()` (TTL) and `load_cache()` (entire JSON schema) validate *before* mutating shared state.
- **Non-reentrant `Lock` at public boundary:** Simpler and cleaner than sprinkling locks across helper methods.
- **Shutdown wakeup with `threading.Event`:** `self._stop_event.wait(interval)` lets `stop()` exit the background saver thread immediately instead of blocking for 30 seconds.

### Limitations
- **Lazy expiration only:** Unaccessed expired keys remain in memory (and count toward `capacity` and `stats()["keys"]`) until accessed, evicted, or skipped during save/load.
- **Wall-clock TTL:** `time.time()` can jump forward/backward on NTP updates or manual clock changes.
- **Single global lock:** High contention across many CPU cores limits multi-core scaling.
- **Thread-per-client model:** Spawning thousands of OS threads consumes substantial memory compared to non-blocking I/O.
- **Keys/values cannot contain spaces:** Command parsing uses `line.strip().split()`.
- **No crash-safe write log:** Unexpected process termination (`SIGKILL`) loses writes made after the last periodic snapshot.
- **No authentication or encryption:** Intended for localhost/learning environments, not exposed internet deployments.
- **Stats not persisted:** `hits`, `misses`, `evictions`, and `expired` reset to `0` on server restart.
- **Windows file-locking caveat:** Opening `cache_data.json` for reading on Windows at the exact instant `os.replace()` runs can raise `PermissionError` (`WinError 5`). The server catches `OSError` during periodic saves and keeps running.

### Possible Future Improvements
- Active background expiration (sampling random keys like Redis) alongside lazy expiry.
- Append-Only File (AOF) logging or hybrid AOF + snapshot persistence.
- `asyncio` or `selectors` event loop to handle many concurrent connections with one thread.
- Supporting quoted values, binary-safe length-prefixed protocol (like Redis RESP), and extra commands (`EXPIRE`, `TTL`, `KEYS`, `FLUSH`).
- Latency percentiles (`p50`, `p95`, `p99`) in `load_test.py`.
- Optional authentication token and TLS support.

---

## 14. 15 Placement / Interview Questions with Answers

### Q1. Why do we use both a hash map and a doubly linked list for an LRU cache?
**Answer:** A hash map provides `O(1)` average lookup by key, but doesn't track usage order for eviction on its own. A doubly linked list provides `O(1)` insertion, removal, and moving nodes to the front, but finding a key takes `O(n)`. Storing `key -> Node` in the hash map lets us jump directly to the node and reorder or evict it in `O(1)` average time.

### Q2. Why a *doubly* linked list instead of a *singly* linked list?
**Answer:** To unlink a node from the middle or remove the tail node (LRU), we need a pointer to its **previous** node. In a singly linked list, finding `prev` requires an `O(n)` traversal from the head. With `node.prev`, unlinking takes `O(1)`.

### Q3. Why does `Node` store `key` in addition to `value`?
**Answer:** When the cache is full and `_evict_lru()` removes `self._tail.prev`, it also has to delete that entry from `self._map`. Without `lru_node.key`, we wouldn't know which dictionary key to delete without scanning the entire dictionary (`O(n)`).

### Q4. What is the purpose of dummy sentinel `_head` and `_tail` nodes?
**Answer:** They ensure every real node always has a non-`None` `prev` and `next` neighbor. That removes fragile edge-case checks for empty lists, single-element lists, or updating head/tail pointers when deleting the first or last real item.

### Q5. Why not just use `collections.OrderedDict` or `functools.lru_cache`?
**Answer:** Both work great in production Python, but building the hash map + doubly linked list from scratch demonstrates understanding of pointers, invariants, and `O(1)` eviction mechanics. It was also an explicit project requirement.

### Q6. What happens if you call `put(key, new_value)` on an existing key when the cache is full?
**Answer:** It updates `node.value` and `node.expires_at` in place and moves the node to the front (MRU). It does **not** increase the cache size and does **not** trigger an eviction.

### Q7. How does TTL expiry work, and why store `time.time() + ttl` instead of `ttl`?
**Answer:** Each node stores an absolute Unix deadline (`expires_at = time.time() + ttl`, or `None`). Storing an absolute timestamp ensures persistence across restarts preserves the exact expiry moment rather than accidentally resetting the countdown to the full TTL on reload.

### Q8. What is the trade-off between lazy expiration and active expiration?
**Answer:** Lazy expiration (our approach) checks expiry only on `GET`/`DELETE`, keeping all operations `O(1)` with zero background CPU overhead. Its downside is that expired keys that are never accessed again stay in memory until evicted. Active expiration periodically samples keys in the background to reclaim memory sooner, at the cost of extra CPU work and lock contention.

### Q9. Doesn't Python's GIL already make `LRUCache` thread-safe?
**Answer:** No. The GIL only protects Python bytecode execution one instruction at a time — it does not make multi-step logic atomic. A thread switch can occur between updating `node.prev` and `node.next`, or between checking `len(_map) >= capacity` and inserting a new key. We need an explicit `threading.Lock()` to keep compound operations atomic.

### Q10. Why did we use `threading.Lock()` only in public methods and not in private helpers like `_remove_node()`?
**Answer:** `threading.Lock()` is non-reentrant: if the same thread calls `get()` (acquiring `_lock`) and then `_move_to_front()` tries to acquire `_lock` again, the thread would permanently **deadlock** waiting for itself. Locking once at the public-method boundary keeps helpers fast, simple, and deadlock-free.

### Q11. Why do we release `cache._lock` before writing JSON to disk?
**Answer:** Disk I/O (`json.dump` + `os.fsync`) is thousands of times slower than RAM access. Holding `cache._lock` during disk writes would stall every client `GET`/`SET`/`DELETE`. Instead, `snapshot()` copies live entries in memory under the lock, releases the lock, and lets `persistence.py` write the file in parallel.

### Q12. Why do we need a *second* lock (`_save_lock`) in `server.py`?
**Answer:** Suppose a periodic background save takes a snapshot at `t=10` and pauses before renaming. Meanwhile, shutdown runs at `t=11`, saves the newer state, and finishes first. Without `_save_lock`, the older `t=10` thread would then call `os.replace()` and overwrite newer data with stale data. `_save_lock` serializes snapshot-and-replace without blocking cache clients.

### Q13. Why is writing to a temp file followed by `os.replace()` safer than overwriting `cache_data.json` directly?
**Answer:** Direct writes can leave a half-written, corrupted file if the server crashes mid-write. Writing to a temporary file in the **same directory**, flushing and calling `os.fsync()`, and then swapping with `os.replace()` guarantees readers always see either the complete old file or the complete new file.

### Q14. How does persistence preserve the exact LRU order across restarts?
**Answer:** `snapshot()` walks the linked list backward from `_tail.prev` to `_head` (LRU → MRU) and writes entries in that order. When `restore()` loads them back, it inserts each entry at the front (`_add_to_front()`). The oldest item enters first and gets pushed back; the newest item enters last and sits right behind `_head` — reproducing the exact original order.

### Q15. What happens if `cache_data.json` is tampered with (e.g., invalid JSON, duplicate keys, or `10**400` as `expires_at`)?
**Answer:** `load_cache()` parses and validates the entire snapshot in `_validate_snapshot_data()` *before* calling `cache.restore()`. Syntax errors (`JSONDecodeError`), duplicate keys, entry counts exceeding saved capacity, invalid types, and huge integers causing `OverflowError` in `math.isfinite()` are all caught cleanly. The server prints a clear error message and leaves the existing cache completely unmodified.

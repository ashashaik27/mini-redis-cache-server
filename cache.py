"""Core LRU cache built from scratch using a hash map and doubly linked list."""

import math
import threading
import time

DEFAULT_CAPACITY = 100


class Node:
    """One entry in the doubly linked list."""

    def __init__(self, key, value, expires_at=None):
        self.key = key
        self.value = value
        self.expires_at = expires_at
        self.prev = None
        self.next = None


class LRUCache:
    """Least Recently Used (LRU) cache with O(1) average get, put, and delete.

    Data structures:
      - self._map: dict mapping each key to its Node in the linked list.
      - Doubly linked list with two dummy sentinel nodes:
          head <-> most recently used <-> ... <-> least recently used <-> tail

    All public methods acquire self._lock before touching the hash map,
    doubly linked list, or counters. Private helpers assume the caller
    already holds self._lock, avoiding nested locks and deadlocks.
    """

    def __init__(self, capacity: int = DEFAULT_CAPACITY):
        if isinstance(capacity, bool) or not isinstance(capacity, int) or capacity <= 0:
            raise ValueError("capacity must be a positive integer")

        self.capacity = capacity
        self._map: dict = {}

        # One non-reentrant lock protects _map, linked list pointers, and stats.
        self._lock = threading.Lock()

        # Dummy sentinel nodes remove None checks when inserting or removing.
        self._head = Node(None, None)
        self._tail = Node(None, None)
        self._head.next = self._tail
        self._tail.prev = self._head

        # Basic usage counters.
        self._hits = 0
        self._misses = 0
        self._evictions = 0
        self._expired = 0

    def get(self, key):
        """Return the value for key and mark it most recently used, or None.

        If the key exists but has expired, it is removed lazily and treated
        as a miss.
        """
        with self._lock:
            node = self._map.get(key)
            if node is None:
                self._misses += 1
                return None

            if self._is_expired(node):
                self._remove_entry(node)
                self._expired += 1
                self._misses += 1
                return None

            self._move_to_front(node)
            self._hits += 1
            return node.value

    def put(self, key, value, ttl=None) -> None:
        """Insert or update key with value, optional TTL (seconds), as MRU.

        Passing ttl=None removes any previous expiry when updating an existing
        key (matching Redis SET behavior).
        """
        # Validate TTL before acquiring the lock (touches no shared state).
        expires_at = self._compute_expires_at(ttl)

        with self._lock:
            node = self._map.get(key)
            if node is not None:
                node.value = value
                node.expires_at = expires_at
                self._move_to_front(node)
                return

            if len(self._map) >= self.capacity:
                self._evict_lru()

            new_node = Node(key, value, expires_at=expires_at)
            self._map[key] = new_node
            self._add_to_front(new_node)

    def delete(self, key) -> bool:
        """Remove key from the cache.

        Return True if a live (non-expired) key was removed, or False if the
        key was missing or had already expired (in which case it is removed).
        """
        with self._lock:
            node = self._map.get(key)
            if node is None:
                return False

            expired = self._is_expired(node)
            self._remove_entry(node)
            if expired:
                self._expired += 1
                return False

            return True

    def stats(self) -> dict[str, int]:
        """Return a snapshot of cache size and counters."""
        with self._lock:
            return {
                "keys": len(self._map),
                "capacity": self.capacity,
                "hits": self._hits,
                "misses": self._misses,
                "evictions": self._evictions,
                "expired": self._expired,
            }

    def __len__(self) -> int:
        with self._lock:
            return len(self._map)

    def snapshot(self) -> dict:
        """Return a thread-safe copy of capacity and live entries (LRU -> MRU).

        Already-expired entries are skipped. Disk I/O happens outside the lock
        in persistence.py so clients are not blocked while writing JSON.
        """
        with self._lock:
            now = time.time()
            entries = []
            # Walk backward from tail sentinel (LRU) to head sentinel (MRU).
            current = self._tail.prev
            while current is not self._head:
                if not self._is_expired(current, now):
                    entries.append(
                        {
                            "key": current.key,
                            "value": current.value,
                            "expires_at": current.expires_at,
                        }
                    )
                current = current.prev

            return {
                "capacity": self.capacity,
                "entries": entries,
            }

    def restore(self, entries: list[dict], capacity: int | None = None) -> int:
        """Replace cache contents from a list of entries ordered LRU -> MRU.

        Preserves exact absolute expiry timestamps and skips entries that have
        already expired. Returns the number of live entries restored.
        """
        if capacity is not None:
            if isinstance(capacity, bool) or not isinstance(capacity, int) or capacity <= 0:
                raise ValueError("capacity must be a positive integer")

        with self._lock:
            if capacity is not None:
                self.capacity = capacity

            # Reset hash map and sentinel links.
            self._map.clear()
            self._head.next = self._tail
            self._tail.prev = self._head

            now = time.time()
            for entry in entries:
                expires_at = entry["expires_at"]
                if expires_at is not None and now >= expires_at:
                    continue

                key = entry["key"]
                value = entry["value"]

                # Guard against duplicate keys in a manually edited JSON file.
                existing = self._map.get(key)
                if existing is not None:
                    self._remove_entry(existing)
                elif len(self._map) >= self.capacity:
                    self._remove_entry(self._tail.prev)

                new_node = Node(key, value, expires_at=expires_at)
                self._map[key] = new_node
                self._add_to_front(new_node)

            return len(self._map)

    # --- Private expiry and doubly linked list helpers (caller holds _lock) ---

    def _compute_expires_at(self, ttl):
        """Convert a relative TTL in seconds to an absolute Unix timestamp."""
        if ttl is None:
            return None

        if (
            isinstance(ttl, bool)
            or not isinstance(ttl, (int, float))
            or not math.isfinite(ttl)
            or ttl <= 0
        ):
            raise ValueError("ttl must be a positive finite number of seconds")

        return time.time() + ttl

    def _is_expired(self, node: Node, now: float | None = None) -> bool:
        """Return True if node has a TTL that has reached or passed expiry."""
        if node.expires_at is None:
            return False
        if now is None:
            now = time.time()
        return now >= node.expires_at

    def _remove_entry(self, node: Node) -> None:
        """Remove node from both the doubly linked list and the hash map."""
        self._remove_node(node)
        del self._map[node.key]

    def _add_to_front(self, node: Node) -> None:
        """Insert node directly after the head sentinel (MRU position)."""
        first = self._head.next
        node.prev = self._head
        node.next = first
        self._head.next = node
        first.prev = node

    def _remove_node(self, node: Node) -> None:
        """Unlink node from its neighbors in the doubly linked list."""
        prev_node = node.prev
        next_node = node.next
        prev_node.next = next_node
        next_node.prev = prev_node
        node.prev = None
        node.next = None

    def _move_to_front(self, node: Node) -> None:
        """Move an existing node to the MRU position."""
        self._remove_node(node)
        self._add_to_front(node)

    def _evict_lru(self) -> None:
        """Remove the node right before the tail sentinel (LRU position)."""
        lru_node = self._tail.prev
        if lru_node is self._head:
            return

        self._remove_entry(lru_node)
        self._evictions += 1

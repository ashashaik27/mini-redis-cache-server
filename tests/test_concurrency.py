"""Concurrency tests for LRUCache and CacheServer (Stage 4)."""

import random
import socket
import threading
import unittest

from cache import LRUCache
from server import CacheServer


class TestCacheConcurrency(unittest.TestCase):
    def _assert_cache_invariants(self, cache: LRUCache) -> None:
        """Verify capacity, sentinel bounds, list links, and dict agreement."""
        with cache._lock:
            self.assertLessEqual(len(cache._map), cache.capacity)
            self.assertIsNone(cache._head.prev)
            self.assertIsNone(cache._tail.next)

            # Walk forward from head sentinel to tail sentinel.
            forward_nodes = []
            seen_ids = set()
            current = cache._head.next
            while current is not cache._tail:
                self.assertIsNotNone(current)
                self.assertNotIn(id(current), seen_ids, "Cycle detected in forward list")
                seen_ids.add(id(current))
                forward_nodes.append(current)
                current = current.next

            # Walk backward from tail sentinel to head sentinel.
            backward_nodes = []
            seen_ids.clear()
            current = cache._tail.prev
            while current is not cache._head:
                self.assertIsNotNone(current)
                self.assertNotIn(id(current), seen_ids, "Cycle detected in backward list")
                seen_ids.add(id(current))
                backward_nodes.append(current)
                current = current.prev

            self.assertEqual(forward_nodes, list(reversed(backward_nodes)))
            self.assertEqual(len(forward_nodes), len(cache._map))

            for node in forward_nodes:
                self.assertIn(node.key, cache._map)
                self.assertIs(cache._map[node.key], node)

    def test_concurrent_put_get_delete_preserves_invariants(self):
        capacity = 25
        cache = LRUCache(capacity=capacity)
        num_threads = 16
        ops_per_thread = 300
        key_pool = [f"k{i}" for i in range(60)]
        barrier = threading.Barrier(num_threads)
        errors: list[BaseException] = []
        errors_lock = threading.Lock()

        def worker(thread_id: int) -> None:
            rng = random.Random(1000 + thread_id)
            try:
                # Start all threads together for maximum contention.
                barrier.wait()
                for step in range(ops_per_thread):
                    key = rng.choice(key_pool)
                    op = rng.random()
                    if op < 0.45:
                        cache.put(key, f"t{thread_id}-{step}")
                    elif op < 0.80:
                        cache.get(key)
                    else:
                        cache.delete(key)

                    # Periodically check size never exceeds configured capacity.
                    if step % 25 == 0:
                        self.assertLessEqual(len(cache), capacity)
            except BaseException as exc:
                with errors_lock:
                    errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_threads)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        self._assert_cache_invariants(cache)

        stats = cache.stats()
        self.assertEqual(stats["capacity"], capacity)
        self.assertEqual(stats["keys"], len(cache))
        self.assertLessEqual(stats["keys"], capacity)
        self.assertGreater(stats["hits"] + stats["misses"], 0)
        self.assertGreater(stats["evictions"], 0)

    def test_concurrent_operations_with_ttl(self):
        capacity = 20
        cache = LRUCache(capacity=capacity)
        num_threads = 12
        ops_per_thread = 200
        key_pool = [f"ttl_k{i}" for i in range(40)]
        barrier = threading.Barrier(num_threads)
        errors: list[BaseException] = []
        errors_lock = threading.Lock()

        def worker(thread_id: int) -> None:
            rng = random.Random(2000 + thread_id)
            try:
                barrier.wait()
                for step in range(ops_per_thread):
                    key = rng.choice(key_pool)
                    op = rng.random()
                    if op < 0.45:
                        ttl = 0.01 if rng.random() < 0.5 else None
                        cache.put(key, f"v{thread_id}-{step}", ttl=ttl)
                    elif op < 0.80:
                        cache.get(key)
                    else:
                        cache.delete(key)
            except BaseException as exc:
                with errors_lock:
                    errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_threads)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        self._assert_cache_invariants(cache)

    def test_concurrent_tcp_clients_against_server(self):
        capacity = 20
        server = CacheServer(host="127.0.0.1", port=0, capacity=capacity)
        server.start()
        server_thread = threading.Thread(target=server.serve_forever, daemon=True)
        server_thread.start()

        num_clients = 10
        ops_per_client = 80
        barrier = threading.Barrier(num_clients)
        errors: list[BaseException] = []
        errors_lock = threading.Lock()

        def client_worker(client_id: int) -> None:
            rng = random.Random(3000 + client_id)
            try:
                with socket.create_connection((server.host, server.port), timeout=5) as sock:
                    with sock.makefile("rb") as reader:
                        barrier.wait()
                        for step in range(ops_per_client):
                            key = f"ck{rng.randint(0, 35)}"
                            choice = step % 4
                            if choice == 0:
                                cmd = f"SET {key} val{client_id}_{step}"
                                expected = {"OK"}
                            elif choice == 1:
                                cmd = f"GET {key}"
                                expected = None  # either a value or (nil)
                            elif choice == 2:
                                cmd = f"DELETE {key}"
                                expected = {"OK", "(nil)"}
                            else:
                                cmd = "STATS"
                                expected = None

                            sock.sendall((cmd + "\n").encode("utf-8"))
                            reply = reader.readline().decode("utf-8").rstrip("\r\n")

                            if expected is not None:
                                self.assertIn(reply, expected)
                            elif cmd == "STATS":
                                self.assertIn("capacity=20", reply)
                                self.assertNotIn("ERROR:", reply)
                            else:
                                self.assertNotIn("ERROR:", reply)

                        sock.sendall(b"EXIT\n")
                        self.assertEqual(reader.readline().decode("utf-8").rstrip("\r\n"), "BYE")
            except BaseException as exc:
                with errors_lock:
                    errors.append(exc)

        try:
            threads = [threading.Thread(target=client_worker, args=(i,)) for i in range(num_clients)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

            self.assertEqual(errors, [])
            self._assert_cache_invariants(server.cache)
        finally:
            server.stop()
            server_thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()

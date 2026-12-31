"""Unit and integration tests for JSON persistence (Stage 5)."""

import json
import os
import socket
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from cache import LRUCache
from persistence import load_cache, save_cache
from server import CacheServer


class TestPersistence(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.file_path = os.path.join(self.temp_dir.name, "cache_data.json")

    def tearDown(self):
        self.temp_dir.cleanup()

    def _list_keys_mru_to_lru(self, cache: LRUCache) -> list[str]:
        keys = []
        current = cache._head.next
        while current is not cache._tail:
            keys.append(current.key)
            current = current.next
        return keys

    def _send(self, sock: socket.socket, reader, command: str) -> str:
        sock.sendall((command + "\n").encode("utf-8"))
        return reader.readline().decode("utf-8").rstrip("\r\n")

    def test_save_and_load_preserves_data_and_capacity(self):
        cache = LRUCache(capacity=7)
        cache.put("a", "1")
        cache.put("b", "2")
        save_cache(cache, self.file_path)

        restored = LRUCache(capacity=2)
        loaded, msg = load_cache(restored, self.file_path)

        self.assertTrue(loaded)
        self.assertIn("Loaded 2 live key(s)", msg)
        self.assertEqual(restored.capacity, 7)
        self.assertEqual(restored.get("a"), "1")
        self.assertEqual(restored.get("b"), "2")
        self.assertEqual(len(restored), 2)

    def test_preserves_lru_order_and_eviction_order(self):
        cache = LRUCache(capacity=3)
        cache.put("a", "1")
        cache.put("b", "2")
        cache.put("c", "3")
        cache.get("a")  # Order MRU -> LRU: a, c, b

        save_cache(cache, self.file_path)

        restored = LRUCache(capacity=1)
        loaded, _ = load_cache(restored, self.file_path)
        self.assertTrue(loaded)
        self.assertEqual(restored.capacity, 3)
        self.assertEqual(self._list_keys_mru_to_lru(restored), ["a", "c", "b"])

        # Adding a 4th key must evict "b" (the oldest item before saving).
        restored.put("d", "4")
        self.assertIsNone(restored.get("b"))
        self.assertEqual(restored.get("c"), "3")
        self.assertEqual(restored.get("a"), "1")
        self.assertEqual(restored.get("d"), "4")

    def test_preserves_absolute_ttl_expiry_and_skips_expired(self):
        cache = LRUCache(capacity=5)
        with patch("cache.time.time", return_value=1000.0):
            cache.put("short", "s", ttl=5)     # expires at 1005.0
            cache.put("long", "l", ttl=100)    # expires at 1100.0
            cache.put("forever", "f")          # expires_at = None

        # At t=1010.0, "short" is already expired and should not be saved.
        with patch("cache.time.time", return_value=1010.0):
            save_cache(cache, self.file_path)

        with open(self.file_path, "r", encoding="utf-8") as handle:
            saved = json.load(handle)

        saved_by_key = {entry["key"]: entry for entry in saved["entries"]}
        self.assertNotIn("short", saved_by_key)
        self.assertEqual(saved_by_key["long"]["expires_at"], 1100.0)
        self.assertIsNone(saved_by_key["forever"]["expires_at"])

        # Reload at t=1099.0: "long" is still alive.
        restored = LRUCache(capacity=5)
        with patch("cache.time.time", return_value=1099.0):
            loaded, _ = load_cache(restored, self.file_path)
            self.assertTrue(loaded)
            self.assertEqual(restored.get("long"), "l")
            self.assertEqual(restored.get("forever"), "f")

        # At t=1100.0: "long" expires on access while "forever" remains.
        with patch("cache.time.time", return_value=1100.0):
            self.assertIsNone(restored.get("long"))
            self.assertEqual(restored.get("forever"), "f")

    def test_missing_persistence_file_is_safe(self):
        cache = LRUCache(capacity=4)
        cache.put("existing", "yes")

        missing_path = os.path.join(self.temp_dir.name, "does_not_exist.json")
        loaded, msg = load_cache(cache, missing_path)

        self.assertFalse(loaded)
        self.assertIn("not found", msg)
        self.assertEqual(cache.get("existing"), "yes")

    def test_corrupted_json_file_is_handled_safely(self):
        with open(self.file_path, "w", encoding="utf-8") as handle:
            handle.write("{not valid json!!!")

        cache = LRUCache(capacity=4)
        cache.put("keep", "me")

        loaded, msg = load_cache(cache, self.file_path)
        self.assertFalse(loaded)
        self.assertIn("corrupted JSON", msg)
        self.assertEqual(cache.get("keep"), "me")

    def test_invalid_schema_file_is_handled_safely(self):
        invalid_payloads = [
            ["not", "a", "dict"],
            {"capacity": 5},
            {"capacity": -1, "entries": []},
            {"capacity": True, "entries": []},
            {"capacity": 5, "entries": "not-a-list"},
            {"capacity": 5, "entries": [{"key": 123, "value": "v", "expires_at": None}]},
            {"capacity": 5, "entries": [{"key": "k", "value": "v", "expires_at": "soon"}]},
        ]

        for payload in invalid_payloads:
            with self.subTest(payload=payload):
                with open(self.file_path, "w", encoding="utf-8") as handle:
                    json.dump(payload, handle)

                cache = LRUCache(capacity=4)
                cache.put("keep", "me")
                loaded, msg = load_cache(cache, self.file_path)
                self.assertFalse(loaded)
                self.assertIn("invalid data", msg)
                self.assertEqual(cache.get("keep"), "me")

    def test_huge_integer_expiry_timestamp_is_rejected_safely(self):
        with open(self.file_path, "w", encoding="utf-8") as handle:
            handle.write(
                f'{{"capacity": 5, "entries": [{{"key": "k", "value": "v", "expires_at": {10**400}}}]}}'
            )

        cache = LRUCache(capacity=4)
        cache.put("a", "1")
        cache.put("b", "2")

        loaded, msg = load_cache(cache, self.file_path)
        self.assertFalse(loaded)
        self.assertIn("too large", msg)
        self.assertEqual(cache.capacity, 4)
        self.assertEqual(self._list_keys_mru_to_lru(cache), ["b", "a"])
        self.assertEqual(cache.get("a"), "1")
        self.assertEqual(cache.get("b"), "2")

    def test_duplicate_keys_in_persistence_file_are_rejected(self):
        payload = {
            "capacity": 5,
            "entries": [
                {"key": "dup", "value": "first", "expires_at": None},
                {"key": "dup", "value": "second", "expires_at": None},
            ],
        }
        with open(self.file_path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle)

        cache = LRUCache(capacity=4)
        cache.put("orig", "value")

        loaded, msg = load_cache(cache, self.file_path)
        self.assertFalse(loaded)
        self.assertIn("duplicate key", msg)
        self.assertEqual(cache.capacity, 4)
        self.assertEqual(self._list_keys_mru_to_lru(cache), ["orig"])
        self.assertEqual(cache.get("orig"), "value")

    def test_entries_exceeding_saved_capacity_are_rejected(self):
        payload = {
            "capacity": 2,
            "entries": [
                {"key": "a", "value": "1", "expires_at": None},
                {"key": "b", "value": "2", "expires_at": None},
                {"key": "c", "value": "3", "expires_at": None},
            ],
        }
        with open(self.file_path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle)

        cache = LRUCache(capacity=4)
        cache.put("x", "10")
        cache.put("y", "20")

        loaded, msg = load_cache(cache, self.file_path)
        self.assertFalse(loaded)
        self.assertIn("exceeds saved capacity", msg)
        self.assertEqual(cache.capacity, 4)
        self.assertEqual(self._list_keys_mru_to_lru(cache), ["y", "x"])
        self.assertEqual(cache.get("x"), "10")
        self.assertEqual(cache.get("y"), "20")

    def test_atomic_replace_uses_same_dir_temp_and_cleans_up_on_error(self):
        cache = LRUCache(capacity=3)
        cache.put("v1", "old")
        save_cache(cache, self.file_path)

        # Confirm os.replace is called with a temp file in the same directory.
        real_replace = os.replace
        calls = []

        def spy_replace(src, dst):
            calls.append((src, dst))
            return real_replace(src, dst)

        cache.put("v2", "new")
        with patch("persistence.os.replace", side_effect=spy_replace):
            save_cache(cache, self.file_path)

        self.assertEqual(len(calls), 1)
        src, dst = calls[0]
        self.assertEqual(os.path.dirname(src), os.path.dirname(os.path.abspath(self.file_path)))
        self.assertEqual(dst, os.path.abspath(self.file_path))
        self.assertFalse(os.path.exists(src))
        # Only the final JSON file should exist in the temp directory.
        self.assertEqual(os.listdir(self.temp_dir.name), ["cache_data.json"])

        # Simulate a write failure during json.dump: old file must stay intact
        # and no leftover .tmp file should remain.
        with open(self.file_path, "r", encoding="utf-8") as handle:
            before_failure = handle.read()

        cache.put("v3", "broken")
        with patch("persistence.json.dump", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                save_cache(cache, self.file_path)

        with open(self.file_path, "r", encoding="utf-8") as handle:
            after_failure = handle.read()

        self.assertEqual(before_failure, after_failure)
        self.assertEqual(os.listdir(self.temp_dir.name), ["cache_data.json"])

    def test_periodic_persistence_saves_automatically(self):
        server = CacheServer(
            host="127.0.0.1",
            port=0,
            capacity=5,
            persistence_path=self.file_path,
            save_interval=0.05,
        )
        server.start()
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with socket.create_connection((server.host, server.port), timeout=2) as sock:
                with sock.makefile("rb") as reader:
                    self.assertEqual(self._send(sock, reader, "SET auto saved"), "OK")
                    self.assertEqual(self._send(sock, reader, "EXIT"), "BYE")

            # Wait until the periodic saver thread creates the file.
            deadline = time.time() + 1.0
            while not os.path.exists(self.file_path) and time.time() < deadline:
                time.sleep(0.02)
            self.assertTrue(os.path.exists(self.file_path))

            # Pause the background saver before opening the file on Windows
            # so a second save does not race with our reader handle.
            server._stop_event.set()
            if server._saver_thread is not None:
                server._saver_thread.join(timeout=2)

            with open(self.file_path, "r", encoding="utf-8") as handle:
                data = json.load(handle)
            keys = [entry["key"] for entry in data["entries"]]
            self.assertEqual(keys, ["auto"])
        finally:
            server.stop()
            thread.join(timeout=2)

    def test_server_restart_recovers_data_lru_order_ttl_and_capacity(self):
        # First server instance writes data and shuts down gracefully.
        server1 = CacheServer(
            host="127.0.0.1",
            port=0,
            capacity=3,
            persistence_path=self.file_path,
            save_interval=60.0,  # long interval so save happens on shutdown
        )
        server1.start()
        thread1 = threading.Thread(target=server1.serve_forever, daemon=True)
        thread1.start()
        try:
            with socket.create_connection((server1.host, server1.port), timeout=2) as sock:
                with sock.makefile("rb") as reader:
                    self.assertEqual(self._send(sock, reader, "SET k1 v1"), "OK")
                    self.assertEqual(self._send(sock, reader, "SET k2 v2"), "OK")
                    self.assertEqual(self._send(sock, reader, "SET k3 v3 0.15"), "OK")
                    # Touch k1 so LRU order (MRU -> LRU) becomes: k1, k3, k2
                    self.assertEqual(self._send(sock, reader, "GET k1"), "v1")
                    self.assertEqual(self._send(sock, reader, "EXIT"), "BYE")
        finally:
            server1.stop()
            thread1.join(timeout=2)

        # Second server instance starts with a different default capacity;
        # loading the file should restore capacity=3, keys, TTL, and LRU order.
        server2 = CacheServer(
            host="127.0.0.1",
            port=0,
            capacity=10,
            persistence_path=self.file_path,
            save_interval=60.0,
        )
        server2.start()
        # Verify exact LRU order (MRU -> LRU) immediately after reload.
        self.assertEqual(self._list_keys_mru_to_lru(server2.cache), ["k1", "k3", "k2"])
        thread2 = threading.Thread(target=server2.serve_forever, daemon=True)
        thread2.start()
        try:
            with socket.create_connection((server2.host, server2.port), timeout=2) as sock:
                with sock.makefile("rb") as reader:
                    self.assertIn("capacity=3", self._send(sock, reader, "STATS"))
                    self.assertEqual(self._send(sock, reader, "GET k3"), "v3")
                    self.assertEqual(self._send(sock, reader, "GET k1"), "v1")
                    # Wait for k3's remaining TTL to expire after reload.
                    time.sleep(0.20)
                    self.assertEqual(self._send(sock, reader, "GET k3"), "(nil)")
                    self.assertEqual(self._send(sock, reader, "GET k2"), "v2")
                    self.assertEqual(self._send(sock, reader, "EXIT"), "BYE")
        finally:
            server2.stop()
            thread2.join(timeout=2)

    def test_concurrent_operations_with_saves_stay_consistent(self):
        cache = LRUCache(capacity=20)
        errors: list[BaseException] = []
        stop_flag = threading.Event()

        def mutator():
            try:
                for i in range(200):
                    cache.put(f"k{i % 30}", f"v{i}")
                    cache.get(f"k{(i + 5) % 30}")
                    if i % 4 == 0:
                        cache.delete(f"k{(i + 2) % 30}")
            except BaseException as exc:
                errors.append(exc)

        def saver():
            try:
                while not stop_flag.is_set():
                    save_cache(cache, self.file_path)
            except BaseException as exc:
                errors.append(exc)

        mutator_threads = [threading.Thread(target=mutator) for _ in range(4)]
        saver_thread = threading.Thread(target=saver)

        saver_thread.start()
        for t in mutator_threads:
            t.start()
        for t in mutator_threads:
            t.join()
        stop_flag.set()
        saver_thread.join()

        self.assertEqual(errors, [])
        restored = LRUCache(capacity=1)
        loaded, _ = load_cache(restored, self.file_path)
        self.assertTrue(loaded)
        self.assertLessEqual(len(restored), 20)
        self.assertEqual(restored.capacity, 20)


if __name__ == "__main__":
    unittest.main()

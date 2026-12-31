"""Unit tests for the core LRU cache and TTL support (Stages 1 and 2)."""

import time
import unittest
from unittest.mock import patch

from cache import DEFAULT_CAPACITY, LRUCache


class TestLRUCache(unittest.TestCase):
    def _list_keys_mru_to_lru(self, cache: LRUCache) -> list:
        """Walk forward from head sentinel to tail sentinel."""
        keys = []
        current = cache._head.next
        while current is not cache._tail:
            keys.append(current.key)
            current = current.next
        return keys

    def _list_keys_lru_to_mru(self, cache: LRUCache) -> list:
        """Walk backward from tail sentinel to head sentinel."""
        keys = []
        current = cache._tail.prev
        while current is not cache._head:
            keys.append(current.key)
            current = current.prev
        return keys

    def test_default_capacity_is_100(self):
        cache = LRUCache()
        self.assertEqual(DEFAULT_CAPACITY, 100)
        self.assertEqual(cache.capacity, 100)
        self.assertEqual(len(cache), 0)

    def test_invalid_capacity_raises_value_error(self):
        for bad_capacity in (0, -5, 2.5, True, False, "10", None):
            with self.subTest(capacity=bad_capacity):
                with self.assertRaises(ValueError):
                    LRUCache(bad_capacity)

    def test_put_and_get_basic(self):
        cache = LRUCache(capacity=3)
        cache.put("a", "1")
        cache.put("b", "2")
        self.assertEqual(cache.get("a"), "1")
        self.assertEqual(cache.get("b"), "2")
        self.assertIsNone(cache.get("missing"))

    def test_empty_string_value_is_preserved(self):
        cache = LRUCache(capacity=2)
        cache.put("empty", "")
        self.assertEqual(cache.get("empty"), "")
        self.assertEqual(cache.stats()["hits"], 1)
        self.assertEqual(cache.stats()["misses"], 0)

    def test_evicts_least_recently_used(self):
        cache = LRUCache(capacity=2)
        cache.put("a", "1")
        cache.put("b", "2")
        cache.put("c", "3")  # Should evict "a"

        self.assertIsNone(cache.get("a"))
        self.assertEqual(cache.get("b"), "2")
        self.assertEqual(cache.get("c"), "3")
        self.assertEqual(len(cache), 2)

    def test_get_refreshes_recency(self):
        cache = LRUCache(capacity=2)
        cache.put("a", "1")
        cache.put("b", "2")
        self.assertEqual(cache.get("a"), "1")  # "a" becomes MRU; "b" becomes LRU
        cache.put("c", "3")  # Should evict "b"

        self.assertIsNone(cache.get("b"))
        self.assertEqual(cache.get("a"), "1")
        self.assertEqual(cache.get("c"), "3")

    def test_put_update_keeps_size_and_moves_to_front(self):
        cache = LRUCache(capacity=2)
        cache.put("a", "1")
        cache.put("b", "2")
        cache.put("a", "updated")  # Update should not evict "b"

        self.assertEqual(len(cache), 2)
        self.assertEqual(cache.stats()["evictions"], 0)
        self.assertEqual(self._list_keys_mru_to_lru(cache), ["a", "b"])
        self.assertEqual(self._list_keys_lru_to_mru(cache), ["b", "a"])

        cache.put("c", "3")  # Should evict "b", not "a"
        self.assertIsNone(cache.get("b"))
        self.assertEqual(cache.get("a"), "updated")
        self.assertEqual(cache.get("c"), "3")

    def test_capacity_one(self):
        cache = LRUCache(capacity=1)
        cache.put("a", "1")
        cache.put("a", "2")
        self.assertEqual(cache.get("a"), "2")
        self.assertEqual(cache.stats()["evictions"], 0)

        cache.put("b", "3")
        self.assertIsNone(cache.get("a"))
        self.assertEqual(cache.get("b"), "3")
        self.assertEqual(cache.stats()["evictions"], 1)

        self.assertTrue(cache.delete("b"))
        self.assertEqual(len(cache), 0)
        self.assertEqual(self._list_keys_mru_to_lru(cache), [])
        self.assertEqual(self._list_keys_lru_to_mru(cache), [])

    def test_delete_head_middle_tail_and_missing(self):
        cache = LRUCache(capacity=3)
        cache.put("a", "1")
        cache.put("b", "2")
        cache.put("c", "3")
        # Order MRU -> LRU: c, b, a

        self.assertFalse(cache.delete("nope"))
        self.assertTrue(cache.delete("b"))  # middle
        self.assertEqual(self._list_keys_mru_to_lru(cache), ["c", "a"])
        self.assertEqual(self._list_keys_lru_to_mru(cache), ["a", "c"])

        self.assertTrue(cache.delete("c"))  # head (MRU)
        self.assertEqual(self._list_keys_mru_to_lru(cache), ["a"])
        self.assertEqual(self._list_keys_lru_to_mru(cache), ["a"])

        self.assertTrue(cache.delete("a"))  # tail (LRU)
        self.assertEqual(self._list_keys_mru_to_lru(cache), [])
        self.assertEqual(self._list_keys_lru_to_mru(cache), [])
        self.assertEqual(len(cache), 0)

    def test_delete_frees_capacity_without_eviction(self):
        cache = LRUCache(capacity=2)
        cache.put("a", "1")
        cache.put("b", "2")
        self.assertTrue(cache.delete("a"))
        cache.put("c", "3")

        self.assertEqual(cache.stats()["evictions"], 0)
        self.assertEqual(cache.get("b"), "2")
        self.assertEqual(cache.get("c"), "3")

    def test_stats_counters(self):
        cache = LRUCache(capacity=2)
        cache.put("a", "1")
        cache.put("b", "2")
        cache.get("a")       # hit 1
        cache.get("missing") # miss 1
        cache.put("c", "3")  # evicts "b" (eviction 1)
        cache.get("b")       # miss 2

        self.assertEqual(
            cache.stats(),
            {
                "keys": 2,
                "capacity": 2,
                "hits": 1,
                "misses": 2,
                "evictions": 1,
                "expired": 0,
            },
        )

    def test_ttl_returns_value_before_expiry_and_removes_on_expiry(self):
        cache = LRUCache(capacity=2)
        with patch("cache.time.time", return_value=100.0):
            cache.put("session", "abc", ttl=10)

        with patch("cache.time.time", return_value=109.9):
            self.assertEqual(cache.get("session"), "abc")

        with patch("cache.time.time", return_value=110.0):
            self.assertIsNone(cache.get("session"))

        # Confirm the expired entry was removed from both dict and linked list.
        self.assertEqual(len(cache), 0)
        self.assertEqual(self._list_keys_mru_to_lru(cache), [])
        self.assertEqual(self._list_keys_lru_to_mru(cache), [])
        self.assertEqual(cache.stats()["hits"], 1)
        self.assertEqual(cache.stats()["misses"], 1)
        self.assertEqual(cache.stats()["expired"], 1)

    def test_ttl_real_clock_expiry(self):
        cache = LRUCache(capacity=2)
        cache.put("temp", "value", ttl=0.05)
        self.assertEqual(cache.get("temp"), "value")
        time.sleep(0.08)
        self.assertIsNone(cache.get("temp"))
        self.assertEqual(len(cache), 0)
        self.assertEqual(cache.stats()["expired"], 1)

    def test_delete_expired_key_removes_it_and_returns_false(self):
        cache = LRUCache(capacity=2)
        with patch("cache.time.time", return_value=100.0):
            cache.put("otp", "1234", ttl=5)

        with patch("cache.time.time", return_value=105.0):
            self.assertFalse(cache.delete("otp"))

        self.assertEqual(len(cache), 0)
        self.assertEqual(self._list_keys_mru_to_lru(cache), [])
        self.assertEqual(cache.stats()["expired"], 1)

    def test_put_update_clears_or_replaces_ttl(self):
        cache = LRUCache(capacity=2)
        with patch("cache.time.time", return_value=100.0):
            cache.put("a", "1", ttl=5)
            cache.put("b", "2", ttl=5)

        # Updating "a" without TTL removes its expiry.
        with patch("cache.time.time", return_value=102.0):
            cache.put("a", "1-updated")
            # Updating "b" with a longer TTL extends its expiry to 122.0.
            cache.put("b", "2-updated", ttl=20)

        with patch("cache.time.time", return_value=110.0):
            self.assertEqual(cache.get("a"), "1-updated")
            self.assertEqual(cache.get("b"), "2-updated")

        with patch("cache.time.time", return_value=122.0):
            self.assertEqual(cache.get("a"), "1-updated")
            self.assertIsNone(cache.get("b"))
            self.assertEqual(cache.stats()["expired"], 1)

    def test_invalid_ttl_raises_and_does_not_modify_cache(self):
        cache = LRUCache(capacity=1)
        cache.put("keep", "yes")

        for bad_ttl in (0, -1, -0.1, True, False, "10", float("inf"), float("nan")):
            with self.subTest(ttl=bad_ttl):
                with self.assertRaises(ValueError):
                    cache.put("new", "val", ttl=bad_ttl)

        # Existing entry must remain untouched and no eviction occurred.
        self.assertEqual(cache.get("keep"), "yes")
        self.assertEqual(cache.stats()["evictions"], 0)
        self.assertEqual(len(cache), 1)

    def test_removing_expired_key_preserves_lru_order_of_live_keys(self):
        cache = LRUCache(capacity=3)
        with patch("cache.time.time", return_value=100.0):
            cache.put("oldest", "1")
            cache.put("middle", "2", ttl=5)
            cache.put("newest", "3")
        # Order MRU -> LRU: newest, middle, oldest

        with patch("cache.time.time", return_value=106.0):
            self.assertIsNone(cache.get("middle"))

        self.assertEqual(self._list_keys_mru_to_lru(cache), ["newest", "oldest"])
        self.assertEqual(self._list_keys_lru_to_mru(cache), ["oldest", "newest"])
        self.assertEqual(len(cache), 2)

    def test_key_without_ttl_does_not_expire(self):
        cache = LRUCache(capacity=2)
        with patch("cache.time.time", return_value=100.0):
            cache.put("forever", "stay")

        with patch("cache.time.time", return_value=999999.0):
            self.assertEqual(cache.get("forever"), "stay")
            self.assertEqual(cache.stats()["expired"], 0)


if __name__ == "__main__":
    unittest.main()

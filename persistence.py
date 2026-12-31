"""Atomic JSON persistence for the Mini Redis-style LRU cache (Stage 5)."""

import json
import math
import os
import tempfile

from cache import LRUCache


def _validate_snapshot_data(data) -> tuple[int, list[dict]]:
    """Validate the JSON structure before modifying the live cache."""
    if not isinstance(data, dict):
        raise ValueError("persistence file root must be a JSON object")

    if "capacity" not in data or "entries" not in data:
        raise ValueError("persistence file must contain 'capacity' and 'entries'")

    capacity = data["capacity"]
    if isinstance(capacity, bool) or not isinstance(capacity, int) or capacity <= 0:
        raise ValueError("saved 'capacity' must be a positive integer")

    raw_entries = data["entries"]
    if not isinstance(raw_entries, list):
        raise ValueError("saved 'entries' must be a JSON list")

    if len(raw_entries) > capacity:
        raise ValueError(
            f"saved entry count ({len(raw_entries)}) exceeds saved capacity ({capacity})"
        )

    seen_keys = set()
    validated_entries = []
    for index, entry in enumerate(raw_entries):
        if not isinstance(entry, dict):
            raise ValueError(f"entry at index {index} must be a JSON object")

        if "key" not in entry or "value" not in entry or "expires_at" not in entry:
            raise ValueError(
                f"entry at index {index} must contain 'key', 'value', and 'expires_at'"
            )

        key = entry["key"]
        if not isinstance(key, str):
            raise ValueError(f"entry key at index {index} must be a string")

        if key in seen_keys:
            raise ValueError(f"duplicate key '{key}' found at index {index}")
        seen_keys.add(key)

        expires_at = entry["expires_at"]
        if expires_at is not None:
            if isinstance(expires_at, bool) or not isinstance(expires_at, (int, float)):
                raise ValueError(
                    f"entry 'expires_at' at index {index} must be null or a finite number"
                )
            try:
                is_finite = math.isfinite(expires_at)
            except OverflowError as exc:
                raise ValueError(
                    f"entry 'expires_at' at index {index} is too large to be a valid timestamp"
                ) from exc
            if not is_finite:
                raise ValueError(
                    f"entry 'expires_at' at index {index} must be null or a finite number"
                )

        validated_entries.append(
            {
                "key": key,
                "value": entry["value"],
                "expires_at": expires_at,
            }
        )

    return capacity, validated_entries


def save_cache(cache: LRUCache, file_path: str) -> None:
    """Atomically save cache capacity, live entries, TTLs, and LRU order to JSON.

    How atomic saving works:
      1. Take a quick thread-safe snapshot in memory (lock is released before I/O).
      2. Write JSON to a temporary file in the *same directory* as file_path.
      3. Flush Python's buffer and call os.fsync() so bytes reach disk.
      4. Call os.replace(tmp_path, file_path) to atomically swap the file.

    If a crash or error happens mid-write, the previous file_path stays intact.
    """
    snapshot = cache.snapshot()
    abs_path = os.path.abspath(file_path)
    parent_dir = os.path.dirname(abs_path) or "."
    os.makedirs(parent_dir, exist_ok=True)

    tmp_path = None
    try:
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
        tmp_path = None
    finally:
        # Clean up the temp file if writing or replacing failed.
        if tmp_path is not None and os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass


def load_cache(cache: LRUCache, file_path: str) -> tuple[bool, str]:
    """Load saved cache state from JSON if available and valid.

    Returns (loaded_ok, status_message). Missing, corrupted, or invalid files
    never crash the server; the cache is left unchanged.
    """
    if not os.path.exists(file_path):
        return False, f"Persistence file '{file_path}' not found; starting with empty cache."

    try:
        with open(file_path, "r", encoding="utf-8") as handle:
            data = json.load(handle)
    except json.JSONDecodeError as exc:
        return False, f"Persistence file '{file_path}' contains corrupted JSON: {exc}"
    except OSError as exc:
        return False, f"Could not read persistence file '{file_path}': {exc}"

    try:
        capacity, entries = _validate_snapshot_data(data)
    except ValueError as exc:
        return False, f"Persistence file '{file_path}' has invalid data: {exc}"

    count = cache.restore(entries, capacity=capacity)
    return True, f"Loaded {count} live key(s) from '{file_path}' (capacity={capacity})."

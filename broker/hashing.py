"""Stable key -> partition routing.

Python's built-in ``hash`` is salted per process (PYTHONHASHSEED), which would
break reproducible routing across restarts and across the A/B runs.  We use a
fixed FNV-1a 32-bit digest instead.
"""

from __future__ import annotations

LEGACY_LOG = "legacy"


def fnv1a32(text: str) -> int:
    """Return the unsigned 32-bit FNV-1a hash of *text* (UTF-8 bytes)."""
    h = 2166136261
    for byte in text.encode("utf-8"):
        h ^= byte
        h = (h * 16777619) & 0xFFFFFFFF
    return h


def partition_log_id(key: str, partitions: int) -> str:
    """Deterministic new-partition log id for a business key."""
    if partitions <= 0:
        raise ValueError("partitions must be >= 1")
    return f"p{fnv1a32(key) % partitions}"


def is_new_log(log_id: str) -> bool:
    return log_id.startswith("p") and log_id[1:].isdigit()

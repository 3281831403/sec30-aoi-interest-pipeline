"""Bounded store in front of the counters.

The store keeps a small, evictable set of ``(family, value)`` answers so a
repeated probe does not read the counters again.  Keys are scoped by family:
the same value in two families never collides.  ``capacity`` 0 turns the store
off, 1 keeps only the most recent entry, and any larger value keeps a
least-recently-used window of that size.
"""

from __future__ import annotations

from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 30
HEADER = b"XCAIP1"


class Cache:
    """Bounded, value-and-family keyed store of counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        self._items = OrderedDict()

    @property
    def capacity(self):
        return self._capacity

    def _evict(self):
        while self._capacity and len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def lookup(self, kind, value, meter=None):
        if self._capacity == 0:
            bump(meter, "cache_misses")
            return None
        key = (kind, value)
        item = self._items.get(key)
        if item is None:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        self._items.move_to_end(key)
        return {"n": item["n"], "top": list(item["top"])}

    def store(self, kind, value, stat, meter=None):
        if self._capacity == 0:
            return
        key = (kind, value)
        self._items[key] = {"n": int(stat["n"]), "top": list(stat["top"])}
        self._items.move_to_end(key)
        self._evict()

    def peek(self, kind, value):
        item = self._items.get((kind, value))
        if item is None:
            return None
        return {"n": item["n"], "top": list(item["top"])}

    def clear(self):
        self._items.clear()

    def entries(self):
        rows = []
        for (kind, value), stat in self._items.items():
            rows.append((kind, value, int(stat["n"]), list(stat["top"])))
        return rows

    def dump(self, meter=None):
        """Compact, order-free encoding of the cached cells."""
        if not self._items:
            return b""
        keys = sorted("%s=%s" % (kind, value) for kind, value in self._items)
        return b"|" + "|".join(keys).encode("utf-8")

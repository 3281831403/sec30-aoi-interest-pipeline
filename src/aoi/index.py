"""Counted cells, one per family and value.

Every accepted record lands in one cell per family.  A cell keeps the total
count and the smallest identifiers it has seen (at most ``TOP``), so the
stored state is canonical: it does not depend on the order in which records
arrived and a probe can be answered without walking the whole feed.
"""

from __future__ import annotations

import bisect
import json

from . import ingest

KINDS = ingest.FACETS
TOP = ingest.MAX_HEAD
HEADER = b"AIP1"

key_of = ingest.key_of


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}

    def add(self, record, meter=None):
        identifier = record[ingest.ID_FIELD]
        for kind in KINDS:
            ingest.bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            heads = cell[1]
            bisect.insort(heads, identifier)
            if len(heads) > TOP:
                heads.pop()

    def entries(self):
        return len(self._stats)

    def keys(self):
        return list(self._stats)

    def examine(self, kind, value, meter=None):
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": int(cell[0]), "top": list(cell[1])}

    def dump(self, meter=None):
        """Canonical, order-free encoding of the counts.

        Only counts are written: identifier heads belong to answers, not to
        the exported ledger, and leaving them out keeps the ledger small and
        independent of ingest order.
        """
        payload = {}
        for kind in KINDS:
            rows = [[value, self._stats[(kind, value)][0]]
                    for value in sorted(
                        value for (family, value) in self._stats
                        if family == kind)]
            payload[kind] = rows
        return HEADER + json.dumps(
            payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        instance = cls()
        payload = json.loads(data[len(HEADER):].decode("utf-8"))
        for kind in KINDS:
            for value, n in payload.get(kind, ()):
                instance._stats[(kind, value)] = [int(n), []]
        return instance

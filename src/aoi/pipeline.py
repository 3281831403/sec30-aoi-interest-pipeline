"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

The pipeline folds a batch into the counters, answers the probes it is given
and writes one byte string for the whole state.  The snapshot is canonical:
its bytes depend on the accepted records only, never on how they were split
into batches or in which order they arrived.
"""

from __future__ import annotations

import hashlib

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"AIP1"


class Pipeline:
    """Model state for one batch."""

    def __init__(self, cache_capacity=cache_module.DEFAULT_CAPACITY):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index, cache_capacity)
        self._meter = {}
        self._reasons = {}
        self._answers = []

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        batch = ingest.ingest_batch(rows, self._meter)
        # Counters move, so anything the store still holds is stale: drop it
        # and let the next probe read the fresh counts.
        if batch["accepted"]:
            self._cache.clear()
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        for reason, count in batch["reasons"].items():
            ingest.bump(self._reasons, reason, count)
        refused = len(batch["rejected"])
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", len(batch["accepted"]))
        ingest.bump(self._meter, "refused", refused)
        return {"accepted": len(batch["accepted"]), "rejected": refused,
                "reasons": dict(batch["reasons"])}

    def query(self, requests):
        requests = list(requests)
        batch = ingest.request_batch(requests, self._meter)
        answers = query_module.answer_all(
            self._index, self._cache, batch["accepted"], self._meter)
        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "answered", len(answers))
        ingest.bump(self._meter, "requests_refused", len(batch["rejected"]))
        self._answers = answers
        return answers

    def metrics(self):
        return dict(self._meter)

    def refusal_reasons(self):
        return dict(self._reasons)

    def fingerprint(self, snapshot=None):
        data = self.snapshot() if snapshot is None else snapshot
        return hashlib.sha256(data).hexdigest()

    def snapshot(self):
        return HEADER + self._index.dump()

    def _summary(self, answers, snapshot, truth):
        return report_module.build(
            answers, truth, self.metrics(),
            {"reasons": self.refusal_reasons(),
             "cells": self._index.entries(),
             "fingerprint": self.fingerprint(snapshot)})

    def report(self, truth=None):
        snapshot = self.snapshot()
        summary = self._summary(self._answers, snapshot, truth)
        summary[report_module.BYTES] = len(snapshot)
        return summary


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = pipe._summary(answers, snapshot, truth)
    summary[report_module.BYTES] = len(snapshot)
    return {"answers": answers, "report": summary, "snapshot": snapshot,
            "bytes": len(snapshot)}

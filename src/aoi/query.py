"""Probe answering: turn canonical probes into counted answers.

Probes are grouped by the cell they read, so one read serves every probe that
asks for the same family and value.  The store answers a repeated probe
without touching the counters a second time.
"""

from __future__ import annotations

from .ingest import MAX_HEAD, bump


def cell_stat(index, cache, kind, value, meter=None):
    """Full ``{"n", "top"}`` for one cell, served from the store if possible.

    Work is counted per cell actually read, so a replay served entirely from
    the store costs no further reads.
    """
    stat = cache.lookup(kind, value, meter)
    if stat is None:
        bump(meter, "query_ops")
        bump(meter, "index_reads")
        stat = dict(index.examine(kind, value, meter))
        cache.store(kind, value, stat, meter)
    return stat


def answer(index, cache, request, meter=None):
    """Answer one canonical probe, going through the store."""
    stat = cell_stat(index, cache, request.get("facet"), request.get("key"), meter)
    want = request.get("want")
    if not isinstance(want, int) or isinstance(want, bool):
        want = 1
    return {"rid": request.get("rid"), "total": int(stat["n"]),
            "head": list(stat["top"][:min(want, MAX_HEAD)])}


def answer_all(index, cache, requests, meter=None):
    """Answer probes grouped by the cell they read, in input order."""
    cells = {}
    for request in requests:
        key = (request["facet"], request["key"])
        if key not in cells:
            cells[key] = cell_stat(index, cache, key[0], key[1], meter)
    answers = []
    for request in requests:
        stat = cells[(request["facet"], request["key"])]
        want = min(request["want"], MAX_HEAD)
        answers.append({"rid": request["rid"], "total": int(stat["n"]),
                        "head": list(stat["top"][:want])})
    return answers

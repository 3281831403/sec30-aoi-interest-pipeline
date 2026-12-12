"""Reporting: fold answers and counters into one summary mapping.

The summary carries the eighteen fields an operator watches.  Counters that a
strict intake keeps in the meter (``ingest_ops``, ``index_ops``,
``query_ops``, ``index_reads``) are surfaced here, and the refusal reasons are
folded into one breakdown whose parts add up to the number refused.
"""

from __future__ import annotations

FIELDS = ('events', 'landed', 'refused', 'refused_by_kind', 'probes', 'replies',
          'dropped', 'exact', 'exact_share', 'parse_cost', 'fold_cost',
          'probe_cost', 'reads', 'warm', 'cold', 'cells', 'fingerprint', 'bytes')

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def _share(matched, total):
    if not total:
        return 1.0
    return float(matched) / float(total)


def build(answers, truth=None, metrics=None, extra=None):
    """Build a full summary for ``answers``."""
    metrics = metrics or {}
    extra = extra or {}
    answers = list(answers)
    matched = 0
    for hit in answers:
        wanted = (truth or {}).get(hit.get("rid"))
        if wanted is None:
            continue
        if (int(hit["total"]) == int(wanted[0])
                and list(hit["head"]) == list(wanted[1])):
            matched += 1

    reasons = dict(extra.get("reasons") or {})
    summary = {
        SEEN: int(metrics.get("rows_seen", 0)),
        KEPT: int(metrics.get("accepted", 0)),
        DISCARDED: int(metrics.get("refused", 0)),
        REASONS: reasons,
        PROBES: int(metrics.get("requests_seen", 0)),
        ANSWERED: len(answers),
        REFUSED: int(metrics.get("requests_refused", 0)),
        MATCHED: matched,
        SHARE: _share(matched, len(answers)),
        INTAKE: int(metrics.get("ingest_ops", 0)),
        INDEX_COST: int(metrics.get("index_ops", 0)),
        PROBE_COST: int(metrics.get("query_ops", 0)),
        READS: int(metrics.get("index_reads", 0)),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        KEYS_FIELD: int(extra.get("cells", 0)),
        DIGEST: str(extra.get("fingerprint", "")),
        BYTES: 0,
    }
    return summary

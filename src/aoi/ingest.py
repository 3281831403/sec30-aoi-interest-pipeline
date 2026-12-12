"""Intake for the AOI 兴趣管理 pipeline.

Records are validated strictly and folded into one canonical mapping.  A
record that does not have every field, or that carries a value outside its
domain, is refused with a single reason; an accepted record is normalised so
that spelling (case and surrounding blanks) never splits one value into two.
"""

from __future__ import annotations

SCHEMA = ('cell', 'event', 'band', 'radius', 'members', 'fanout')
FACETS = ('event', 'band', 'radiusb', 'memb', 'loadb')
MAX_HEAD = 6
MAX_ID = 18
ID_FIELD = 'cell'
WORD_FIELD = 'event'
CODE_FIELD = 'band'

WORDS = ('enter', 'leave', 'update', 'swap', 'ping')
CODES = ('near', 'mid', 'far', 'edge')

RANGES = {
    'radius': (1, 8),
    'members': (0, 12),
    'fanout': (1, 64),
}

# Banded families: source field (or a small expression), edges, codes.
BANDS = {
    'radiusb': ('radius', (2, 4, 7), ('i0', 'i1', 'i2', 'i3')),
    'memb': ('members', (2, 6, 10), ('m0', 'm1', 'm2', 'm3')),
    'loadb': ('members+fanout', (5, 18, 40), ('k0', 'k1', 'k2', 'k3')),
}

FACET_POOLS = {
    'event': WORDS,
    'band': CODES,
    'radiusb': ('i0', 'i1', 'i2', 'i3'),
    'memb': ('m0', 'm1', 'm2', 'm3'),
    'loadb': ('k0', 'k1', 'k2', 'k3'),
}

# Refusal reasons.  Every refused record contributes exactly one category, so
# the per-category counts always add up to the number refused.
REASON_SHAPE = 'shape'
REASON_MISSING = 'missing'
REASON_ID = 'identifier'
REASON_EVENT = 'event'
REASON_BAND = 'band'
REASON_RADIUS = 'radius'
REASON_MEMBERS = 'members'
REASON_FANOUT = 'fanout'
REASON_FACET = 'facet'
REASON_KEY = 'key'
REASON_WANT = 'want'
REASON_DUPLICATE = 'duplicate'


class Rejected(ValueError):
    """Kept for callers that expect a refusal type."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _band(value, edges, codes):
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = BANDS.get(kind)
    if rule is None:
        return record[kind]
    source, edges, codes = rule
    if source.startswith('|'):
        left, right = source.strip('|').split('-')
        value = abs(record[left] - record[right])
    elif '+' in source:
        left, right = source.split('+')
        value = record[left] + record[right]
    else:
        value = record[source]
    return _band(value, edges, codes)


def _clean_id(raw):
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        raw = str(raw)
    if not isinstance(raw, str):
        return None
    value = raw.strip()
    if not value or len(value) > MAX_ID:
        return None
    if any(char.isspace() for char in value):
        return None
    return value


def canonical_record(raw, meter=None):
    """Return ``(record, None)`` for a good row, ``(None, reason)`` otherwise."""
    bump(meter, "ingest_ops")
    if not isinstance(raw, dict):
        return None, REASON_SHAPE
    for name in SCHEMA:
        if name not in raw or raw[name] is None:
            return None, REASON_MISSING

    cell = _clean_id(raw[ID_FIELD])
    if cell is None:
        return None, REASON_ID

    event = raw[WORD_FIELD]
    if not isinstance(event, str):
        return None, REASON_EVENT
    event = event.strip().lower()
    if event not in WORDS:
        return None, REASON_EVENT

    band = raw[CODE_FIELD]
    if not isinstance(band, str):
        return None, REASON_BAND
    band = band.strip().lower()
    if band not in CODES:
        return None, REASON_BAND

    numbers = {}
    for name in ('radius', 'members', 'fanout'):
        value = raw[name]
        if isinstance(value, bool) or not isinstance(value, int):
            return None, name
        low, high = RANGES[name]
        if value < low or value > high:
            return None, name
        numbers[name] = value

    record = {ID_FIELD: cell, WORD_FIELD: event, CODE_FIELD: band}
    record.update(numbers)
    return record, None


def normalize_record(raw, meter=None):
    """Copy one record into the canonical key set (``{}`` when refused)."""
    record, _reason = canonical_record(raw, meter)
    return record or {}


def canonical_request(raw, meter=None):
    """Return ``(request, None)`` for a good probe, ``(None, reason)``."""
    if not isinstance(raw, dict):
        return None, REASON_SHAPE

    rid = raw.get('rid')
    if rid is None:
        return None, REASON_MISSING
    if not isinstance(rid, str):
        return None, REASON_ID
    rid = rid.strip()
    if not rid or any(char.isspace() for char in rid):
        return None, REASON_ID

    facet = raw.get('facet')
    if facet is None:
        return None, REASON_MISSING
    if not isinstance(facet, str):
        return None, REASON_FACET
    facet = facet.strip().lower()
    if facet not in FACETS:
        return None, REASON_FACET

    key = raw.get('key')
    if key is None:
        return None, REASON_MISSING
    if not isinstance(key, str):
        return None, REASON_KEY
    key = key.strip().lower()
    if key not in FACET_POOLS[facet]:
        return None, REASON_KEY

    want = raw.get('want')
    if want is None:
        return None, REASON_MISSING
    if isinstance(want, bool) or not isinstance(want, int):
        return None, REASON_WANT
    if want < 1 or want > MAX_HEAD:
        return None, REASON_WANT

    return {"rid": rid, "facet": facet, "key": key, "want": want}, None


def normalize_request(raw, meter=None):
    """Copy one probe into the canonical key set (``{}`` when refused)."""
    request, _reason = canonical_request(raw, meter)
    return request or {}


def _tally(reasons, reason):
    reasons[reason] = reasons.get(reason, 0) + 1


def ingest_batch(rows, meter=None):
    """Read a batch of records, keeping only the good ones."""
    accepted = []
    rejected = []
    reasons = {}
    for raw in rows:
        record, reason = canonical_record(raw, meter)
        if record is None:
            rejected.append(reason)
            _tally(reasons, reason)
        else:
            accepted.append(record)
    return {"accepted": accepted, "rejected": rejected, "reasons": reasons}


def request_batch(requests, meter=None):
    """Read a batch of probes; duplicate identifiers are refused."""
    accepted = []
    rejected = []
    reasons = {}
    seen = set()
    for raw in requests:
        request, reason = canonical_request(raw, meter)
        if request is not None:
            if request["rid"] in seen:
                request, reason = None, REASON_DUPLICATE
            else:
                seen.add(request["rid"])
        if request is None:
            rejected.append(reason)
            _tally(reasons, reason)
        else:
            accepted.append(request)
    return {"accepted": accepted, "rejected": rejected, "reasons": reasons}

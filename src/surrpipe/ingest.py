"""Intake for the 投降表决与计票 pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: ('ballot', 'matchup', 'side', 'weight', 'cast', 'quorum').
``FACETS``
    The queryable families: ('matchup', 'side', 'weightb', 'castb', 'quorumb').
    The two spelled families are read with the record rule; the three folded
    families carry a published code set and never depend on how a record was
    spelled.
``normalize_record(raw, meter=None) -> dict``
    Canonical record with exactly the keys in :data:`SCHEMA`.  The identifier
    keeps its case, a spelled family loses surrounding blanks and case, a code
    family belongs to its published set and a numeric field is an integer inside
    its range.  Anything else raises :class:`Rejected`.
``normalize_request(raw, meter=None) -> dict``
    Canonical probe with ``rid``, ``facet``, ``key`` and ``want``; the key is
    folded through the same rule the family uses on records.
``ingest_batch(rows, meter=None, seen=None)`` / ``request_batch(requests, meter=None, seen=None)``
    Split one batch into parsed items and refused ones, keeping the position and
    the reason of every refusal.  A repeated identity -- ballot -- is refused as
    ``duplicate:ballot``.  Repeats are only visible through ``seen``, so callers
    that ingest several batches in a row must pass the same set.

Cost model
----------
A field costs one ``ingest_ops`` unit and a kept record one more for the
duplicate check.  Parsing a probe is not charged.
"""

from __future__ import annotations

import string

SCHEMA = ('ballot', 'matchup', 'side', 'weight', 'cast', 'quorum')
FACETS = ('matchup', 'side', 'weightb', 'castb', 'quorumb')
MAX_HEAD = 6
MAX_ID = 18
ID_FIELD = 'ballot'
IDENTITY = (('ballot',))

RULES = {
    'ballot': ('token', 18),
    'matchup': ('word', 16),
    'side': ('code', ('blue', 'red', 'coach', 'observer')),
    'weight': ('int', 1, 5),
    'cast': ('int', 0, 600),
    'quorum': ('int', 10, 40)
}
FACET_CODES = {
    'weightb': ('a0', 'a1', 'a2', 'a3'),
    'castb': ('t0', 't1', 't2', 't3'),
    'quorumb': ('q0', 'q1', 'q2', 'q3'),
}

_TOKEN = frozenset(string.ascii_letters + string.digits + "_-")
_WORD = frozenset(string.ascii_lowercase + string.digits + "_-")


class Rejected(ValueError):
    """Raised when a raw record or probe cannot be folded into its canonical form."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _token(value, field, limit):
    if not isinstance(value, str):
        raise Rejected("bad:" + field)
    text = value.strip()
    if not 1 <= len(text) <= limit:
        raise Rejected("bad:" + field)
    if any(char not in _TOKEN for char in text):
        raise Rejected("bad:" + field)
    return text


def _word(value, field, limit):
    if not isinstance(value, str):
        raise Rejected("bad:" + field)
    text = value.strip().lower()
    if not 1 <= len(text) <= limit:
        raise Rejected("bad:" + field)
    if any(char not in _WORD for char in text):
        raise Rejected("bad:" + field)
    return text


def _code(value, field, allowed):
    if not isinstance(value, str):
        raise Rejected("bad:" + field)
    text = value.strip().lower()
    if text not in allowed:
        raise Rejected("bad:" + field)
    return text


def _int(value, field, low, high):
    if isinstance(value, bool) or not isinstance(value, int):
        raise Rejected("bad:" + field)
    if not low <= value <= high:
        raise Rejected("bad:" + field)
    return int(value)


_PARSERS = {
    "token": lambda value, field, spec: _token(value, field, spec[1]),
    "word": lambda value, field, spec: _word(value, field, spec[1]),
    "code": lambda value, field, spec: _code(value, field, spec[1]),
    "int": lambda value, field, spec: _int(value, field, spec[1], spec[2]),
}


def _read(name, value):
    """Fold one raw value through the rule published for its field."""
    spec = RULES[name]
    return _PARSERS[spec[0]](value, name, spec)


def normalize_record(raw, meter=None):
    """Read one raw record field by field through its published rule."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        out[name] = _read(name, raw[name])
    return out


def _facet_value(field, value):
    if field in RULES:
        return _read(field, value)
    allowed = FACET_CODES.get(field)
    if allowed is None:
        raise Rejected("bad:facet")
    return _code(value, "key", allowed)


def normalize_request(raw, meter=None):
    """Read one raw probe field by field through its published rule."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    for name in ("rid", "facet", "key", "want"):
        if name not in raw:
            raise Rejected("missing:" + name)
    rid = _token(raw["rid"], "rid", MAX_ID)
    facet = _code(raw["facet"], "facet", FACETS)
    key = _facet_value(facet, raw["key"])
    want = _int(raw["want"], "want", 1, MAX_HEAD)
    return {"rid": rid, "facet": facet, "key": key, "want": want}


def _identity(item):
    return tuple(item[name] for name in IDENTITY)


def _split(items, fold, charge, identity, identity_of, seen=None):
    accepted = []
    rejected = []
    for position, raw in enumerate(items):
        try:
            item = fold(raw)
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
            continue
        mark = identity_of(item)
        if seen is not None:
            if mark in seen:
                rejected.append({"index": position,
                                 "reason": "duplicate:" + identity})
                continue
            seen.add(mark)
        charge()
        accepted.append(item)
    return {"accepted": accepted, "rejected": rejected}


def ingest_batch(rows, meter=None, seen=None):
    """Canonicalise a batch of records, dropping repeats and bad ones."""
    return _split(
        list(rows),
        lambda raw: normalize_record(raw, meter),
        lambda: bump(meter, "ingest_ops"),
        "ballot",
        _identity,
        seen,
    )


def request_batch(requests, meter=None, seen=None):
    """Canonicalise a batch of probes, dropping repeats and bad ones."""
    return _split(
        list(requests),
        lambda raw: normalize_request(raw, meter),
        lambda: None,
        "rid",
        lambda item: item["rid"],
        seen,
    )

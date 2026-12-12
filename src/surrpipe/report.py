"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    Every name a summary carries.  A summary that misses a name, or carries an
    extra one, is not a summary.
``COUNTER_MAP``
    Summary names filled straight from the pipeline counters.
``build(answers, truth=None, metrics=None) -> dict``
    ``truth`` maps a probe id to ``(total, head)``.  ``matched`` counts the
    answers that match it exactly and ``match_share`` is that count divided by
    the number of answers carrying a truth (``0.0`` when there are none).
    ``dropped_by_reason`` is the refusal breakdown by reason code.  ``digest``
    covers the answers in ``(rid, total, head)`` order, so two passes over the
    same answers agree however the probes arrived.
"""

from __future__ import annotations

import hashlib

FIELDS = ('cast', 'counted', 'dropped', 'dropped_by_reason', 'tallies', 'answered', 'refused', 'matched', 'match_share', 'intake_cost', 'index_cost', 'tally_cost', 'reads', 'warm', 'cold', 'cells', 'digest', 'bytes')

COUNTER_MAP = {'cast': 'rows_seen', 'counted': 'accepted', 'dropped': 'rejected', 'tallies': 'requests_seen', 'answered': 'answered', 'refused': 'refused', 'intake_cost': 'ingest_ops', 'index_cost': 'index_ops', 'tally_cost': 'query_ops', 'reads': 'index_reads', 'warm': 'cache_hits', 'cold': 'cache_misses'}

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


def _ratio(numerator, denominator):
    return float(numerator) / float(denominator) if denominator else 0.0


def _score(answers, truth):
    matched = 0
    seen = 0
    for item in answers:
        wanted = truth.get(item.get("rid"))
        if wanted is None:
            continue
        seen += 1
        if (int(item.get("total", 0)) == int(wanted[0])
                and list(item.get("head") or ()) == list(wanted[1])):
            matched += 1
    return matched, seen


def _digest(answers):
    lines = []
    for item in answers:
        head = ",".join(str(rid) for rid in item.get("head") or ())
        lines.append("%s\t%d\t%s" % (item.get("rid"), int(item.get("total", 0)), head))
    lines.sort()
    return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()


def build(answers, truth=None, metrics=None):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    answers = list(answers or ())
    matched, seen = _score(answers, truth or {})
    summary = {}
    for name, counter in COUNTER_MAP.items():
        summary[name] = int(metrics.get(counter, 0))
    summary[ANSWERED] = len(answers)
    summary[MATCHED] = matched
    summary[SHARE] = _ratio(matched, seen)
    summary[REASONS] = dict(metrics.get("reason_counts") or {})
    summary[KEYS_FIELD] = int(metrics.get("keys", 0))
    summary[DIGEST] = _digest(answers)
    summary[BYTES] = int(metrics.get("bytes", 0))
    return summary

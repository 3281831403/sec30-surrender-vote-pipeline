"""Probe answering: turn canonical probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    Every family value is read through the store first; a miss reads the
    counters and fills the store.  ``total`` is the number of indexed records
    sharing that family value and ``head`` the first ``want`` identifiers in
    dispatch order.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per probe, in input order.  ``cache=None`` reads the counters
    directly.  A bad probe is refused and leaves the other answers untouched.

Cost model
----------
A stored read costs one ``query_ops`` unit.  A miss costs one more unit and one
``index_reads`` unit.  A second pass over the same probes is answered from the
store, so it costs one unit per probe and no counter reads.
"""

from __future__ import annotations

from .ingest import bump


def answer(index, cache, request, meter=None):
    """Answer one canonical probe from the counters or the store."""
    kind = request["facet"]
    value = request["key"]
    want = int(request["want"])
    stat = None
    if cache is not None:
        stat = cache.lookup(kind, value, meter)
    if stat is None:
        bump(meter, "index_reads")
        bump(meter, "query_ops")
        stat = index.examine(kind, value)
        if cache is not None:
            cache.store(kind, value, stat)
    head = list(stat["top"])[:want]
    return {"rid": request["rid"], "total": int(stat["n"]), "head": head}


def answer_all(index, cache, requests, meter=None):
    """Answer every canonical probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]

"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

Contract
--------
``Pipeline()``
    Empty model.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Canonicalises one batch, folds the accepted records into the counters and
    counts refusals by reason.  Refused records never reach the model, and a
    ballot already kept by an earlier batch is refused again as
    ``duplicate:ballot``.
``Pipeline.query(requests) -> [answer, ...]``
    Canonicalises the probes, refuses the bad ones and returns one answer per
    accepted probe, in input order.
``Pipeline.snapshot() -> bytes``
    One deterministic byte string for the whole model state: counters, store
    and refusal breakdown, all in sorted order.
``Pipeline.metrics() -> dict``
    Counter mapping, including ``keys``, ``cached`` and ``bytes``.
``Pipeline.report(truth=None) -> dict``
    Summary of the last answer pass, with ``bytes`` filled from
    :meth:`snapshot`.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

import zlib

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"SD1"


class Pipeline:
    """Model state for one batch."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        self._meter = {}
        self._answers = []
        self._identities = set()
        self._reasons = {}
        self._refusals = {}

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def _count_reasons(self, rejected, tally=None):
        tally = self._reasons if tally is None else tally
        for item in rejected:
            reason = item["reason"]
            tally[reason] = tally.get(reason, 0) + 1

    def ingest(self, rows):
        rows = list(rows)
        batch = ingest.ingest_batch(rows, self._meter, self._identities)
        accepted = batch["accepted"]
        rejected = batch["rejected"]
        for record in accepted:
            self._index.add(record, self._meter)
        self._count_reasons(rejected)
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", len(accepted))
        ingest.bump(self._meter, "rejected", len(rejected))
        return {"accepted": len(accepted), "rejected": len(rejected)}

    def query(self, requests):
        requests = list(requests)
        batch = ingest.request_batch(requests, self._meter)
        accepted = batch["accepted"]
        self._count_reasons(batch["rejected"], self._refusals)
        self._answers = query_module.answer_all(
            self._index, self._cache, accepted, self._meter)
        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "answered", len(accepted))
        ingest.bump(self._meter, "refused", len(batch["rejected"]))
        return self._answers

    def snapshot(self):
        cells = self._index.dump_cells()
        cached = self._cache.dump_cells()
        payload = b"".join((
            len(cells).to_bytes(4, "big"), cells,
            len(cached).to_bytes(4, "big"), cached,
        ))
        return HEADER + zlib.compress(payload, 9)

    def metrics(self):
        counters = dict(self._meter)
        for name in ("rows_seen", "accepted", "rejected", "requests_seen",
                     "answered", "refused", "ingest_ops", "index_ops",
                     "query_ops", "index_reads", "cache_hits", "cache_misses"):
            counters.setdefault(name, 0)
        counters["reason_counts"] = dict(self._reasons)
        counters["refusal_counts"] = dict(self._refusals)
        counters["keys"] = self._index.entries()
        counters["cached"] = len(self._cache.entries())
        counters["bytes"] = len(self.snapshot())
        return counters

    def report(self, truth=None):
        summary = report_module.build(self._answers, truth, self.metrics())
        summary[report_module.BYTES] = len(self.snapshot())
        return summary


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = report_module.build(answers, truth, pipe.metrics())
    summary[report_module.BYTES] = len(snapshot)
    return {"answers": answers, "report": summary, "snapshot": snapshot, "bytes": len(snapshot)}

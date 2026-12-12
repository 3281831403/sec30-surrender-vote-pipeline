"""Public acceptance checks for sec30-surrender-vote-pipeline.

Every check builds a deterministic batch for this scene from one seed and
compares the delivered answers with independently computed ones and with the
published allowances.  The check names stay close to the goals: exactness, work,
size, agreement and the summary.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from corpus import (broken_requests, broken_rows, cell_count, exact_answers,
                    make_stream, quality)  # noqa: E402

import surrpipe  # noqa: E402
from surrpipe import report as report_module  # noqa: E402

ACC_MIN = 0.95
PROBE_OPS_MAX = 224
BYTES_MAX = 945
CACHE_CAPACITY = 32
SEED = 3301
ROWS = 300
PROBES = 150


def test_batch_accepts_and_refuses():
    feed, probes = make_stream(SEED, ROWS, PROBES)
    broken = broken_rows(16)
    pipe = surrpipe.Pipeline()
    result = pipe.ingest(feed[:120] + broken + feed[120:])
    assert result["accepted"] == len(feed), "accepted %s of %d" % (
        result["accepted"], len(feed))
    assert result["rejected"] == len(broken), "refused %s of %d" % (
        result["rejected"], len(broken))
    summary = pipe.report()
    assert summary[report_module.DISCARDED] == len(broken)
    assert sum(summary[report_module.REASONS].values()) == len(broken)
    assert summary[report_module.KEYS_FIELD] == cell_count(feed)
    answers = pipe.query(probes)
    assert len(answers) == len(probes), "answered %d of %d" % (len(answers), len(probes))


def test_answers_exact_and_affordable():
    feed, probes = make_stream(SEED + 13, ROWS, PROBES)
    wanted = exact_answers(feed, probes)
    out = surrpipe.run(feed, probes, wanted)
    _correct, accuracy = quality(out["answers"], wanted)
    summary = out["report"]
    assert accuracy >= ACC_MIN, "accuracy %.4f below %.2f" % (accuracy, ACC_MIN)
    assert summary[report_module.PROBE_COST] <= PROBE_OPS_MAX, "probe work %s above %d" % (
        summary[report_module.PROBE_COST], PROBE_OPS_MAX)


def test_snapshot_bounded_and_repeatable():
    feed, probes = make_stream(SEED + 26, ROWS, PROBES)
    wanted = exact_answers(feed, probes)
    first = surrpipe.run(feed, probes, wanted)
    second = surrpipe.run(list(reversed(feed)), probes, wanted)
    assert first["snapshot"] == second["snapshot"], "the stored state depends on row order"
    assert first["report"][report_module.BYTES] <= BYTES_MAX, "stored state %d bytes above %d" % (
        first["report"][report_module.BYTES], BYTES_MAX)
    assert first["report"][report_module.BYTES] == len(first["snapshot"])
    assert second["report"][report_module.BYTES] == len(second["snapshot"])


def test_cache_bounded_and_consistent():
    pipe = surrpipe.Pipeline()
    feed, probes = make_stream(SEED + 39, ROWS, PROBES)
    pipe.ingest(feed)
    pipe.query(probes)
    cached = pipe.cache.entries()
    assert cached, "the probe pass cached nothing"
    assert len(cached) <= CACHE_CAPACITY, "cache holds %d entries above %d" % (
        len(cached), CACHE_CAPACITY)
    for kind, value, n, top in cached:
        stat = pipe.index.examine(kind, value)
        assert (n, list(top)) == (stat["n"], list(stat["top"])), (
            "cached counters for %s=%s disagree with the counters" % (kind, value))
    for position in range(200):
        pipe.cache.store('matchup', "x%03d" % position, {"n": position, "top": []})
    assert len(pipe.cache.entries()) <= CACHE_CAPACITY, "cache grew past its capacity"


def test_summary_complete_and_order_free():
    feed, probes = make_stream(SEED + 52, ROWS, PROBES)
    wanted = exact_answers(feed, probes)
    forward = surrpipe.run(feed, probes, wanted)
    backward = surrpipe.run(feed, list(reversed(probes)), wanted)
    summary = forward["report"]
    for field in report_module.FIELDS:
        assert field in summary, "summary is missing %s" % field
    assert set(summary) == set(report_module.FIELDS), "summary carries extra names"
    assert summary[report_module.ANSWERED] == len(probes)
    assert summary[report_module.BYTES] == len(forward["snapshot"])
    first = {hit["rid"]: (int(hit["total"]), tuple(hit["head"])) for hit in forward["answers"]}
    second = {hit["rid"]: (int(hit["total"]), tuple(hit["head"])) for hit in backward["answers"]}
    assert first == second, "probe order changed the answers"


def test_refusals_are_isolated():
    feed, probes = make_stream(SEED + 65, ROWS, PROBES)
    wanted = exact_answers(feed, probes)
    pipe = surrpipe.Pipeline()
    pipe.ingest(feed)
    pipe.query(probes)
    before = pipe.snapshot()
    result = pipe.ingest(broken_rows(60))
    assert result == {"accepted": 0, "rejected": 60}
    assert pipe.snapshot() == before, "refused rows changed the stored state"
    summary = pipe.report(wanted)
    assert summary[report_module.DISCARDED] == 60
    assert summary[report_module.KEPT] == len(feed)
    assert sum(summary[report_module.REASONS].values()) == 60
    clean = {hit["rid"]: hit for hit in pipe.query(probes)}
    mixed = pipe.query(probes[:40] + broken_requests(24) + probes[40:])
    assert len(mixed) == len(probes)
    assert all(clean[hit["rid"]] == hit for hit in mixed)


def test_duplicates_and_cache_capacity():
    feed, _ = make_stream(SEED + 78, ROWS, PROBES)
    pipe = surrpipe.Pipeline()
    first = pipe.ingest(feed[:100])
    second = pipe.ingest(feed[90:110])
    assert first == {"accepted": 100, "rejected": 0}
    assert second == {"accepted": 10, "rejected": 10}
    assert pipe.metrics()["accepted"] == 110

    empty = surrpipe.cache.Cache(pipe.index, 0)
    empty.store("matchup", "opening", {"n": 1, "top": ["sv00000"]})
    assert empty.entries() == []

    latest = surrpipe.cache.Cache(pipe.index, 1)
    latest.store("matchup", "opening", {"n": 1, "top": ["sv00000"]})
    latest.store("side", "blue", {"n": 2, "top": ["sv00001"]})
    assert latest.entries() == [("side", "blue", 2, ["sv00001"])]


def test_encoding_round_trip():
    feed, probes = make_stream(SEED + 91, ROWS, PROBES)
    pipe = surrpipe.Pipeline()
    pipe.ingest(feed)
    pipe.query(probes)
    raw = pipe.index.dump()
    restored = surrpipe.index.Index.load(raw)
    assert restored.keys() == pipe.index.keys()
    assert restored.dump() == raw
    for kind, value in pipe.index.keys():
        assert restored.examine(kind, value) == pipe.index.examine(kind, value)
    cache_raw = pipe.cache.dump()
    rebuilt = surrpipe.cache.Cache.load(cache_raw, restored)
    assert rebuilt.entries() == pipe.cache.entries()

"""Bounded store in front of the counters.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store bound to one index, keeping at most ``capacity`` entries and dropping
    the entry that was read or written longest ago.  An entry filled before the
    index changed counts as absent.  A capacity of ``0`` keeps nothing, a
    capacity of ``1`` keeps only the entry stored most recently.  Entries are
    keyed by ``(kind, value)``, so the same value in two families never clobbers
    the other.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    One ``query_ops`` unit per call plus ``cache_hits`` / ``cache_misses``.
    Returns fresh copies.
``store(kind, value, stat, meter=None) -> None``
    Stores copies of ``stat`` stamped with the current index version.
``peek(kind, value) -> dict | None``
    Reads without touching the age order or the metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries in sorted ``(kind, value)`` order.
``dump() -> bytes``
    Deterministic encoding of :meth:`entries`.
"""

from __future__ import annotations

import zlib

from .index import _pack_cell, _unpack_cells
from .ingest import bump

DEFAULT_CAPACITY = 32
HEADER = b"SDC1"


class Cache:
    """Store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        self._items = {}
        self._order = {}
        self._clock = 0

    def _live(self, key):
        slot = self._items.get(key)
        if slot is None:
            return None
        if slot["version"] != getattr(self._index, "version", 0):
            self._items.pop(key, None)
            self._order.pop(key, None)
            return None
        return slot

    def _touch(self, key):
        self._clock += 1
        self._order[key] = self._clock

    def _evict(self):
        while len(self._items) > self._capacity:
            oldest = min(self._order, key=self._order.get)
            self._items.pop(oldest, None)
            self._order.pop(oldest, None)

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        slot = self._live((kind, value))
        if slot is None:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        self._touch((kind, value))
        return {"n": int(slot["stat"]["n"]), "top": list(slot["stat"]["top"])}

    def store(self, kind, value, stat, meter=None):
        if self._capacity == 0:
            return
        key = (kind, value)
        self._items[key] = {
            "stat": {"n": int(stat["n"]), "top": list(stat["top"])},
            "version": getattr(self._index, "version", 0),
        }
        self._touch(key)
        self._evict()

    def peek(self, kind, value):
        slot = self._live((kind, value))
        return None if slot is None else {
            "n": int(slot["stat"]["n"]), "top": list(slot["stat"]["top"])}

    def clear(self):
        self._items.clear()
        self._order.clear()

    def entries(self):
        out = []
        for (kind, value), slot in self._live_items():
            out.append((kind, value, int(slot["stat"]["n"]),
                        list(slot["stat"]["top"])))
        out.sort(key=lambda entry: (entry[0], entry[1]))
        return out

    def _live_items(self):
        for key in list(self._items):
            slot = self._live(key)
            if slot is not None:
                yield key, slot

    def dump(self, meter=None):
        return HEADER + zlib.compress(self.dump_cells(), 9)

    def dump_cells(self):
        """Uncompressed deterministic entry payload, sorted by key."""
        return b"".join(
            _pack_cell(kind, value, [n, [(0, rid) for rid in top]])
            for kind, value, n, top in self.entries())

    @classmethod
    def load(cls, data, index):
        if not data.startswith(HEADER):
            raise ValueError("bad cache header")
        instance = cls(index)
        for kind, value, n, head in _unpack_cells(zlib.decompress(data[len(HEADER):]), 0):
            instance.store(kind, value, {"n": n, "top": [rid for _rank, rid in head]})
        return instance

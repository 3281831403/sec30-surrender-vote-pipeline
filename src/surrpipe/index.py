"""Counted cells, one per family and value.

Contract
--------
``KINDS``
    Ordered tuple of the queryable families: [matchup, side, weightb, castb, quorumb].
``BANDS``
    For each folded family the source field, the fold edges and the published
    codes.  The third folded family is folded over weight * quorum.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family.  A folded family
    goes through its published fold, so a key never depends on how the record was
    spelled.
``RANK_FIELD`` / ``RANK_SIGN``
    The published dispatch order: cast lowest first, then the identifier.
``TOP``
    Number of leading identifiers a key keeps; equal to the largest accepted
    result size.
``Index.add(record, meter=None) -> None``
    Folds one canonical record into the counters: one ``index_ops`` unit per
    family and one ``version`` step per record.  A key keeps the ``TOP`` best
    ranked identifiers, best first.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    ``{"n": 0, "top": []}`` for a key that was never seen.  Returns a fresh
    mapping and a fresh list.
``Index.entries() -> int`` / ``Index.keys() -> [(kind, value), ...]``
    Number of stored keys and the sorted key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Deterministic encoding: keys in sorted order, counters and the ranked head
    only.  The same payload is produced however the records arrived, and a
    loaded index answers exactly like the one it came from.
"""

from __future__ import annotations

import zlib

from .ingest import ID_FIELD, bump

KINDS = ('matchup', 'side', 'weightb', 'castb', 'quorumb')
TOP = 6
HEADER = b"SDI1"

BANDS = {
    'weightb': ('weight', (2, 3, 5), ('a0', 'a1', 'a2', 'a3')),
    'castb': ('cast', (60, 300, 450), ('t0', 't1', 't2', 't3'))
}
CMP_KIND = 'quorumb'
CMP_MODE = 'mul'
CMP_FIELDS = ('weight', 'quorum')
CMP_EDGES = (20, 60, 140)
CMP_CODES = ('q0', 'q1', 'q2', 'q3')

RANK_FIELD = 'cast'
RANK_SIGN = 1

_KIND_INDEX = {kind: position for position, kind in enumerate(KINDS)}


def _band(value, edges, codes):
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = BANDS.get(kind)
    if rule is not None:
        source, edges, codes = rule
        return _band(int(record[source]), edges, codes)
    if kind == CMP_KIND:
        if CMP_MODE == "mul":
            value = int(record[CMP_FIELDS[0]]) * int(record[CMP_FIELDS[1]])
        else:
            value = int(record[CMP_FIELDS[0]]) + int(record[CMP_FIELDS[1]])
        return _band(value, CMP_EDGES, CMP_CODES)
    if kind not in _KIND_INDEX:
        raise KeyError(kind)
    return record[kind]


def rank_of(record):
    """Published dispatch rank of one record, identifier included."""
    return (RANK_SIGN * int(record[RANK_FIELD]), record[ID_FIELD])


def _offer(head, record):
    """Keep the ``TOP`` best ranked identifiers, best first."""
    entry = rank_of(record)
    for _rank, known in head:
        if known == entry[1]:
            return
    if len(head) < TOP:
        head.append(entry)
        head.sort()
    elif entry < head[-1]:
        head[-1] = entry
        head.sort()


def _pack_cell(kind, value, cell):
    """One cell as bytes: kind, value, counter, ranked head."""
    encoded_value = value.encode("utf-8")
    return b"".join((
        bytes((_KIND_INDEX[kind], len(encoded_value))),
        encoded_value,
        int(cell[0]).to_bytes(3, "big"),
        bytes((len(cell[1]),)),
        b"".join(bytes((len(rid),)) + rid.encode("utf-8")
                 for _rank, rid in cell[1]),
    ))


def _unpack_cells(payload, position):
    """Read cells until the payload ends."""
    cells = []
    end = len(payload)
    kinds = KINDS
    while position < end:
        kind = kinds[payload[position]]
        size = payload[position + 1]
        position += 2
        value = payload[position:position + size].decode("utf-8")
        position += size
        n = int.from_bytes(payload[position:position + 3], "big")
        position += 3
        kept = payload[position]
        position += 1
        head = []
        for _slot in range(kept):
            size = payload[position]
            position += 1
            head.append((0, payload[position:position + size].decode("utf-8")))
            position += size
        cells.append((kind, value, n, head))
    return cells


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}
        self.version = 0

    def add(self, record, meter=None):
        bump(meter, "index_ops", len(KINDS))
        for kind in KINDS:
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            _offer(cell[1], record)
        self.version += 1

    def entries(self):
        return len(self._stats)

    def keys(self):
        return sorted(self._stats)

    def examine(self, kind, value, meter=None):
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": int(cell[0]), "top": [rid for _rank, rid in cell[1]]}

    def dump_cells(self):
        """Uncompressed deterministic cell payload, sorted by key."""
        return b"".join(_pack_cell(kind, value, self._stats[(kind, value)])
                        for kind, value in sorted(self._stats)
                        if kind in _KIND_INDEX)

    def dump(self, meter=None):
        return HEADER + zlib.compress(self.dump_cells(), 9)

    @classmethod
    def load_cells(cls, payload):
        instance = cls()
        for kind, value, n, head in _unpack_cells(payload, 0):
            instance._stats[(kind, value)] = [int(n), list(head)]
        return instance

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        return cls.load_cells(zlib.decompress(data[len(HEADER):]))

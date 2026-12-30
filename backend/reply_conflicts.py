"""Read-only surveillance reply diagnostics. DF17 is reserved for independent checks."""
from bisect import bisect_left
from collections import Counter
from operator import attrgetter
from typing import NamedTuple

import numpy as np

from beast_clock import TICKS_PER_S, TimingRef

_PAIR_TICKS = 6  # half a microsecond at 12 MHz
_WINDOW = 2 * TICKS_PER_S
# The other copy can lie across the block edge. Its most distant
# reference must itself be checked for a competing copy.
_MARGIN = _WINDOW + 2 * _PAIR_TICKS
_REORDER = TICKS_PER_S // 20
_MAX_BUFFER = 100_000
_SURVEILLANCE = (0, 4, 16, 20)


class Reply(NamedTuple):
    frame: int
    epoch: int
    ticks: int
    address: int
    altitude: int
    raw: bytes

    @classmethod
    def accepted(cls, frame: int, timing: TimingRef | None, raw: bytes, decoded: dict):
        """Only call after local message acceptance, using the original wire bytes."""
        df = decoded['df']
        if (timing is None or df not in _SURVEILLANCE or decoded.get('correctedbits') != 0
                or 'baro_alt' not in decoded or len(raw) != (7 if df < 16 else 14)
                or raw[0] >> 3 != df or raw[3] & 0x40 or not (raw[2] & 31 or raw[3])):
            return None
        return cls(frame, timing[0], timing[2], decoded['addr'], decoded['baro_alt'], raw)


def _copies(a, b):
    if a.address == b.address or a.raw[0] >> 3 != b.raw[0] >> 3:
        return False
    # A parity-only discrepancy leaves all data intact. Also allow a few
    # changed bits in the full frame, including a possible change of Q.
    return (a.raw[:-3] == b.raw[:-3]
            or (int.from_bytes(a.raw, 'big') ^ int.from_bytes(b.raw, 'big')).bit_count() <= 4)


def _references(addresses, peers):
    """Nearest unpaired rows on each side in stable, per-address time order."""
    order = addresses.argsort(kind='stable')
    eligible = np.ones(len(order), dtype=bool)
    eligible[list(peers)] = False
    anchors = eligible[order]
    # Count eligible rows through each position. The previous reference
    # excludes the current row, the next one skips it if it is eligible.
    rank = np.cumsum(anchors)
    # Both ends of the lookup (-1 and len(indices)-1) map to missing.
    indices = np.append(order[anchors], -1)
    before = np.empty_like(order)
    after = np.empty_like(order)
    before[order] = indices[rank - anchors - 1]
    after[order] = indices[rank]
    # Don't cross address boundaries when the nearest anchor is elsewhere.
    before[addresses[before] != addresses] = -1
    after[addresses[after] != addresses] = -1
    return before, after


class ReplyConflicts:
    """Streaming, bounded, with two seconds of context on either side.

    Score two-second blocks with overlapping margins. Only the centre emits
    events, even for a pair spanning a block boundary. No tracker state is used.
    """

    def __init__(self, *, details=True):
        self._details = details
        self.counts = Counter()
        self._buffer = []
        self._epoch = None
        self._latest = 0
        self._start = 0

    def add(self, reply: Reply) -> list[dict]:
        events = []
        if self._epoch != reply.epoch:
            events = self.finish()
            self._epoch = reply.epoch
            self._start = reply.ticks - _REORDER
            self._latest = reply.ticks
        if reply.ticks < self._latest - _REORDER:
            self.counts['late'] += 1
            return events
        if reply.ticks > self._latest:
            self._latest = reply.ticks
        while self._latest > self._start + _WINDOW + _MARGIN + _REORDER:
            if not self._buffer:
                self._start = self._latest - _REORDER
                break
            events.extend(self._score(self._start + _WINDOW))
            self._start += _WINDOW
            # _score leaves the buffer in stable tick order.
            keep = bisect_left(self._buffer, self._start - _MARGIN, key=attrgetter("ticks"))
            del self._buffer[:keep]
        if len(self._buffer) >= _MAX_BUFFER:
            self.counts['overflow'] += 1
            return events
        self._buffer.append(reply)
        return events

    def finish(self) -> list[dict]:
        events = self._score(self._latest + 1) if self._buffer else []
        self._buffer.clear()
        self._epoch = None
        return events

    def _score(self, end):
        rows = self._buffer
        rows.sort(key=attrgetter("ticks"))
        n = len(rows)
        ticks = np.fromiter(map(attrgetter("ticks"), rows), np.int64, n)
        start, stop = ticks.searchsorted([self._start, end]).tolist()
        # A stuck or coarsely quantized clock can create a huge clique.
        if np.any(ticks[32:] - ticks[:-32] <= _PAIR_TICKS):
            self.counts['crowded'] += stop - start
            return []
        if start == stop:
            return []

        peers = {}
        # Only inspect wire bytes where adjacent timestamps are close enough.
        for i in (np.flatnonzero(np.diff(ticks) <= _PAIR_TICKS) + 1).tolist():
            j = i - 1
            while j >= 0 and rows[i].ticks - rows[j].ticks <= _PAIR_TICKS:
                if _copies(rows[i], rows[j]):
                    peers.setdefault(i, []).append(j)
                    peers.setdefault(j, []).append(i)
                j -= 1

        addresses = np.fromiter(map(attrgetter("address"), rows), np.uint32, n)
        alt = np.fromiter(map(attrgetter("altitude"), rows), np.int64, n)
        before, after = _references(addresses, peers)
        # -1 denotes a missing reference. Its placeholder value is masked
        # out by valid, including at the beginning and end of an epoch.
        left, right = alt[before], alt[after]
        dt1, dt2 = ticks - ticks[before], ticks[after] - ticks
        valid = ((before >= 0) & (after >= 0)
                 & (dt1 > _PAIR_TICKS) & (dt1 <= _WINDOW)
                 & (dt2 > _PAIR_TICKS) & (dt2 <= _WINDOW)
                 & (np.abs(left - right) <= 100))
        d1, d2 = np.abs(alt - left), np.abs(alt - right)
        consistent = valid & (d1 <= 100) & (d2 <= 100)
        contradiction = valid & (d1 > 300) & (d2 > 300)
        scored = stop - start
        agree = int(np.count_nonzero(consistent[start:stop]))
        conflict = int(np.count_nonzero(contradiction[start:stop]))
        self.counts['scored'] += scored
        if agree:
            self.counts['consistent'] += agree
        if conflict:
            self.counts['contradiction'] += conflict
        if scored > agree + conflict:
            self.counts['unknown'] += scored - agree - conflict

        events = []
        selected = contradiction.copy()
        selected[list(peers)] = True
        for i in (np.flatnonzero(selected[start:stop]) + start).tolist():
            r = rows[i]
            verdict = 'outlier'
            if i in peers:
                verdict = 'unresolved'
                if len(peers[i]) == 1:
                    j = peers[i][0]
                    if len(peers[j]) == 1:
                        if contradiction[i] and consistent[j]:
                            verdict = 'suspect'
                        elif consistent[i] and contradiction[j]:
                            verdict = 'supported'
            self.counts[verdict] += 1
            if not self._details:
                continue
            context = 'consistent' if consistent[i] else 'contradiction' if contradiction[i] else 'unknown'
            events.append(dict(
                frame=r.frame, epoch=r.epoch, ticks=r.ticks, address=f'{r.address:06X}',
                df=r.raw[0] >> 3, altitude=r.altitude, increment=25 if r.raw[3] & 16 else 100,
                verdict=verdict, pair=i in peers, context=context,
                before=rows[before[i]].altitude if before[i] >= 0 else None,
                after=rows[after[i]].altitude if after[i] >= 0 else None,
                copies=[dict(frame=rows[j].frame, ticks=rows[j].ticks - r.ticks,
                             payload_equal=r.raw[:-3] == rows[j].raw[:-3],
                             q_changed=bool((r.raw[3] ^ rows[j].raw[3]) & 16))
                        for j in peers.get(i, ())],
            ))
        return events

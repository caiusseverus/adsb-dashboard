"""Read-only surveillance reply diagnostics. DF17 is reserved for independent checks."""
from collections import Counter
from operator import attrgetter
from typing import NamedTuple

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


def _context(reply, before, after):
    if before is None or after is None:
        return 'unknown'
    if (not _PAIR_TICKS < reply.ticks - before.ticks <= _WINDOW
            or not _PAIR_TICKS < after.ticks - reply.ticks <= _WINDOW
            or abs(before.altitude - after.altitude) > 100):
        return 'unknown'
    left = abs(reply.altitude - before.altitude)
    right = abs(reply.altitude - after.altitude)
    if left <= 100 and right <= 100:
        return 'consistent'
    if left > 300 and right > 300:
        return 'contradiction'
    return 'unknown'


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
        self._latest = max(self._latest, reply.ticks)
        while self._latest > self._start + _WINDOW + _MARGIN + _REORDER:
            if not self._buffer:
                self._start = self._latest - _REORDER
                break
            events.extend(self._score(self._start + _WINDOW))
            self._start += _WINDOW
            self._buffer = [r for r in self._buffer if r.ticks >= self._start - _MARGIN]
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
        rows = sorted(self._buffer, key=attrgetter("ticks"))
        peers = {}
        for i, r in enumerate(rows):
            # A stuck or coarsely quantized clock can put thousands of
            # messages on one tick. Abstain rather than building a clique.
            if i >= 32 and r.ticks - rows[i - 32].ticks <= _PAIR_TICKS:
                self.counts['crowded'] += sum(self._start <= row.ticks < end for row in rows)
                return []
            j = i - 1
            while j >= 0 and r.ticks - rows[j].ticks <= _PAIR_TICKS:
                if _copies(r, rows[j]):
                    peers.setdefault(i, []).append(j)
                    peers.setdefault(j, []).append(i)
                j -= 1

        # Never let another copy in a collision supply the altitude reference.
        before, after = [None] * len(rows), [None] * len(rows)
        for refs, indices in ((before, range(len(rows))), (after, reversed(range(len(rows))))):
            last = {}
            for i in indices:
                r = rows[i]
                refs[i] = last.get(r.address)
                if i not in peers:
                    last[r.address] = r

        events = []
        for i, r in enumerate(rows):
            if not self._start <= r.ticks < end:
                continue
            self.counts['scored'] += 1
            context = _context(r, before[i], after[i])
            self.counts[context] += 1
            if i in peers:
                verdict = 'unresolved'
                if len(peers[i]) == 1:
                    j = peers[i][0]
                    other = _context(rows[j], before[j], after[j])
                    if len(peers[j]) == 1 and {context, other} == {'consistent', 'contradiction'}:
                        verdict = 'suspect' if context == 'contradiction' else 'supported'
            elif context == 'contradiction':
                verdict = 'outlier'
            else:
                continue
            self.counts[verdict] += 1
            if not self._details:
                continue
            events.append(dict(
                frame=r.frame, epoch=r.epoch, ticks=r.ticks, address=f'{r.address:06X}',
                df=r.raw[0] >> 3, altitude=r.altitude, increment=25 if r.raw[3] & 16 else 100,
                verdict=verdict, pair=i in peers, context=context,
                before=before[i].altitude if before[i] else None,
                after=after[i].altitude if after[i] else None,
                copies=[dict(frame=rows[j].frame, ticks=rows[j].ticks - r.ticks,
                             payload_equal=r.raw[:-3] == rows[j].raw[:-3],
                             q_changed=bool((r.raw[3] ^ rows[j].raw[3]) & 16))
                        for j in peers.get(i, ())],
            ))
        return events

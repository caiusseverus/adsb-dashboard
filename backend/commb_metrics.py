"""Local Comm-B counters. The decoder owns the open minute under the aircraft lock."""
from collections import deque
from dataclasses import dataclass, field
from itertools import combinations
from threading import Lock
import time

import config
from commb_examples import Examples

# commb_format_t 0..10, in BDS 1,7 wire order (bit 1 is the MSB).
_HEARD = (0, 0, 0, 0, 0, 1 << 17, 0, 1 << 15, 1 << 8, 1, 1 << 11)
COMPARABLE_BITS = frozenset(25 - mask.bit_length() for mask in _HEARD if mask)
# Only overlap replies need pair counts. Precompute the small set of possible masks.
_PAIRS = tuple(tuple(combinations((i for i in range(9) if mask & (1 << i)), 2))
               for mask in range(512))
_MAX_ADDRESSES = 4096


@dataclass(slots=True)
class Counts:
    # skipped, empty, no match, top tie, multiple with winner, single
    outcomes: list[int] = field(default_factory=lambda: [0] * 6)
    wins: list[int] = field(default_factory=lambda: [0] * 8)
    skips: list[int] = field(default_factory=lambda: [0] * 3)
    missing: int = 0
    pairs: dict[tuple[int, int], list[int]] = field(default_factory=dict)


@dataclass(slots=True)
class Minute:
    ts: int
    elapsed: int
    by_df: dict[int, Counts] = field(default_factory=lambda: {20: Counts(), 21: Counts()})
    # reports, ever advertised, always advertised, heard
    addresses: dict[int, list[int]] = field(default_factory=dict)
    overflow: bool = False


class CommBMetrics:
    def __init__(self, supported: bool):
        self.supported = supported and config.COMMB_DIAGNOSTICS
        self.examples = None
        if self.supported:
            import decode_cffi
            if getattr(decode_cffi, "COMMB_INSPECT_AVAILABLE", False):
                self.examples = Examples()
        self.current = Minute(0, 0)
        self._started = int(time.time())
        self._last = -1
        self._pending = deque()
        self._lock = Lock()
        self.lost_minutes = 0

    @property
    def available(self):
        # Saved ingest settings load after construction.
        return self.supported and config.INGEST_MODE != "readsb"

    def add(self, df: int, addr: int, word: int) -> tuple | None:
        minute = self.current
        counts = minute.by_df[df]
        if not word:
            counts.missing += 1
            return
        kind = (word >> 18) & 15
        positive = word & 511
        skip = (word >> 22) & 3
        if skip:
            counts.skips[skip - 1] += 1
            outcome = 0
        elif kind < 3:
            outcome = (2, 3, 1)[kind]
        else:
            counts.wins[kind - 3] += 1
            outcome = 4 if positive.bit_count() > 1 else 5
        counts.outcomes[outcome] += 1
        pairs = _PAIRS[positive]
        if pairs:
            top = (word >> 9) & 511
            for pair in pairs:
                cell = counts.pairs.get(pair)
                if cell is None:
                    cell = counts.pairs[pair] = [0, 0]
                cell[0] += 1
                if pair in _PAIRS[top]:
                    cell[1] += 1

        row = minute.addresses.get(addr)
        if row is None:
            if len(minute.addresses) >= _MAX_ADDRESSES:
                minute.overflow = True
                return
            row = minute.addresses[addr] = [0, 0, 0, 0]
        if kind == 4:
            mask = (word >> 24) & 0xffffff
            row[2] = row[2] & mask if row[0] else mask
            row[1] |= mask
            row[0] += 1
        else:
            row[3] |= _HEARD[kind]
        return pairs

    def reset(self, now: int) -> None:
        self.current = Minute(0, 0)
        self._started = now

    def close(self, ts: int, elapsed: int) -> None:
        minute = self.current
        self.reset(ts + 60)
        if not self.available or ts <= self._last:
            return
        self._last = ts
        if self.examples is not None:
            self.examples.expire(ts + elapsed)
        minute.ts, minute.elapsed = ts, elapsed
        with self._lock:
            # Never evict the head while it is being committed. Gaps remain visible.
            if len(self._pending) >= 5:
                self.lost_minutes += 1
            else:
                self._pending.append(minute)

    def close_for_shutdown(self) -> None:
        now = int(time.time())
        ts = self._started // 60 * 60
        self.close(ts, min(60, max(1, now - self._started + 1)))

    def peek(self) -> Minute | None:
        with self._lock:
            return self._pending[0] if self._pending else None

    def ack(self, minute: Minute) -> None:
        with self._lock:
            if self._pending and self._pending[0] is minute:
                self._pending.popleft()

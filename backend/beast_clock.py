"""Turn the receiver's message counter into a time that never jumps.

Beast messages carry a 48-bit, 12 MHz counter. It wraps after 271 days and
starts again whenever the receiver program does.
"""

import logging
from typing import TypedDict


class RadarClock(TypedDict):
    """Wire v1: one primary Beast 48-bit, 12 MHz clock, native + bridged ticks."""
    v: int
    src: str  # stable across socket reconnects, new for a new clock instance
    epoch: int
    raw: int
    ticks: int


RadarReply = (tuple[int, int, str | int, float | None]
              | tuple[int, int, str | int, float | None, RadarClock])
WorkerReply = (tuple[float, int, int, float | None]
               | tuple[float, int, int, float | None, RadarClock])


TICKS_PER_US = 12
TICKS_PER_S = TICKS_PER_US * 1_000_000
MLAT_TS_MARKER = int.from_bytes(b"\xff\x00MLAT", "big")
# readsb's value for aircraft relayed from a 978 MHz (UAT) receiver.
UAT_TS_MARKER = MLAT_TS_MARKER + 1
# Timestamps that are not receiver time. Zero means the source had none.
UNTIMED = frozenset({0, MLAT_TS_MARKER, UAT_TS_MARKER})
_MODULUS = 1 << 48
_HALF = _MODULUS // 2
# Messages can arrive a little out of order. A larger step back is a restart.
MAX_LATE_US = 30_000_000
_MAX_LATE_TICKS = MAX_LATE_US * TICKS_PER_US
# After a new connection a step back means the receiver started again, also when
# it had run for less than that. Until its counter has caught up, allow only this.
_MAX_LATE_NEW_CONNECTION_TICKS = TICKS_PER_S
# A held-up feed catches up at once, but never overtakes local time. Allow for
# a backlog at the first message and for the two clocks drifting apart.
_MAX_LEAD_TICKS = 120 * TICKS_PER_S

# (epoch, whole microseconds, full-resolution ticks) from _timing_arrival_ref.
# Only full receiver ticks in a common epoch describe a measured interval.
TimingRef = tuple[int, int, int]


def measurement_interval(current: TimingRef | None, previous: TimingRef | None,
                          fallback_s: float | None) -> float | None:
    if current is not None and previous is not None and current[0] == previous[0]:
        return (current[2] - previous[2]) / TICKS_PER_S
    return fallback_s



log = logging.getLogger(__name__)


class BeastClock:
    """Ticks since the first message, continued by local time over a restart.

    After a restart the time is out by the difference in delivery delay,
    normally tens of milliseconds. Not thread-safe.
    """

    def __init__(self) -> None:
        self.epoch = 0  # goes up by one at each restart
        self._raw: int | None = None
        self._ticks = 0
        self._local_ticks = 0
        self._lead = 0  # furthest the counter has been ahead of local time
        self._max_late = _MAX_LATE_TICKS

    def newest(self) -> TimingRef:
        """The latest time read. The feed can be late: against this, a message's age is not."""
        return self.epoch, self._ticks // TICKS_PER_US, self._ticks

    def reconnected(self) -> None:
        """The next message comes over a new connection to the receiver."""
        self._max_late = _MAX_LATE_NEW_CONNECTION_TICKS

    def read(self, raw: int, now_s: float) -> int:
        """Return the time of a message handled at monotonic time `now_s`."""
        raw &= _MODULUS - 1
        local_ticks = int(now_s * TICKS_PER_S)
        if self._raw is None:
            self._lead = -local_ticks
        else:
            step = raw - self._raw
            if step < -_HALF:
                step += _MODULUS
            elif step > _HALF:
                step -= _MODULUS
            ticks = self._ticks + step
            lead = ticks - local_ticks
            if step < -self._max_late or lead > self._lead + _MAX_LEAD_TICKS:
                ticks = self._ticks + max(0, local_ticks - self._local_ticks)
                self._lead = ticks - local_ticks
                self.epoch += 1
                log.warning(
                    "receiver clock restarted (counter moved %+.1f s); continuing after %.1f s",
                    step / TICKS_PER_S, (ticks - self._ticks) / TICKS_PER_S,
                )
            elif step < 0:
                # Keep the message's time, but measure future lateness and
                # restart gaps from the newest receiver tick, not this one.
                return max(0, ticks)
            elif lead > self._lead:
                self._lead = lead
            self._ticks = ticks
        self._max_late = _MAX_LATE_TICKS
        self._raw = raw
        self._local_ticks = local_ticks
        # Only a message older than the very first one can be below zero.
        return max(0, self._ticks)

"""Turn the receiver's message counter into a time that never jumps.

Beast messages carry a 48-bit, 12 MHz counter. It wraps after 271 days and
starts again whenever the receiver program does.
"""

import logging

TICKS_PER_US = 12
TICKS_PER_S = TICKS_PER_US * 1_000_000
MLAT_TS_MARKER = int.from_bytes(b"\xff\x00MLAT", "big")
_MODULUS = 1 << 48
_HALF = _MODULUS // 2
# Messages can arrive a little out of order. A larger step back is a restart.
MAX_LATE_US = 30_000_000
_MAX_LATE_TICKS = MAX_LATE_US * TICKS_PER_US
# A held-up feed catches up at once, but never overtakes local time. Allow for
# a backlog at the first message and for the two clocks drifting apart.
_MAX_LEAD_TICKS = 120 * TICKS_PER_S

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
            if step < -_MAX_LATE_TICKS or lead > self._lead + _MAX_LEAD_TICKS:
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
        self._raw = raw
        self._local_ticks = local_ticks
        # Only a message older than the very first one can be below zero.
        return max(0, self._ticks)

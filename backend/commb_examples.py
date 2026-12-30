"""Short-lived, anonymous evidence for positive Comm-B interpretations."""
from collections import deque
from dataclasses import dataclass
from threading import Lock
import time

from beast_clock import measurement_interval

KEEP_SECONDS = 600
MAX_AGE = 3
MAX_RESULTS = 12


@dataclass(frozen=True, slots=True)
class Sample:
    ts: float
    df: int
    positive: int
    top: int
    payload: bytes
    references: dict


def _references(timing, velocity, intent):
    # Only fields from the original clean DF17 result. Aircraft state can include
    # the very Comm-B reply under inspection or an observation on another feed.
    result = {}
    for tc, reading, keys in (
        (19, velocity, ('gs', 'tas', 'ias', 'baro_rate')),
        (29, intent, ('nav_altitude_mcp', 'nav_altitude_fms', 'nav_qnh')),
    ):
        if reading is None:
            continue
        ref, fields = reading
        age = measurement_interval(timing, ref, float('inf'))
        if not 0 <= age <= MAX_AGE:
            continue
        for key in keys:
            if key in fields:
                result[key] = dict(value=fields[key], tc=tc, age_s=round(age, 3))
        # TC19 airspeed subtypes don't resolve magnetic versus true heading.
        if tc == 19 and fields.get('gs') and fields.get('heading_type') == 1:
            result['track'] = dict(value=fields['heading'], tc=tc, age_s=round(age, 3))
    return result


def _describe(sample, inspect):
    candidates = inspect(sample.payload)
    if sum(1 << c['id'] for c in candidates) != sample.positive:
        return None  # never show a replay that disagrees with the original candidate set
    for c in candidates:
        c['top'] = bool(sample.top & (1 << c['id']))
        differences = {}
        for key, value in c['fields'].items():
            if key in sample.references:
                delta = value - sample.references[key]['value']
                if key == 'track':
                    delta = (delta + 180) % 360 - 180
                differences[key] = round(delta, 3)
        c['differences'] = differences
    return dict(ts=sample.ts, df=sample.df, tied=sample.top.bit_count() > 1,
                candidates=candidates, adsb=sample.references)


class Examples:
    def __init__(self):
        self._samples = deque(maxlen=1024)
        self._next = {}
        self._lock = Lock()

    def capture(self, now, df, pairs, word, raw, timing, ac):
        # Single producer under the existing decoder lock. Limit each pair and
        # decision separately so a common winner doesn't crowd out ties.
        kind = (word >> 18) & 15
        if all(now < self._next.get((df, pair, kind), 0) for pair in pairs):
            return
        for pair in pairs:
            self._next[df, pair, kind] = now + 10
        sample = Sample(now, df, word & 511, (word >> 9) & 511, raw[4:11],
                        _references(timing, ac._commb_velocity, ac._commb_intent))
        with self._lock:
            self._samples.append(sample)

    def expire(self, now):
        with self._lock:
            while self._samples and self._samples[0].ts < now - KEEP_SECONDS:
                self._samples.popleft()

    def read(self, start, end, df, mask, inspect):
        cutoff = max(start, time.time() - KEEP_SECONDS)
        with self._lock:
            recent = tuple(self._samples)
        results = []
        for sample in reversed(recent):
            if (cutoff <= sample.ts < end and (not df or df == sample.df)
                    and sample.positive & mask == mask):
                result = _describe(sample, inspect)
                if result:
                    results.append(result)
                if len(results) == MAX_RESULTS:
                    break
        return results

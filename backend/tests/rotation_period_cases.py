"""Simulated bursts with a known rotation period, shared with the Go worker.

Run this file to rewrite ``radar-core/testdata/rotation_periods.json``, which
the Go and Python tests both read. Do that only when the estimator is meant to
change, and check that both languages still agree with it.

Since 15 Dec 2026 (stage 4b-4d) the Python estimator (radar/rotation_analysis.py) and its test are
gone, so the file can no longer be rewritten from here: the Go test reads it as it stands, until the
worker's code-level period estimate it checks is retired too (stage 4b-4e).
"""

import json
import math
import random
from pathlib import Path

PERIOD_S = 4.826
OTHER_PERIOD_S = 4.767  # A second radar sharing the code, 1.2 % away.
CASES_PATH = Path(__file__).parents[2] / "radar-core" / "testdata" / "rotation_periods.json"


def flights(count, rng, *, period_s=PERIOD_S, missed=0.1, span_s=60.0, first_icao=1):
    """Return {icao: [burst time in µs]} for aircraft flying straight past a radar.

    An aircraft's own motion moves its bearing between sweeps, so each one
    sees a slightly different period. That spread is what used to bias the result.
    """
    beam_rate = 2 * math.pi / period_s
    bursts = {}
    for icao in range(first_icao, first_icao + count):
        distance_km, bearing = rng.uniform(20, 220), rng.uniform(0, 2 * math.pi)
        speed_km_s, heading = rng.uniform(0.12, 0.25), rng.uniform(0, 2 * math.pi)
        x, y = distance_km * math.sin(bearing), distance_km * math.cos(bearing)
        times_us = []
        for sweep in range(-1, int(span_s / period_s) + 2):
            t = (sweep + bearing / (2 * math.pi)) * period_s
            for _ in range(6):
                seen = math.atan2(x + speed_km_s * math.sin(heading) * t, y + speed_km_s * math.cos(heading) * t)
                t += math.remainder(seen - beam_rate * t, 2 * math.pi) / beam_rate
            if 0 <= t <= span_s and rng.random() > missed:
                times_us.append(round((t + rng.gauss(0, 0.004)) * 1e6))
        bursts[icao] = sorted(times_us)
    return bursts


def mixed(count, other, rng, *, other_period_s=OTHER_PERIOD_S, **kwargs):
    """Aircraft on the main radar plus ``other`` aircraft on a second one."""
    return {
        **flights(count - other, rng, **kwargs),
        **flights(other, rng, period_s=other_period_s, first_icao=1001, **kwargs),
    }


def build_cases():
    rng = random.Random(20261210)
    steady = [round(i * PERIOD_S * 1e6) for i in range(12)]
    # Mostly every second sweep, so the strongest series is twice the period.
    sparse = [round(i * PERIOD_S * 1e6) for i in (0, 2, 4, 6, 8, 10, 11, 12, 14)]
    return {
        "8 aircraft": flights(8, rng),
        "40 aircraft": flights(40, rng),
        "80 aircraft": flights(80, rng),
        "a quarter on a second radar": mixed(40, 10, rng),
        "45 percent on a second radar": mixed(40, 18, rng),
        "four sweeps in ten missed": flights(40, rng, missed=0.4),
        "two radars with equal support": mixed(6, 3, rng, other_period_s=6.1, missed=0.0),
        "one aircraft seen every second sweep": {1: steady, 2: steady, 3: sparse},
    }


def write_cases():
    """No longer runs: radar.rotation_analysis was removed on 15 Dec 2026 (see the module docstring)."""
    from radar.models import BurstRecord
    from radar.rotation_analysis import _analyse_burst_records

    cases = []
    for name, bursts in build_cases().items():
        model = _analyse_burst_records([
            BurstRecord(iid=1, icao=f"{icao:06X}", centroid_us=t, n_replies=3)
            for icao, times in bursts.items() for t in times
        ])
        cases.append({
            "name": name,
            "period_s": round(model.dominant_period_s, 9),
            "period_std_s": model.period_std_s,
            "residual": model.n_residual,
            "bursts": [[icao, times] for icao, times in bursts.items()],
        })
    CASES_PATH.parent.mkdir(exist_ok=True)
    CASES_PATH.write_text("[\n" + ",\n".join(json.dumps(c, separators=(",", ":")) for c in cases) + "\n]\n")


if __name__ == "__main__":
    import sys

    sys.path.insert(0, str(Path(__file__).parents[1]))
    write_cases()

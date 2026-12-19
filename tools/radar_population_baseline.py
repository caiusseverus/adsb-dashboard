#!/usr/bin/env python3
"""Read-only, aggregate-only observational baseline. See docs/radar-population-baseline.md."""
import argparse
from dataclasses import dataclass, replace
from http.client import HTTPConnection, HTTPException
import json
import math
from pathlib import Path
import statistics
import sys
import time


BANDS = ("0", "1-24", "25-99", "100+", "unknown")
STATES = ("usable", "holdover", "unusable", "unknown")
LIMIT = 8 * 1024 * 1024


def numeric(x):
    return type(x) in (float, int) and -2**53 <= x <= 2**53 and math.isfinite(x)


def traffic_band(value):
    if type(value) is not int or value < 0:
        return "unknown"
    return "0" if value == 0 else "1-24" if value < 25 else "25-99" if value < 100 else "100+"


@dataclass(frozen=True)
class State:
    state: str
    age: float
    ts: float
    origin: str | None


def project(payload, cohort):
    """Whitelist only countable fields; never retain the raw track list in the report."""
    if payload is None:
        return {}
    if not isinstance(payload, dict) or not isinstance(payload.get("tracks"), list):
        raise ValueError("expected a tracks list or an explicit missing poll")
    states = {}
    seen = set()
    for track in payload["tracks"]:
        if not isinstance(track, dict):
            raise ValueError("invalid track row")
        ident = track.get("id")
        if type(ident) is not int or ident not in cohort:
            continue  # e.g. an unsaved track of no fixed identity
        if ident in seen:
            raise ValueError("duplicate cohort member in a single poll")
        seen.add(ident)
        s = track.get("sync")
        if not isinstance(s, dict):
            continue
        p, u, h = (s.get(k) for k in ("present", "usable", "holdover"))
        age, ts = s.get("age_s"), s.get("ts")
        if (not all(type(v) is bool for v in (p, u, h)) or not numeric(age)
                or age < 0 or not numeric(ts)):
            continue
        if (not p and (u or h)) or (u and h):
            # Private dev's lane gate rejects holdover. Do not silently reinterpret
            # contradictory state if a newer worker changes that contract.
            continue
        gen = s.get("origin")
        origin = gen.get("generation") if isinstance(gen, dict) else None
        if not isinstance(origin, str) or not origin.isdecimal():
            origin = None
        states[ident] = State("usable" if u else "holdover" if h else "unusable",
                              age, ts, origin)
    return states


def blank():
    return {k: 0.0 for k in STATES}


class Baseline:
    def __init__(self, cohort, max_gap_s, fresh_s):
        if not cohort or not all(type(x) is int and x > 0 for x in cohort):
            raise ValueError("empty or invalid cohort")
        if not all(numeric(x) and 0 < x <= 3600 for x in (fresh_s, max_gap_s)):
            raise ValueError("invalid freshness or polling gap")
        self.cohort, self.max_gap, self.fresh = set(cohort), max_gap_s, fresh_s
        self.bands = {b: blank() for b in BANDS}
        self.elapsed = 0.0
        self.polls = self.missing = self.interrupted = self.losses = 0
        self.prev = None
        self.sync_age_anchors = {}
        self.outages = {}
        self.recovered = []
        self.recovery_eligible_s = self.recovery_unknown_s = 0.0

    def _monotonic_fresh(self, states, now):
        current = {}
        for key, state in states.items():
            stamp = state.ts, state.origin
            # Legacy observations cannot reset the last known origin's bound.
            slot = key, state.origin is not None
            anchor = self.sync_age_anchors.get(slot)
            if anchor is not None and state.origin == anchor[0][1] and state.ts < anchor[0][0]:
                continue  # never let a lower timestamp refresh this origin's high-water mark
            if anchor is None or anchor[0] != stamp:
                anchor = stamp, now, state.age
            age = anchor[2] + (now - anchor[1])
            if state.age > age:
                # Trust newer evidence that the same update is older, but do
                # not let replayed/cached age_s extend its lifetime.
                age = state.age
                anchor = stamp, now, age
            self.sync_age_anchors[slot] = anchor
            if age < self.fresh:
                current[key] = replace(state, age=age)
        return current

    def add(self, sample):
        if not isinstance(sample, dict) or "tracks_response" not in sample:
            raise ValueError("missing tracks_response; use null for a failed poll")
        now = sample.get("elapsed_s")
        if not numeric(now) or now < 0 or (self.prev and now <= self.prev[0]):
            raise ValueError("elapsed_s must strictly increase within a single run")
        raw = sample["tracks_response"]
        curr = self._monotonic_fresh(project(raw, self.cohort), now)
        band = traffic_band(sample.get("aircraft_count"))
        self.polls += 1
        self.missing += raw is None
        if self.prev:
            last, prev, old_band = self.prev
            dt = now - last
            self.elapsed += dt
            # A band change inside an interval has unknown timing; don't assign
            # it to one of the two bands. Gaps don't inherit a traffic count.
            bucket = self.bands[band if band == old_band and dt <= self.max_gap else "unknown"]
            for key in self.cohort:
                a, b = prev.get(key), curr.get(key)
                # Require fresh evidence at both ends. No interpolation across
                # missing polls, reverse source time, or observed origin changes.
                if (not a or not b or dt > self.max_gap or b.ts < a.ts
                        or b.origin != a.origin or (b.ts == a.ts and a.state != b.state)):
                    valid = 0.0
                else:
                    valid = min(dt, max(0.0, self.fresh - a.age))
                if valid:
                    bucket[a.state] += valid  # left-hand sample and bounded lifetime
                bucket["unknown"] += dt - valid
                if valid < dt or not (a and b and a.origin and b.origin):
                    self.recovery_unknown_s += dt
                    if key in self.outages:
                        self.interrupted += 1
                        del self.outages[key]
                    continue
                self.recovery_eligible_s += dt
                if a.state == "usable" and b.state != "usable":
                    self.losses += 1
                    self.outages[key] = now
                elif b.state == "usable" and key in self.outages:
                    self.recovered.append(now - self.outages.pop(key))
        self.prev = now, curr, band

    @staticmethod
    def totals(row):
        observed = sum(row[k] for k in STATES if k != "unknown")
        total = observed + row["unknown"]
        return {
            "track_seconds": dict(row),
            "observed_fraction": observed / total if total else None,
            "usable_fraction_of_observed": row["usable"] / observed if observed else None,
        }

    def result(self):
        sums = {k: sum(v[k] for v in self.bands.values()) for k in STATES}
        recovery_total = self.recovery_eligible_s + self.recovery_unknown_s
        return {"schema": 1, "cohort_size": len(self.cohort), "polls": self.polls,
                "missing_track_polls": self.missing, "sample_span_s": self.elapsed,
                "max_gap_s": self.max_gap, "max_sync_age_s": self.fresh,
                "all": self.totals(sums),
                "by_dashboard_aircraft_count": {k: self.totals(v) for k, v in self.bands.items()},
                "recovery": {"eligible_track_seconds": self.recovery_eligible_s,
                             "unknown_track_seconds": self.recovery_unknown_s,
                             "eligible_fraction": self.recovery_eligible_s / recovery_total
                             if recovery_total else None,
                             "observed_losses": self.losses, "completed": len(self.recovered),
                             "censored_at_gap_or_change": self.interrupted,
                             "censored_at_end": len(self.outages),
                             "median_completed_sampled_s": statistics.median(self.recovered)
                             if self.recovered else None}}


def loopback_json(port, route, timeout):
    # Fixed loopback address, GET only, no proxy, redirects, filesystem or URL arguments.
    conn = HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request("GET", route)
        response = conn.getresponse()
        if response.status != 200:
            return None
        data = response.read(LIMIT + 1)
        if len(data) > LIMIT:
            return None
        return json.loads(data)
    except (OSError, ValueError, HTTPException, RecursionError):
        return None
    finally:
        conn.close()


def collect(n, interval, port, with_traffic, max_skew, fetch=loopback_json,
            clock=time.monotonic, sleep=time.sleep):
    start = clock()
    for _ in range(n):
        tick = clock()
        raw = fetch(port, "/api/radar/tracks", min(interval, 3))
        observed = clock()
        if observed - tick > max_skew or not isinstance(raw, dict) or not isinstance(raw.get("tracks"), list):
            raw = None
        stats = fetch(port, "/api/stats", min(interval, 3)) if with_traffic else None
        count = (stats.get("aircraft_count") if isinstance(stats, dict)
                 and clock() - tick <= max_skew else None)
        yield {"elapsed_s": observed - start, "aircraft_count": count, "tracks_response": raw}
        if _ + 1 < n:
            sleep(max(0, tick + interval - clock()))


def read_input(stream):
    while True:
        line = stream.readline(LIMIT + 1)
        if not line:
            return
        if len(line) > LIMIT:
            raise ValueError("input line exceeds size limit")
        yield json.loads(line)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--cohort", required=True, type=Path, help="JSON array of fixed local integer track IDs")
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--input", type=Path, help="offline NDJSON, one run only")
    g.add_argument("--loopback-port", type=int, help="opt into read-only polling of 127.0.0.1")
    p.add_argument("--samples", type=int, default=60)
    p.add_argument("--interval", type=float, default=10.0)
    p.add_argument("--traffic", action="store_true", help="also GET /api/stats on each live poll")
    p.add_argument("--max-skew", type=float, default=2.0)
    p.add_argument("--max-gap", type=float, default=20.0)
    p.add_argument("--max-sync-age", type=float, default=15.0)
    args = p.parse_args(argv)
    try:
        cohort = json.loads(args.cohort.read_bytes())
        if (not isinstance(cohort, list) or not 1 <= len(cohort) <= 4096
                or not all(type(x) is int and x > 0 for x in cohort) or len(cohort) != len(set(cohort))):
            raise ValueError("invalid or duplicate cohort identifiers")
        run = Baseline(cohort, args.max_gap, args.max_sync_age)
        if args.input is not None:
            with args.input.open("rb") as f:
                for row in read_input(f):
                    run.add(row)
        else:
            if not (1 <= args.loopback_port <= 65535 and 2 <= args.samples <= 100_000
                    and 1 <= args.interval <= 600 and 0 < args.max_skew <= args.interval):
                raise ValueError("invalid live sampling parameters")
            if args.interval >= args.max_gap:
                raise ValueError("live --interval must be less than --max-gap to allow polling jitter")
            for row in collect(args.samples, args.interval, args.loopback_port, args.traffic, args.max_skew):
                run.add(row)
        if run.polls < 2:
            raise ValueError("at least two observations required")
        print(json.dumps(run.result(), allow_nan=False, indent=2))
    except (OSError, ValueError, RecursionError) as e:
        print(f"baseline unavailable: {e}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

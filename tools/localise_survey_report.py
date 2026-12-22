#!/usr/bin/env python3
"""Phase 2 offline opportunity survey. Inputs are one receiver epoch and one frozen cohort.

No coordinates, position rows or scoreable-truth filters enter the opportunity counts.
Times are burst centroids, not processing times. The CSV contains private diagnostics.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import statistics
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

SECOND = 1_000_000
MINUTE = 60 * SECOND
SPANS = (1, 2, 5, 10)


def utc(us):
    return datetime.fromtimestamp(us / SECOND, timezone.utc).isoformat()


def opportunities(replay, targets, warmup_s):
    """Use reply rows for exposure, even if the worker never closed a burst."""
    replies = Counter()
    traffic = Counter()
    anchor = start = last = None
    with replay.open() as stream:
        for line in stream:
            if not line.startswith("r,"):
                continue
            _, wall, relative, _, address, _ = line.split(",", 5)
            t = round(float(relative))
            if anchor is None:
                anchor = round(float(wall) * SECOND - float(relative))
                start = t + round(warmup_s * SECOND)
            if last is not None and t < last:
                raise ValueError("split clock epochs before reporting")
            last = t
            if t >= start:
                minute = (anchor + t) // MINUTE
                traffic[minute] += 1
                aircraft = int(address)
                if aircraft in targets:
                    replies[aircraft, minute] += 1
    if last is None or last < start:
        raise ValueError("no reply exposure after warm-up")
    return anchor, start, last, traffic, replies


def read_decisions(path, targets, anchor, start, replies):
    reasons = defaultdict(Counter)
    attributed = Counter()
    positioned = defaultdict(list)
    usable_lanes = defaultdict(list)
    bearings = defaultdict(list)
    with path.open() as stream:
        for row in csv.DictReader(stream):
            t = round(float(row["t_us"]))
            if t < start:
                continue
            aircraft = int(row["icao"])
            if aircraft not in targets:
                continue
            key = aircraft, (anchor + t) // MINUTE
            if key not in replies:
                raise ValueError(f"decision without matching target reply window: {key}")
            reason = row["reason"]
            reasons[key][reason] += 1
            positioned[key].append(int(row["positioned"]))
            usable_lanes[key].append(int(row["usable_lanes"]))
            radar = int(row["radar"] or 0)
            if radar > 0:
                attributed[key] += 1
            if reason == "used":
                site = int(row["site"])
                if site <= 0 or radar <= 0 or not math.isfinite(float(row["bearing"])):
                    raise ValueError("used decision lacks an identified site, radar or bearing")
                bearings[aircraft].append((t, site))
    return reasons, attributed, positioned, usable_lanes, bearings


def best_spans(bearings, anchor):
    """At each observation, the k newest distinct sites minimise the k-site span.

    The ending observation owns the result, so pairs across UTC minute boundaries
    are counted. Keeping only the latest value per site collapses duplicate lanes.
    """
    spans = {}
    for aircraft, events in bearings.items():
        latest = {}
        for t, site in sorted(events):
            latest[site] = t
            times = sorted(latest.values(), reverse=True)
            for k in (2, 3):
                if len(times) >= k:
                    key = aircraft, (anchor + t) // MINUTE, k
                    span = t - times[k - 1]
                    if key not in spans or span < spans[key]:
                        spans[key] = span
    return spans


def traffic_band(value):
    if value is None:
        return "unknown"
    for low, high in ((0, 25), (25, 50), (50, 100), (100, 150)):
        if value < high:
            return f"{low}..<{high}"
    return "150+"


def summary(rows):
    """Separate burst counts, eligible aircraft-minutes and distinct addresses."""
    reasons = Counter()
    stages = ["heard", "closed", "attributed", "one_site"]
    stages += [f"{k}_sites_{s}s" for k in (2, 3) for s in SPANS]
    windows = dict.fromkeys(stages, 0)
    aircraft = defaultdict(set)
    for row in rows:
        reasons.update(row["reasons"])
        reached = {
            "heard": True,
            "closed": row["bursts"] > 0,
            "attributed": row["attributed"] > 0,
            "one_site": row["used"] > 0,
        }
        for k in (2, 3):
            span = row[f"min_{k}_site_span_s"]
            for seconds in SPANS:
                reached[f"{k}_sites_{seconds}s"] = span is not None and span <= seconds
        for stage, included in reached.items():
            if included:
                windows[stage] += 1
                aircraft[stage].add(row["icao"])
    medians = {}
    for field in ("min_2_site_span_s", "min_3_site_span_s", "median_positioned", "median_usable_lanes"):
        values = [r[field] for r in rows if r[field] is not None]
        medians[field] = statistics.median(values) if values else None
    return {
        "replies": sum(r["replies"] for r in rows),
        "bursts": reasons.total(),
        "attributed_bursts": sum(r["attributed"] for r in rows),
        "used_bursts": reasons["used"],
        "rejections": {k: v for k, v in sorted(reasons.items()) if k != "used"},
        "windows": windows,
        "aircraft": {k: len(aircraft[k]) for k in stages},
        "window_medians": medians,
    }


def survey(replay, decisions, targets, warmup_s):
    anchor, start, last, traffic, replies = opportunities(replay, targets, warmup_s)
    reasons, attributed, positioned, usable_lanes, bearings = read_decisions(
        decisions, targets, anchor, start, replies
    )
    spans = best_spans(bearings, anchor)
    rows = []
    hours = defaultdict(list)
    bands = defaultdict(list)
    for key, count in sorted(replies.items()):
        aircraft, minute = key
        wall = minute * MINUTE
        population = statistics.median(positioned[key]) if positioned[key] else None
        row = {
            "icao": aircraft, "utc_minute": utc(wall),
            "exposure_s": (min(wall + MINUTE, anchor + last) - max(wall, anchor + start)) / SECOND,
            "replies": count, "bursts": reasons[key].total(),
            "attributed": attributed[key], "used": reasons[key]["used"],
            "median_positioned": population,
            "median_usable_lanes": statistics.median(usable_lanes[key]) if usable_lanes[key] else None,
            "reasons": reasons[key],
        }
        for k in (2, 3):
            span = spans.get((*key, k))
            row[f"min_{k}_site_span_s"] = None if span is None else span / SECOND
        rows.append(row)
        hours[utc(wall)[:13]].append(row)
        bands[traffic_band(population)].append(row)

    first_minute = (anchor + start) // MINUTE
    last_minute = (anchor + last) // MINUTE
    return {
        "warmup_s": warmup_s, "targets": len(targets),
        "start_utc": utc(anchor + start), "last_reply_utc": utc(anchor + last),
        "no_reply_minutes": last_minute - first_minute + 1 - len(traffic),
        "minutes_with_replies_but_no_targets": len(traffic) - len({k[1] for k in replies}),
        "session": summary(rows),
        "by_utc_hour": {k: summary(v) for k, v in sorted(hours.items())},
        "by_median_positioned": {k: summary(v) for k, v in sorted(bands.items())},
    }, rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("replay", "decisions", "targets", "out"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--warmup-s", type=float, default=60)
    args = parser.parse_args()
    targets = {int(v) for v in args.targets.read_text().split()}
    if not targets or args.warmup_s < 0:
        parser.error("supply a nonempty cohort and nonnegative warm-up")
    report, rows = survey(args.replay, args.decisions, targets, args.warmup_s)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    Path(str(args.out) + ".json").write_text(json.dumps(report, indent=2) + "\n")
    private = Path(str(args.out) + ".windows.csv")
    with private.open("w", newline="") as stream:
        private.chmod(0o600)
        if rows:
            writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
            writer.writeheader()
            for row in rows:
                writer.writerow({**row, "reasons": json.dumps(row["reasons"], sort_keys=True)})


if __name__ == "__main__":
    main()

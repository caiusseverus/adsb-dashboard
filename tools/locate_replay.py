"""How well recordings locate aircraft whose positions are kept back.

    backend/.venv/bin/python tools/locate_replay.py CAPTURE_DIR EVENTS.ndjson TRUTH.csv TARGETS [--from S --to S] [--bearings]

EVENTS is the worker's observation stream for the recording with the targets' positions removed (contract 2:
LOCALISE_TEST_NDJSON of TestObservationPairedReplay). TRUTH is the replay CSV with every position; TARGETS a
file of decimal addresses, or "native" for the aircraft that never sent one. CAPTURE_DIR holds raw.beast and
index.ndjson, for the heights. The live locator's code runs on it, on positions sampled as live samples them.
Prints totals only, no addresses.
"""
import argparse
import csv
import json
import math
import sys
import time
from bisect import bisect_left
from collections import Counter, defaultdict
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))
import decode_cffi  # noqa: E402
from radar.aircraft_locator import LAG_US, LocatorCore  # noqa: E402
from radar.aircraft_ranging import PositionLog, ecef  # noqa: E402

MLAT_MAGIC = 0xFF004D4C4154
FT = 0.3048e-3
STEP_US, SAMPLE_US = 5e6, 2e6


def heights(capture, start_s, end_s, replies_only):
    """Per aircraft (µs, km), from raw frames. replies_only: aircraft whose ADS-B heights are left out."""
    index = [json.loads(line) for line in open(capture / "index.ndjson")]
    wall = index[0]["wall"]
    offsets = [row["offset"] for row in index if start_s - 60 <= row["wall"] - wall <= end_s + 5]
    if len(index) < 100:  # a station's sample, indexed at its ends only: read it from the start
        offsets = [0, index[-1]["offset"]]
    first, out = None, defaultdict(list)
    batcher = decode_cffi.DecodeBatcher()
    with open(capture / "raw.beast", "rb") as raw:
        for f in decode_cffi.BeastParser().parse_chunk(raw.read(8192))[0]:
            if f["type"] != 0x31 and f["timestamp"] not in (0, MLAT_MAGIC):
                first = f["timestamp"]
                break
        raw.seek(offsets[0])
        parser, left = decode_cffi.BeastParser(), offsets[-1] - offsets[0]
        while left > 0 and (chunk := raw.read(min(65536, left))):
            left -= len(chunk)
            batch = [(f["raw"], f["signal"], f["timestamp"]) for f in parser.parse_chunk(chunk)[0]
                     if f["type"] != 0x31 and f["timestamp"] not in (0, MLAT_MAGIC)
                     and f["raw"][0] >> 3 in (0, 4, 11, 16, 17, 20)]
            if batch and (batch[-1][2] - first) / 12e6 > end_s + 5:
                break
            for (_, _, ticks), d in zip(batch, batcher.decode_batch(batch)):
                if d and d.get("baro_alt") is not None and not (d["df"] == 17 and d["addr"] in replies_only):
                    out[d["addr"]].append(((ticks - first) / 12, d["baro_alt"] * FT))
    return out


def height_at(track, us, reach_us=15e6):
    if not track:
        return None
    i = bisect_left(track, (us,))
    near = [h for t, h in track[max(0, i - 2):i + 1] if abs(t - us) <= reach_us]
    return float(np.median(near)) if near else None


def replay(args):
    with open(args.truth) as f:
        rows = [r for r in csv.reader(f) if args.start <= float(r[2]) / 1e6 < args.end]
    tracks, heard = defaultdict(list), Counter()
    for kind, _, us, _, icao, _, lat, lon in rows:
        if kind == "p":
            tracks[int(icao)].append((float(us), float(lat), float(lon)))
        else:
            heard[int(icao)] += 1
    if args.targets == "native":
        targets = {a for a, n in heard.items() if a not in tracks and n >= 20}
    else:
        targets = set(map(int, Path(args.targets).read_text().split()))
    height = heights(args.capture, args.start, args.end, targets)
    truth = PositionLog()
    feed = []
    for icao, track in tracks.items():
        track.sort()
        next_us = 0.0
        for us, lat, lon in track:
            if icao in targets:
                truth.add(icao, us, lat, lon, 0.0)
            elif us >= next_us and (h := height_at(height.get(icao), us)) is not None:
                next_us = us + SAMPLE_US
                feed.append((us, icao, lat, lon, h))
    feed.sort()

    receiver = tuple(args.receiver) if args.receiver else _receiver()
    core = LocatorCore(receiver)
    results, spent, at, fed = [], 0.0, args.start * 1e6 + STEP_US, 0
    last_heard = {}

    def step():
        nonlocal spent, fed
        # Live, a position reaches the locator at the next SAMPLE_US poll.
        while fed < len(feed) and feed[fed][0] <= at - SAMPLE_US / 2:
            us, icao, lat, lon, h = feed[fed]
            core.add_position(icao, us, lat, lon, h)
            fed += 1
        began = time.perf_counter()
        core.learn()
        spent += time.perf_counter() - began
        for icao in sorted(a for a, us in last_heard.items() if at - LAG_US - STEP_US <= us):
            began = time.perf_counter()
            fix = core.locate(icao, height_at(height.get(icao), at - LAG_US), not args.bearings, not args.no_hints,
                              not args.no_follow)
            spent += time.perf_counter() - began
            place = truth.at(icao, fix.us) if fix.lat is not None else None
            error = math.dist(ecef(fix.lat, fix.lon, 0), ecef(place[0], place[1], 0)) if place else None
            results.append((icao, int(at // STEP_US), fix, error))
        core.prune()

    with open(args.events) as f:
        for line in f:
            batch = json.loads(line)
            newest = max((e["centroid_us"] for e in batch["events"]), default=batch.get("beams_at_us", 0))
            if not args.start * 1e6 <= newest < args.end * 1e6:
                continue
            while newest >= at:
                step()
                at += STEP_US
            core.store.ingest_batch(batch)
            for e in batch["events"]:
                if e["icao"] in targets:
                    last_heard[e["icao"]] = e["centroid_us"]
    return targets, results, spent


def _receiver():
    values = dict(line.strip().split("=", 1) for line in (ROOT / "backend/.env").read_text().splitlines()
                  if "=" in line and not line.startswith("#"))
    return float(values["RECEIVER_LAT"]), float(values["RECEIVER_LON"])


def line(name, group, total):
    errors = np.array([e for *_, e in group if e is not None])
    text = f"{name:<22}{len(group):6} {100 * len(group) / max(1, total):5.1f} %"
    if len(errors):
        ratio = np.array([e / f.error_km for _, _, f, e in group if e is not None])
        p = np.percentile(errors, [50, 75, 90, 95])
        text += (f"  scored {len(errors):5}  km {p[0]:6.2f} {p[1]:6.2f} {p[2]:6.2f} {p[3]:6.2f}  >50 km {(errors > 50).sum():3}"
                 f"  error/estimate {np.percentile(ratio, 68):5.2f} {np.percentile(ratio, 90):5.2f}")
    return text


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("capture", type=Path)
    parser.add_argument("events", type=Path)
    parser.add_argument("truth", type=Path)
    parser.add_argument("targets")
    parser.add_argument("--from", dest="start", type=float, default=0)
    parser.add_argument("--to", dest="end", type=float, default=1e9)
    parser.add_argument("--bearings", action="store_true", help="leave path lengths out, to compare")
    parser.add_argument("--no-hints", action="store_true", help="leave bursts of an unknown radar out, to compare")
    parser.add_argument("--no-follow", action="store_true", help="leave earlier places out, to compare")
    parser.add_argument("--receiver", type=float, nargs=2, metavar=("LAT", "LON"))
    args = parser.parse_args()
    targets, results, spent = replay(args)
    located = [r for r in results if r[2].lat is not None]
    total = len(results)
    print(f"{len(targets)} aircraft, {total} asked for (each heard in a 5 s step), "
          f"{len({r[0] for r in located})} ever placed, {1000 * spent / max(1, total):.1f} ms each")
    print(f"{'':<22}{'placed':>14}  {'':13}  median   75 %   90 %   95 %{'':14}68 %  90 %")
    print(line("all", located, total))
    for grade in ("good", "rough"):
        print(line(grade, [r for r in located if r[2].grade == grade], total))
    for basis in ("measured", "followed", "carried", "clusters", "combined"):
        print(line(basis, [r for r in located if r[2].basis == basis], total))
    for n in range(4):
        group = [r for r in located if min(r[2].range_radars, 3) == n]
        print(line(f"range from {n}{'+' if n == 3 else ''} radars", group, total))
    print("no place:", ", ".join(f"{k} {n}" for k, n in
                                 Counter(r[2].reason for r in results if r[2].lat is None).most_common()))
    # Windows half a minute apart share no measurement: do they agree?
    known = {(r[0], r[1]): r[2] for r in located}
    gaps = []
    for (icao, k), a in known.items():
        b = known.get((icao, k + 7))
        if b is None:
            continue
        dt = (b.us - a.us) / 1e6
        lat = a.lat + (a.north_m_s + b.north_m_s) / 2000 * dt / 111.195
        lon = a.lon + (a.east_m_s + b.east_m_s) / 2000 * dt / (111.195 * math.cos(math.radians(a.lat)))
        gaps.append(math.dist(ecef(lat, lon, 0), ecef(b.lat, b.lon, 0)))
    if gaps:
        print("separate half minutes agree to km: %.2f median, %.2f at 90 %% (%d pairs)"
              % (*np.percentile(gaps, [50, 90]), len(gaps)))


if __name__ == "__main__":
    main()

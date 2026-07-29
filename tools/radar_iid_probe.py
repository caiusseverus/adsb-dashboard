#!/usr/bin/env python3
"""
Radar IID rotation rate probe.

Connects directly to a Beast TCP stream, accumulates DF11 messages for a
configurable window, then analyses per-ICAO burst patterns to determine
radar rotation rates for each active IID.

Purpose: verify that IID extraction works, that burst/sweep structure is
detectable, and that per-ICAO periods are consistent (single radar per IID)
or divergent (shared IID / multiple radar heads).

Usage:
    # From project root — uses backend/.env for BEAST_HOST/PORT:
    uv run --directory backend python tools/radar_iid_probe.py

    # Override host/port:
    uv run --directory backend python tools/radar_iid_probe.py \
        --host adsbpi.local --port 30005

    # Analyse specific IID with longer window:
    uv run --directory backend python tools/radar_iid_probe.py \
        --iid 11 --window 90

    # JSON output:
    uv run --directory backend python tools/radar_iid_probe.py --json
"""

import argparse
import asyncio
import json as json_mod
import os
import signal
import statistics
import sys
import time
from collections import defaultdict
from pathlib import Path

# Add backend/ to path so we can import the decoder and Beast client
_backend = Path(__file__).resolve().parent.parent / "backend"
sys.path.insert(0, str(_backend))

from dotenv import load_dotenv

load_dotenv(_backend / ".env")

import decode_cffi  # noqa: E402
from beast_client import BeastClient  # noqa: E402

# ── Constants ─────────────────────────────────────────────────────────────

BEAST_TICKS_PER_US = 12
BEAST_TS_MODULUS = 1 << 48

# Burst detection: gap between DF11s from the same ICAO within a single
# beam dwell.  Anything under this threshold is same-burst.
# En-route dwell ~20-50ms, terminal ~10-30ms.  200ms is very conservative.
BURST_GAP_US = 200_000  # 200 ms

# Minimum bursts per ICAO to include in period analysis
MIN_BURSTS = 4

# ── Data accumulator ──────────────────────────────────────────────────────


class IIDAccumulator:
    """Collects DF11 events keyed by (iid, icao) with Beast timestamps."""

    def __init__(self):
        # (iid, icao) → list of beast_ticks (raw 12 MHz)
        self.events: dict[tuple[int, str], list[int]] = defaultdict(list)
        self.total_df11 = 0
        self.total_other = 0
        self._base_ticks: int | None = None
        self._last_raw: int = 0
        self._wrap_offset: int = 0

    def _unwrap(self, raw_ticks: int) -> int:
        """Unwrap Beast 48-bit counter to monotonic ticks."""
        raw_ticks &= BEAST_TS_MODULUS - 1
        if self._base_ticks is None:
            self._base_ticks = raw_ticks
            self._last_raw = raw_ticks
            return 0

        if raw_ticks < self._last_raw:
            backward = self._last_raw - raw_ticks
            if backward > BEAST_TS_MODULUS // 2:
                self._wrap_offset += BEAST_TS_MODULUS

        self._last_raw = raw_ticks
        return (raw_ticks + self._wrap_offset - self._base_ticks)

    def on_frame(self, frame: dict) -> None:
        """Process a decoded Beast frame."""
        raw = frame.get("raw")
        if raw is None or len(raw) not in (7, 14):
            return

        result = decode_cffi.decode_message(
            raw, signal=frame.get("signal", 0), timestamp=frame.get("timestamp", 0)
        )
        if result is None:
            return

        df = result.get("df")
        if df != 11:
            self.total_other += 1
            return

        iid = result.get("iid", 0)
        if iid == 0:
            return  # squitter, not interrogator-triggered

        icao = f"{result['addr']:06X}"
        ticks = self._unwrap(frame["timestamp"])
        arrival_us = ticks // BEAST_TICKS_PER_US

        self.events[(iid, icao)].append(arrival_us)
        self.total_df11 += 1


# ── Analysis ──────────────────────────────────────────────────────────────


def detect_bursts(arrival_us_list: list[int]) -> list[dict]:
    """Group sorted arrival times into bursts separated by BURST_GAP_US.

    Returns list of dicts: {centroid_us, n_replies, span_us}
    """
    if not arrival_us_list:
        return []

    sorted_ts = sorted(arrival_us_list)
    bursts = []
    current = [sorted_ts[0]]

    for ts in sorted_ts[1:]:
        if ts - current[-1] > BURST_GAP_US:
            bursts.append(current)
            current = [ts]
        else:
            current.append(ts)
    bursts.append(current)

    return [
        {
            "centroid_us": sum(b) // len(b),
            "n_replies": len(b),
            "span_us": b[-1] - b[0],
        }
        for b in bursts
    ]


def analyse_icao(bursts: list[dict]) -> dict | None:
    """Compute rotation period from inter-burst intervals for one ICAO.

    Returns None if insufficient bursts.
    """
    if len(bursts) < MIN_BURSTS:
        return None

    centroids = [b["centroid_us"] for b in bursts]
    intervals_us = [centroids[i + 1] - centroids[i] for i in range(len(centroids) - 1)]
    intervals_s = [iv / 1_000_000 for iv in intervals_us]

    # Filter out obviously wrong intervals (< 1s or > 30s)
    valid = [iv for iv in intervals_s if 1.0 < iv < 30.0]
    if len(valid) < 2:
        return None

    med = statistics.median(valid)
    # Reject intervals far from the median (>50% deviation) — likely missed sweeps
    filtered = [iv for iv in valid if abs(iv - med) / med < 0.5]
    if len(filtered) < 2:
        return None

    return {
        "n_bursts": len(bursts),
        "n_intervals": len(filtered),
        "median_period_s": round(statistics.median(filtered), 4),
        "mean_period_s": round(statistics.mean(filtered), 4),
        "std_s": round(statistics.stdev(filtered), 6) if len(filtered) > 1 else 0.0,
        "min_s": round(min(filtered), 4),
        "max_s": round(max(filtered), 4),
        "all_intervals_s": [round(iv, 4) for iv in intervals_s],
        "avg_replies_per_burst": round(
            statistics.mean(b["n_replies"] for b in bursts), 1
        ),
    }


def _snap_intervals(intervals_s: list[float], base_period: float,
                    tolerance: float = 0.08) -> dict:
    """Check how well individual intervals snap to integer multiples of base_period.

    Returns:
        snap_rate:      fraction of intervals that snap cleanly (0.0–1.0)
        mult_counts:    {n: count} of how many intervals snapped to each multiple
        non_snapped:    intervals that didn't snap to any multiple
        implied_detect: weighted detection rate (fraction of sweeps responded to)
    """
    mult_counts: dict[int, int] = defaultdict(int)
    non_snapped = []

    for iv in intervals_s:
        if iv <= 0:
            continue
        ratio = iv / base_period
        nearest = round(ratio)
        if nearest < 1:
            nearest = 1
        if abs(ratio - nearest) / nearest < tolerance:
            mult_counts[nearest] += 1
        else:
            non_snapped.append(round(iv, 4))

    total = len(intervals_s)
    n_snapped = sum(mult_counts.values())
    snap_rate = n_snapped / total if total > 0 else 0.0

    # Detection rate: each ×n interval means n-1 sweeps were missed between hits.
    # Total sweeps covered = sum(n × count_n); hits = n_snapped; rate = hits/sweeps
    total_sweeps = sum(n * c for n, c in mult_counts.items())
    implied_detect = n_snapped / total_sweeps if total_sweeps > 0 else 0.0

    return {
        "snap_rate": round(snap_rate, 3),
        "mult_counts": dict(sorted(mult_counts.items())),
        "non_snapped": non_snapped,
        "implied_detect": round(implied_detect, 3),
    }


def _fold_harmonics(icao_results: dict[str, dict], tolerance: float = 0.05) -> dict:
    """Detect and fold missed-sweep harmonics into the dominant period.

    Pass 1 — median-based: if median_period / dominant ≈ integer, fold it in.
    Pass 2 — interval-based: for residuals, check whether individual intervals
    snap to integer multiples of the dominant period (≥80% snap rate required).
    This catches the partial-detection zone where the median is misleading but
    each interval is still ×1 or ×2 of the base period.

    Returns:
        dominant_period_s
        folded:   {icao: {raw_period, multiplier, folded_period, detection_rate,
                          method ('median'|'interval'), snap_info}}
        residual: {icao: raw_period}
    """
    if not icao_results:
        return {"dominant_period_s": None, "folded": {}, "residual": {}}

    periods = [(icao, r["median_period_s"]) for icao, r in icao_results.items()]
    sorted_periods = sorted(p for _, p in periods)
    q25_idx = max(0, len(sorted_periods) // 4)
    bottom_q = sorted_periods[: max(q25_idx, 3)]
    dominant = statistics.median(bottom_q)

    folded: dict[str, dict] = {}
    residual: dict[str, float] = {}

    # Pass 1: median-based folding
    for icao, period in periods:
        ratio = period / dominant
        nearest_int = round(ratio)
        if nearest_int < 1:
            nearest_int = 1
        relative_err = abs(ratio - nearest_int) / nearest_int

        if relative_err < tolerance:
            folded[icao] = {
                "raw_period_s": round(period, 4),
                "multiplier": nearest_int,
                "folded_period_s": round(period / nearest_int, 4),
                "detection_rate": round(1.0 / nearest_int, 3),
                "method": "median",
                "snap_info": None,
            }
        else:
            residual[icao] = round(period, 4)

    # Pass 2: interval-level snap check for residuals
    SNAP_THRESHOLD = 0.80  # require 80% of intervals to snap
    still_residual: dict[str, float] = {}

    for icao in list(residual.keys()):
        all_intervals = icao_results[icao].get("all_intervals_s", [])
        valid_intervals = [iv for iv in all_intervals if 1.0 < iv < 30.0]
        if len(valid_intervals) < 3:
            still_residual[icao] = residual[icao]
            continue

        snap = _snap_intervals(valid_intervals, dominant)

        if snap["snap_rate"] >= SNAP_THRESHOLD:
            # Dominant multiple from the snapped intervals
            mult_counts = snap["mult_counts"]
            dom_mult = max(mult_counts, key=mult_counts.get) if mult_counts else 1
            folded[icao] = {
                "raw_period_s": residual[icao],
                "multiplier": dom_mult,
                "folded_period_s": round(dominant, 4),
                "detection_rate": snap["implied_detect"],
                "method": "interval",
                "snap_info": snap,
            }
        else:
            still_residual[icao] = residual[icao]

    return {
        "dominant_period_s": round(dominant, 4),
        "folded": folded,
        "residual": still_residual,
    }


def analyse_iid(iid: int, events: dict[tuple[int, str], list[int]]) -> dict:
    """Full analysis for one IID across all ICAOs."""
    # Collect per-ICAO results
    icao_results = {}
    for (ev_iid, icao), timestamps in events.items():
        if ev_iid != iid:
            continue
        bursts = detect_bursts(timestamps)
        result = analyse_icao(bursts)
        if result is not None:
            icao_results[icao] = result

    if not icao_results:
        return {
            "iid": iid,
            "status": "INSUFFICIENT_DATA",
            "n_icaos_total": sum(1 for (i, _) in events if i == iid),
            "n_icaos_qualifying": 0,
            "icao_results": {},
        }

    # Harmonic folding — detect missed sweeps before classifying
    harmonics = _fold_harmonics(icao_results)
    dominant = harmonics["dominant_period_s"]
    n_residual = len(harmonics["residual"])

    # Use folded periods for classification
    folded_periods = [
        f["folded_period_s"] for f in harmonics["folded"].values()
    ]
    if not folded_periods:
        folded_periods = [r["median_period_s"] for r in icao_results.values()]

    spread = max(folded_periods) - min(folded_periods)
    overall_median = statistics.median(folded_periods)
    overall_std = statistics.stdev(folded_periods) if len(folded_periods) > 1 else 0.0

    # Verdict — based on folded periods
    if n_residual == 0 and spread < 0.1:
        verdict = "SINGLE_RADAR"
    elif n_residual == 0 and spread < 0.5:
        verdict = "LIKELY_SINGLE"
    elif n_residual > 0:
        # Check if residuals form their own harmonic family (true multi-radar)
        residual_periods = list(harmonics["residual"].values())
        if residual_periods:
            res_spread = max(residual_periods) - min(residual_periods)
            if res_spread < 0.5 and len(residual_periods) >= 2:
                verdict = "MULTI_RADAR"
            else:
                verdict = "CHECK_MULTI"
        else:
            verdict = "CHECK_MULTI"
    else:
        verdict = "CHECK_MULTI"

    # Raw (unfolded) stats for reference
    raw_periods = [r["median_period_s"] for r in icao_results.values()]

    return {
        "iid": iid,
        "status": verdict,
        "n_icaos_total": sum(1 for (i, _) in events if i == iid),
        "n_icaos_qualifying": len(icao_results),
        "period_median_s": round(overall_median, 4),
        "period_std_s": round(overall_std, 6),
        "period_spread_s": round(spread, 4),
        "period_min_s": round(min(folded_periods), 4),
        "period_max_s": round(max(folded_periods), 4),
        "raw_spread_s": round(max(raw_periods) - min(raw_periods), 4),
        "harmonics": harmonics,
        "icao_results": icao_results,
    }


# ── Display ───────────────────────────────────────────────────────────────


def print_iid_report(analysis: dict) -> None:
    """Human-readable report for one IID."""
    iid = analysis["iid"]
    status = analysis["status"]
    n_total = analysis["n_icaos_total"]
    n_qual = analysis["n_icaos_qualifying"]
    icao_results = analysis["icao_results"]

    print(f"\n{'='*72}")
    print(f"  IID {iid:3d}   [{status}]")
    print(f"{'='*72}")
    print(f"  ICAOs seen: {n_total}   qualifying (≥{MIN_BURSTS} bursts): {n_qual}")

    if status == "INSUFFICIENT_DATA":
        print("  → Not enough data for period analysis")
        return

    print(
        f"  Rotation period: {analysis['period_median_s']:.4f}s"
        f"  (σ={analysis['period_std_s']:.4f}s"
        f"  folded spread={analysis['period_spread_s']:.4f}s)"
    )

    rpm = 60.0 / analysis["period_median_s"] if analysis["period_median_s"] > 0 else 0
    print(f"  Rotation rate:   {rpm:.2f} RPM")

    raw_spread = analysis.get("raw_spread_s")
    if raw_spread is not None and raw_spread > analysis["period_spread_s"] + 0.01:
        print(f"  Raw spread:      {raw_spread:.4f}s (before harmonic folding)")

    # Harmonic summary
    harmonics = analysis.get("harmonics")
    if harmonics:
        folded = harmonics["folded"]
        residual = harmonics["residual"]
        n_median_harm = sum(1 for f in folded.values() if f["multiplier"] > 1 and f["method"] == "median")
        n_interval_harm = sum(1 for f in folded.values() if f["method"] == "interval")

        if n_median_harm > 0 or n_interval_harm > 0:
            print(f"\n  Harmonic folding:")
            if n_median_harm > 0:
                by_mult: dict[int, list] = defaultdict(list)
                for icao, f in folded.items():
                    if f["multiplier"] > 1 and f["method"] == "median":
                        by_mult[f["multiplier"]].append(icao)
                for mult in sorted(by_mult):
                    icaos = by_mult[mult]
                    print(
                        f"    ×{mult} median ({100/mult:.0f}% det): {len(icaos)} ICAOs"
                        f"  [{', '.join(sorted(icaos)[:5])}"
                        f"{'...' if len(icaos) > 5 else ''}]"
                    )
            if n_interval_harm > 0:
                iv_icaos = [icao for icao, f in folded.items() if f["method"] == "interval"]
                print(f"    interval snap: {len(iv_icaos)} ICAOs (partial detection, median misleading)")
                for icao in sorted(iv_icaos, key=lambda k: folded[k]["raw_period_s"]):
                    f = folded[icao]
                    snap = f.get("snap_info") or {}
                    mc = snap.get("mult_counts", {})
                    mc_str = " ".join(f"×{n}:{c}" for n, c in sorted(mc.items()))
                    print(
                        f"      {icao}: raw={f['raw_period_s']:.4f}s"
                        f"  snap={snap.get('snap_rate', 0):.0%}"
                        f"  det={f['detection_rate']:.0%}"
                        f"  [{mc_str}]"
                    )

        if residual:
            print(f"\n  Residual (no harmonic fit): {len(residual)} ICAOs")
            for icao, period in sorted(residual.items(), key=lambda x: x[1]):
                r = icao_results.get(icao, {})
                snap = _snap_intervals(
                    [iv for iv in r.get("all_intervals_s", []) if 1.0 < iv < 30.0],
                    harmonics["dominant_period_s"]
                ) if harmonics["dominant_period_s"] else {}
                snap_str = f"  snap={snap.get('snap_rate', 0):.0%}" if snap else ""
                print(f"    {icao}: {period:.4f}s{snap_str}")

    # Per-ICAO table
    folded_map = harmonics["folded"] if harmonics else {}

    print(f"\n  {'ICAO':<8} {'Bursts':>6} {'Intvl':>5} {'Raw Period':>10} {'Method':>8} {'Folded':>9} {'Det%':>5} {'Std':>9} {'Rpl/b':>5}")
    print(f"  {'─'*8} {'─'*6} {'─'*5} {'─'*10} {'─'*8} {'─'*9} {'─'*5} {'─'*9} {'─'*5}")

    for icao in sorted(icao_results, key=lambda k: icao_results[k]["median_period_s"]):
        r = icao_results[icao]
        f = folded_map.get(icao)
        if f and f["multiplier"] > 1:
            method_str = f"iv×{f['multiplier']}" if f["method"] == "interval" else f"×{f['multiplier']}"
            folded_str = f"{f['folded_period_s']:.4f}s"
            det_str = f"{f['detection_rate']*100:.0f}%"
        elif f and f["method"] == "interval":
            # interval-confirmed ×1 (partial, snapped cleanly)
            method_str = "iv~1"
            folded_str = f"{f['folded_period_s']:.4f}s"
            det_str = f"{f['detection_rate']*100:.0f}%"
        else:
            method_str = folded_str = det_str = ""
        print(
            f"  {icao:<8} {r['n_bursts']:>6} {r['n_intervals']:>5}"
            f" {r['median_period_s']:>9.4f}s {method_str:>8} {folded_str:>9}"
            f" {det_str:>5} {r['std_s']:>8.6f} {r['avg_replies_per_burst']:>4.1f}"
        )

    # ASCII histogram — show both raw and folded
    if n_qual >= 3:
        raw_periods = sorted(r["median_period_s"] for r in icao_results.values())
        print(f"\n  Raw period distribution:")
        _ascii_histogram(raw_periods)

        if harmonics and any(f["multiplier"] > 1 for f in harmonics["folded"].values()):
            folded_periods = sorted(
                f["folded_period_s"] for f in harmonics["folded"].values()
            )
            if folded_periods:
                print(f"\n  Folded period distribution:")
                _ascii_histogram(folded_periods)


def _ascii_histogram(values: list[float], bins: int = 20, width: int = 40) -> None:
    """Print a simple ASCII histogram."""
    if not values:
        return
    lo, hi = min(values), max(values)
    if hi - lo < 0.001:
        # All the same — just print a single bar
        print(f"  {lo:.4f}s  |{'█' * width}| ({len(values)})")
        return

    margin = (hi - lo) * 0.05
    lo -= margin
    hi += margin
    bin_width = (hi - lo) / bins
    counts = [0] * bins
    for v in values:
        idx = min(int((v - lo) / bin_width), bins - 1)
        counts[idx] += 1

    max_count = max(counts)
    for i, c in enumerate(counts):
        if c == 0:
            continue
        edge = lo + i * bin_width
        bar_len = int(c / max_count * width) if max_count > 0 else 0
        print(f"  {edge:>8.4f}s |{'█' * bar_len}{'░' * (width - bar_len)}| {c}")


def _set_thresholds(min_bursts: int, burst_gap_us: int) -> None:
    global MIN_BURSTS, BURST_GAP_US
    MIN_BURSTS = min_bursts
    BURST_GAP_US = burst_gap_us


# ── Main ──────────────────────────────────────────────────────────────────


async def collect(host: str, port: int, window_s: float, acc: IIDAccumulator) -> None:
    """Connect to Beast stream and accumulate for window_s seconds."""
    stop = asyncio.Event()
    deadline = time.monotonic() + window_s

    def on_frame(frame: dict):
        acc.on_frame(frame)

    client = BeastClient(host, port, on_frame)

    async def run_client():
        try:
            await client.run()
        except asyncio.CancelledError:
            pass

    task = asyncio.create_task(run_client())

    # Progress ticker
    start = time.monotonic()
    while time.monotonic() < deadline:
        elapsed = time.monotonic() - start
        remaining = window_s - elapsed
        sys.stderr.write(
            f"\r  Collecting... {elapsed:.0f}/{window_s:.0f}s"
            f"  DF11={acc.total_df11}  other={acc.total_other}"
            f"  IID×ICAO pairs={len(acc.events)}"
        )
        sys.stderr.flush()
        await asyncio.sleep(min(1.0, remaining))

    sys.stderr.write("\r" + " " * 80 + "\r")
    sys.stderr.flush()

    client._running = False
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


def main():
    parser = argparse.ArgumentParser(
        description="Radar IID rotation rate probe — analyses DF11 burst patterns"
    )
    parser.add_argument(
        "--host",
        default=os.getenv("BEAST_HOST", "localhost"),
        help="Beast TCP host (default: from .env or localhost)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.getenv("BEAST_PORT", "30005")),
        help="Beast TCP port (default: from .env or 30005)",
    )
    parser.add_argument(
        "--window",
        type=float,
        default=60,
        help="Collection window in seconds (default: 60)",
    )
    parser.add_argument(
        "--iid",
        type=int,
        default=None,
        help="Analyse only this IID (default: all active)",
    )
    parser.add_argument(
        "--min-bursts",
        type=int,
        default=MIN_BURSTS,
        help=f"Minimum bursts per ICAO to include (default: {MIN_BURSTS})",
    )
    parser.add_argument(
        "--burst-gap-ms",
        type=float,
        default=BURST_GAP_US / 1000,
        help=f"Burst gap threshold in ms (default: {BURST_GAP_US/1000:.0f})",
    )
    parser.add_argument("--json", action="store_true", help="Output JSON instead of human-readable")
    args = parser.parse_args()

    # Apply user overrides to module-level thresholds
    _set_thresholds(args.min_bursts, int(args.burst_gap_ms * 1000))

    print(f"Radar IID Rotation Probe", file=sys.stderr)
    print(f"  Beast:  {args.host}:{args.port}", file=sys.stderr)
    print(f"  Window: {args.window}s", file=sys.stderr)
    print(f"  Burst gap: {BURST_GAP_US/1000:.0f}ms   Min bursts: {MIN_BURSTS}", file=sys.stderr)
    if args.iid is not None:
        print(f"  Filter: IID {args.iid} only", file=sys.stderr)
    print(file=sys.stderr)

    acc = IIDAccumulator()

    try:
        asyncio.run(collect(args.host, args.port, args.window, acc))
    except KeyboardInterrupt:
        print("\nInterrupted — analysing collected data...", file=sys.stderr)

    # Summary
    active_iids = sorted(set(iid for iid, _ in acc.events))
    print(
        f"\nCollection complete: {acc.total_df11} DF11 messages,"
        f" {len(acc.events)} IID×ICAO pairs,"
        f" {len(active_iids)} active IIDs",
        file=sys.stderr,
    )

    if not active_iids:
        print("No DF11 messages with IID > 0 received.", file=sys.stderr)
        sys.exit(1)

    # Filter to requested IID
    if args.iid is not None:
        if args.iid not in active_iids:
            print(f"IID {args.iid} not seen. Active IIDs: {active_iids}", file=sys.stderr)
            sys.exit(1)
        target_iids = [args.iid]
    else:
        target_iids = active_iids

    # Analyse
    results = []
    for iid in target_iids:
        analysis = analyse_iid(iid, acc.events)
        results.append(analysis)

    # Output
    if args.json:
        print(json_mod.dumps(results, indent=2))
    else:
        # Summary table first
        print(f"\n{'IID':>5} {'Status':<16} {'ICAOs':>7} {'Qual':>6} {'Period':>10} {'RPM':>8} {'Folded Δ':>10} {'Raw Δ':>10} {'Harm':>5}")
        print(f"{'─'*5} {'─'*16} {'─'*7} {'─'*6} {'─'*10} {'─'*8} {'─'*10} {'─'*10} {'─'*5}")
        for a in results:
            if a["status"] == "INSUFFICIENT_DATA":
                print(f"{a['iid']:>5} {'INSUFFICIENT':<16} {a['n_icaos_total']:>7} {a['n_icaos_qualifying']:>6}")
            else:
                rpm = 60.0 / a["period_median_s"] if a["period_median_s"] > 0 else 0
                harmonics = a.get("harmonics", {})
                n_harm = sum(1 for f in harmonics.get("folded", {}).values() if f["multiplier"] > 1)
                raw_spread = a.get("raw_spread_s", a["period_spread_s"])
                print(
                    f"{a['iid']:>5} {a['status']:<16}"
                    f" {a['n_icaos_total']:>7} {a['n_icaos_qualifying']:>6}"
                    f" {a['period_median_s']:>9.4f}s {rpm:>7.2f}"
                    f" {a['period_spread_s']:>9.4f}s {raw_spread:>9.4f}s"
                    f" {n_harm:>5d}"
                )

        # Detailed per-IID reports
        for a in results:
            if a["status"] != "INSUFFICIENT_DATA":
                print_iid_report(a)


if __name__ == "__main__":
    main()

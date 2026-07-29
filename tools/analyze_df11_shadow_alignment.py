#!/usr/bin/env python3
"""Compare base vs Go refined DF11 alignment from captured chart-history rows."""
from __future__ import annotations

import argparse
import json
import math
from collections import defaultdict
from pathlib import Path
from typing import Any

ON_TIME_DEG = 6.0


def _num(v: Any) -> float | None:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _q_abs(vals: list[float], q: float) -> float | None:
    clean = sorted(abs(v) for v in vals if math.isfinite(v))
    if not clean:
        return None
    if len(clean) == 1:
        return clean[0]
    pos = (len(clean) - 1) * q
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return clean[int(lo)]
    return clean[int(lo)] + (clean[int(hi)] - clean[int(lo)]) * (pos - lo)


def _delta(a: float, b: float) -> float:
    return (a - b + 540.0) % 360.0 - 180.0


def _spread(vals: list[float]) -> float | None:
    if not vals:
        return None
    sin_sum = sum(math.sin(math.radians(v)) for v in vals)
    cos_sum = sum(math.cos(math.radians(v)) for v in vals)
    if abs(sin_sum) < 1e-12 and abs(cos_sum) < 1e-12:
        return None
    mean = (math.degrees(math.atan2(sin_sum, cos_sum)) + 360.0) % 360.0
    return sum(abs(_delta(v, mean)) for v in vals) / len(vals)


def _event_key(row: dict[str, Any]) -> tuple[Any, ...]:
    return (
        row.get("event_id"),
        row.get("icao"),
        row.get("arrival_beast_us") or row.get("raw_arrival_us") or row.get("beam_center_us"),
    )


def _summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    residuals = [r for row in rows if (r := _num(row.get("residual_deg"))) is not None]
    on_time = sum(1 for r in residuals if abs(r) <= ON_TIME_DEG)
    early = sum(1 for r in residuals if abs(r) > ON_TIME_DEG and r > 0)
    late = sum(1 for r in residuals if abs(r) > ON_TIME_DEG and r < 0)
    spread = _spread(residuals)
    p50 = _q_abs(residuals, 0.50)
    p95 = _q_abs(residuals, 0.95)
    p99 = _q_abs(residuals, 0.99)
    score = None if p50 is None and p95 is None and spread is None else (p50 or 0.0) + (p95 or 0.0) + (spread or 0.0)
    return {
        "sample_count": len(residuals),
        "on_time_count": on_time,
        "early_count": early,
        "late_count": late,
        "residual_abs_p50_deg": p50,
        "residual_abs_p95_deg": p95,
        "residual_abs_p99_deg": p99,
        "circular_spread_deg": spread,
        "jitter_estimate_deg": p95,
        "alignment_score": score,
    }


def _basis_rows(payload: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    basis = payload.get("recomputed_df11_residual_observations_by_basis")
    if isinstance(basis, dict):
        return {str(k): list(v or []) for k, v in basis.items() if isinstance(v, list)}
    return {}


def _extract_from_raw(path: Path, wanted: set[int]) -> dict[int, dict[str, list[dict[str, Any]]]]:
    out: dict[int, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    wanted_text = {f'"iid": {iid}' for iid in wanted} | {f'"iid":{iid}' for iid in wanted}
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            if "recomputed_df11_residual_observations_by_basis" not in line:
                continue
            if wanted and not any(marker in line for marker in wanted_text):
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            iid = int(row.get("iid") or (row.get("payload") or {}).get("iid") or -1)
            if wanted and iid not in wanted:
                continue
            payload = row.get("payload") if isinstance(row.get("payload"), dict) else row
            for basis, rows in _basis_rows(payload).items():
                out[iid][basis].extend(rows)
    return out


def _compare_same_events(base_rows: list[dict[str, Any]], refined_rows: list[dict[str, Any]]) -> dict[str, Any]:
    base_by_key = {_event_key(r): r for r in base_rows if _event_key(r)[1] is not None}
    refined_by_key = {_event_key(r): r for r in refined_rows if _event_key(r)[1] is not None}
    common = [k for k in base_by_key.keys() & refined_by_key.keys()]
    base_common = [base_by_key[k] for k in common]
    refined_common = [refined_by_key[k] for k in common]
    base = _summary(base_common)
    refined = _summary(refined_common)
    delta = None
    better = None
    if base.get("alignment_score") is not None and refined.get("alignment_score") is not None:
        delta = refined["alignment_score"] - base["alignment_score"]
        better = refined["alignment_score"] < base["alignment_score"]
    return {"common_event_count": len(common), "base": base, "refined": refined, "refined_minus_base_score": delta, "refined_better": better}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("captures", nargs="+", type=Path)
    ap.add_argument("--iids", default="3,20,33")
    ap.add_argument("--output", type=Path, default=Path("tasks/radar_sync_baseline/df11_shadow_alignment_report.json"))
    args = ap.parse_args()
    wanted = {int(x) for x in args.iids.split(",") if x.strip()}
    merged: dict[int, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    for path in args.captures:
        data = _extract_from_raw(path, wanted)
        for iid, basis_map in data.items():
            for basis, rows in basis_map.items():
                merged[iid][basis].extend(rows)
    report: dict[str, Any] = {"iids": {}, "inputs": [str(p) for p in args.captures]}
    for iid in sorted(wanted):
        basis_map = merged.get(iid, {})
        base_rows = basis_map.get("compact_bootstrap") or []
        refined_rows = basis_map.get("go_runtime_diagnostic") or basis_map.get("runtime_effective") or []
        report["iids"][str(iid)] = {
            "basis_counts": {k: len(v) for k, v in sorted(basis_map.items())},
            "comparison": _compare_same_events(base_rows, refined_rows),
        }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

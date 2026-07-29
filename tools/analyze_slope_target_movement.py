#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import math
import pathlib
from collections import Counter, defaultdict
from datetime import datetime, timezone
from typing import Any


def _q(vals: list[float], q: float) -> float | None:
    if not vals:
        return None
    xs = sorted(vals)
    i = max(0, min(len(xs) - 1, int(round((len(xs) - 1) * q))))
    return xs[i]


def _num(v: Any) -> float | None:
    if isinstance(v, (int, float)) and math.isfinite(float(v)):
        return float(v)
    return None


def _load_rows(path: pathlib.Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            rows.append(json.loads(line))
    rows.sort(key=lambda r: float(r.get("timestamp") or 0.0))
    return rows


def _shadow_eval(row: dict[str, Any], stable_window: str) -> bool | None:
    moving = row.get(f"slope_target_moving_{stable_window}")
    if moving is None:
        return None
    if bool(moving):
        return False
    near_zero_fail = str(row.get("slope_near_zero_fail_reason") or "")
    reg_fail = str(row.get("slope_regression_fail_reason") or "")
    if near_zero_fail in {"near_zero_window_short", ""} and reg_fail in {"regression_not_decreasing", "", "regression_r2_too_low"}:
        return True
    return None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", required=True)
    ap.add_argument("--iid", type=int, default=20)
    ap.add_argument("--out", default="tasks/radar_sync_baseline")
    args = ap.parse_args()

    rows = _load_rows(pathlib.Path(args.rows))
    by_iid: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_iid[int(r.get("iid") or -1)].append(r)

    slope_blocked = [r for r in rows if str(r.get("handoff_reason") or "") == "slope_not_converged"]
    high_support = [r for r in slope_blocked if (_num(r.get("fit_observation_count")) or 0) >= 120 and (_num(r.get("fit_icao_count")) or 0) >= 20]
    low_support = [r for r in slope_blocked if r not in high_support]
    active = [r for r in rows if bool(r.get("go_operational_active"))]
    holdover_heavy = [r for r in rows if bool(r.get("holdover")) or "holdover" in str(r.get("handoff_reason") or "")]

    def cohort_stats(cohort: list[dict[str, Any]]) -> dict[str, Any]:
        return {
            "n": len(cohort),
            "delta_abs_movement_30s_p50": _q([_num(r.get("retained_go_delta_abs_movement_s_30s")) or 0.0 for r in cohort], 0.5),
            "delta_abs_movement_30s_p95": _q([_num(r.get("retained_go_delta_abs_movement_s_30s")) or 0.0 for r in cohort], 0.95),
            "slope_std_p50": _q([x for r in cohort if (x := _num(r.get("slope_std"))) is not None], 0.5),
            "slope_std_p95": _q([x for r in cohort if (x := _num(r.get("slope_std"))) is not None], 0.95),
            "regression_r2_p50": _q([x for r in cohort if (x := _num(r.get("slope_regression_r2"))) is not None], 0.5),
            "regression_r2_p95": _q([x for r in cohort if (x := _num(r.get("slope_regression_r2"))) is not None], 0.95),
            "regression_trend_distribution": dict(Counter(str(r.get("slope_regression_trend_direction") or "unknown") for r in cohort)),
            "near_zero_window_duration_p50": _q([x for r in cohort if (x := _num(r.get("slope_near_zero_window_duration_s"))) is not None], 0.5),
            "near_zero_window_duration_p95": _q([x for r in cohort if (x := _num(r.get("slope_near_zero_window_duration_s"))) is not None], 0.95),
            "fit_obs_p50": _q([_num(r.get("fit_observation_count")) or 0 for r in cohort], 0.5),
            "fit_obs_p95": _q([_num(r.get("fit_observation_count")) or 0 for r in cohort], 0.95),
            "operational_dwell_ratio": (sum(1 for r in cohort if r.get("go_operational_active")) / len(cohort)) if cohort else None,
        }

    shadow = {
        "total_rows": len(rows),
        "would_pass_if_delta_stable_10s": sum(1 for r in rows if _shadow_eval(r, "10s") is True),
        "would_pass_if_delta_stable_30s": sum(1 for r in rows if _shadow_eval(r, "30s") is True),
        "near_zero_window_short_with_target_moving_30s": sum(
            1 for r in rows
            if str(r.get("slope_near_zero_fail_reason") or "") == "near_zero_window_short" and bool(r.get("slope_target_moving_30s"))
        ),
        "regression_not_decreasing_with_target_moving_30s": sum(
            1 for r in rows
            if str(r.get("slope_regression_fail_reason") or "") == "regression_not_decreasing" and bool(r.get("slope_target_moving_30s"))
        ),
    }

    iid_rows = by_iid.get(args.iid, [])
    iid_timeline = []
    for r in iid_rows:
        iid_timeline.append({
            "ts": r.get("timestamp"),
            "retained_go_delta_s": r.get("current_period_delta_s"),
            "proposed_delta_s": r.get("proposed_period_delta_s"),
            "applied_delta_s": r.get("applied_period_delta_s"),
            "delta_abs_movement_10s": r.get("retained_go_delta_abs_movement_s_10s"),
            "delta_abs_movement_30s": r.get("retained_go_delta_abs_movement_s_30s"),
            "delta_abs_movement_60s": r.get("retained_go_delta_abs_movement_s_60s"),
            "slope_ema": r.get("slope_ema"),
            "slope_std": r.get("slope_std"),
            "slope_regression_r2": r.get("slope_regression_r2"),
            "slope_regression_trend_direction": r.get("slope_regression_trend_direction"),
            "slope_near_zero_window_duration_s": r.get("slope_near_zero_window_duration_s"),
            "handoff_state": r.get("handoff_state"),
            "handoff_reason": r.get("handoff_reason"),
            "fit_epoch_id": r.get("fit_epoch_id"),
            "fit_epoch_reset_reason": r.get("fit_epoch_reset_reason"),
            "period_authority": r.get("period_authority"),
            "sync_authority": r.get("sync_authority"),
            "slope_not_converged_subreason": r.get("slope_not_converged_subreason"),
            "strict_gate_pass": r.get("strict_gate_pass"),
        })

    classifications: dict[int, str] = {}
    for iid, iid_rows in by_iid.items():
        blocked_rows = [r for r in iid_rows if str(r.get("handoff_reason") or "") == "slope_not_converged"]
        if not blocked_rows:
            continue
        high = sum(1 for r in blocked_rows if (_num(r.get("fit_observation_count")) or 0) >= 120 and (_num(r.get("fit_icao_count")) or 0) >= 20)
        move_ratio = sum(1 for r in blocked_rows if bool(r.get("slope_target_moving_30s"))) / len(blocked_rows)
        holdover_ratio = sum(1 for r in blocked_rows if bool(r.get("holdover")) or "holdover" in str(r.get("handoff_state") or "").lower()) / len(blocked_rows)
        if holdover_ratio >= 0.4:
            classifications[iid] = "holdover/transition contaminated"
        elif high >= max(5, len(blocked_rows) // 3) and move_ratio >= 0.6:
            classifications[iid] = "target-moving-induced non-convergence"
        elif high >= max(5, len(blocked_rows) // 3) and move_ratio < 0.3:
            classifications[iid] = "genuinely unstable residual slope independent of target movement"
        elif high == 0:
            classifications[iid] = "low-support/short-window"
        else:
            classifications[iid] = "unclear"

    evidence_for_target_moving = sum(1 for v in classifications.values() if v == "target-moving-induced non-convergence")
    evidence_for_residual = sum(1 for v in classifications.values() if v == "genuinely unstable residual slope independent of target movement")
    recommendation = "add diagnostics only" if evidence_for_target_moving <= evidence_for_residual else "freeze/hold delta updates during convergence shadow-test"

    out = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "input_rows": str(args.rows),
        "shadow_test": shadow,
        "cohorts": {
            "A_active_operational": cohort_stats(active),
            "B_high_support_slope_blocked": cohort_stats(high_support),
            "C_low_support_slope_blocked": cohort_stats(low_support),
            "D_holdover_heavy": cohort_stats(holdover_heavy),
        },
        "iid_timeline": {
            "iid": args.iid,
            "rows": iid_timeline,
            "delta_movement_precedes_non_convergence": any(
                bool(r.get("slope_target_moving_30s")) and str(r.get("handoff_reason") or "") == "slope_not_converged"
                for r in iid_rows
            ),
            "non_convergence_persists_after_stable_delta": any(
                (not bool(r.get("slope_target_moving_30s"))) and str(r.get("handoff_reason") or "") == "slope_not_converged"
                for r in iid_rows
            ),
            "delta_never_stabilises_long_enough_for_near_zero": all(
                bool(r.get("slope_target_moving_10s")) for r in iid_rows
            ) if iid_rows else None,
        },
        "classification_by_iid": {str(k): v for k, v in sorted(classifications.items())},
        "recommendation": recommendation,
    }

    out_dir = pathlib.Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_path = out_dir / f"slope_target_movement_analysis_{stamp}.json"
    with out_path.open("w", encoding="utf-8") as f:
        json.dump(out, f, indent=2)
    print(json.dumps({"analysis_file": str(out_path), "rows": len(rows), "iid_rows": len(iid_rows), "recommendation": recommendation}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

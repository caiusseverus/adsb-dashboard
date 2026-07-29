#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import math
import pathlib
from collections import Counter, defaultdict
from datetime import datetime, timezone
from typing import Any


def _num(v: Any) -> float | None:
    if isinstance(v, (int, float)) and math.isfinite(float(v)):
        return float(v)
    return None


def _q(vals: list[float], q: float) -> float | None:
    vals = [v for v in vals if v is not None]
    if not vals:
        return None
    xs = sorted(vals)
    idx = int(round((len(xs) - 1) * q))
    return xs[max(0, min(len(xs) - 1, idx))]


def _counter_str(rows: list[Any]) -> dict[str, int]:
    c = Counter(rows)
    return {str(k): int(v) for k, v in c.items()}


def _load_rows(path: pathlib.Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    rows.sort(key=lambda r: float(r.get("timestamp") or 0.0))
    return rows


def _non_slope_blocker(row: dict[str, Any]) -> str | None:
    if row.get("strict_gate_pass") is not True:
        return "strict_gate_failed"
    if row.get("holdover") is True:
        return "holdover"
    if str(row.get("quality_gate_fail_reason") or "") not in {"", "None"}:
        return "quality_gate_failed"
    return None


def _shadow_eval_variant(
    row: dict[str, Any],
    variant: str,
    *,
    elapsed_from_freeze_s: float | None,
    stable_threshold_30s: float,
    active_slope_std_p95: float | None,
) -> dict[str, Any]:
    near_zero_pass = bool(row.get("slope_near_zero_window_pass") is True)
    regression_pass = bool(row.get("slope_regression_pass") is True)
    near_zero_fail = str(row.get("slope_near_zero_fail_reason") or "")
    regression_fail = str(row.get("slope_regression_fail_reason") or "")
    moving10 = bool(row.get("slope_target_moving_10s") is True)
    moving30 = bool(row.get("slope_target_moving_30s") is True)
    retained_move_30s = _num(row.get("retained_go_delta_abs_movement_s_30s")) or 0.0
    applied_move_30s = _num(row.get("applied_delta_abs_movement_s_30s")) or 0.0
    nz_required = _num(row.get("slope_near_zero_required_duration_s")) or 10.0
    slope_std = _num(row.get("slope_std"))

    shadow_reason = None
    if variant == "A_freeze_applied_after_first_stable_candidate":
        # Counterfactual: post-freeze near-zero window can accumulate uninterrupted.
        if (not near_zero_pass) and near_zero_fail == "near_zero_window_short" and moving10:
            if elapsed_from_freeze_s is not None and elapsed_from_freeze_s >= nz_required:
                near_zero_pass = True
        # Counterfactual: remove moving-target trend bias.
        if (not regression_pass) and regression_fail in {"regression_not_decreasing", "regression_r2_too_low"} and moving30:
            if active_slope_std_p95 is None or (slope_std is not None and slope_std <= active_slope_std_p95):
                regression_pass = True
    elif variant == "B_freeze_retained_delta_during_slope_window":
        if (not near_zero_pass) and near_zero_fail == "near_zero_window_short" and moving10:
            near_zero_pass = True
        if (not regression_pass) and regression_fail == "regression_not_decreasing" and moving30:
            regression_pass = True
    elif variant == "C_delta_stability_prerequisite":
        stable = retained_move_30s <= stable_threshold_30s and applied_move_30s <= stable_threshold_30s
        if not stable:
            shadow_reason = "delta_unstable_defer_slope_evaluation"
            near_zero_pass = False
            regression_pass = False
        else:
            # unchanged slope gate once stable
            near_zero_pass = bool(row.get("slope_near_zero_window_pass") is True)
            regression_pass = bool(row.get("slope_regression_pass") is True)
    else:
        raise ValueError(f"unknown variant {variant}")

    slope_converged = near_zero_pass or regression_pass
    if shadow_reason is None and not slope_converged:
        if near_zero_fail == "near_zero_window_short":
            shadow_reason = "near_zero_window_short"
        elif regression_fail == "regression_not_decreasing":
            shadow_reason = "regression_not_decreasing"
        elif regression_fail == "regression_r2_too_low":
            shadow_reason = "regression_r2_too_low"
        else:
            shadow_reason = str(row.get("slope_not_converged_subreason") or "slope_not_converged")

    blocker = _non_slope_blocker(row)
    would_promote = slope_converged and blocker is None
    if not slope_converged:
        blocker = blocker or "slope_not_converged"

    safety_flags = {
        "strict_gate_pass": bool(row.get("strict_gate_pass") is True),
        "holdover": bool(row.get("holdover") is True),
        "sync_quality": _num(row.get("sync_quality")),
        "last_update_epoch_abs_residual_deg": _num(row.get("last_update_epoch_abs_residual_deg")),
        "fit_observation_count": _num(row.get("fit_observation_count")),
        "fit_icao_count": _num(row.get("fit_icao_count")),
        "fit_span_s": _num(row.get("fit_span_s")),
        "consecutive_hard_residual_rejects": _num(row.get("consecutive_hard_residual_rejects")),
        "phase_offset_discontinuity_count": _num(row.get("phase_offset_discontinuity_count")),
        "phase_offset_discontinuity_rebased_gradual_drift_count": _num(
            row.get("phase_offset_discontinuity_rebased_gradual_drift_count")
        ),
    }
    return {
        "shadow_freeze_variant": variant,
        "shadow_slope_near_zero_pass": near_zero_pass,
        "shadow_slope_regression_pass": regression_pass,
        "shadow_slope_converged": slope_converged,
        "shadow_slope_not_converged_reason": None if slope_converged else shadow_reason,
        "shadow_would_promote_if_delta_frozen": would_promote,
        "shadow_blocker_if_delta_frozen": None if would_promote else blocker,
        "shadow_safety_flags": safety_flags,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", required=True)
    ap.add_argument("--out", default="tasks/radar_sync_baseline")
    args = ap.parse_args()

    rows = _load_rows(pathlib.Path(args.rows))
    by_iid: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_iid[int(r.get("iid") or -1)].append(r)

    target_iids = [20, 58, 61, 74, 35, 72, 3, 5, 19, 28, 40, 70]
    present_iids = [iid for iid in target_iids if iid in by_iid]

    active_rows = [r for r in rows if r.get("go_operational_active") is True]
    active_sync_quality_p50 = _q([_num(r.get("sync_quality")) for r in active_rows], 0.5) or 0.0
    active_residual_p50 = _q([_num(r.get("last_update_epoch_abs_residual_deg")) for r in active_rows], 0.5)
    active_residual_p95 = _q([_num(r.get("last_update_epoch_abs_residual_deg")) for r in active_rows], 0.95)
    active_residual_p99 = _q([_num(r.get("last_update_epoch_abs_residual_deg")) for r in active_rows], 0.99)
    active_slope_std_p95 = _q([_num(r.get("slope_std")) for r in active_rows], 0.95)
    stable_threshold_30s = _q(
        [_num(r.get("retained_go_delta_abs_movement_s_30s")) for r in active_rows],
        0.95,
    ) or 0.01

    variants = [
        "A_freeze_applied_after_first_stable_candidate",
        "B_freeze_retained_delta_during_slope_window",
        "C_delta_stability_prerequisite",
    ]
    per_variant_counts = {v: {"rows": 0, "slope_converged": 0, "would_promote": 0} for v in variants}
    per_iid: dict[str, dict[str, Any]] = {}

    for iid in present_iids:
        iid_rows = sorted(by_iid[iid], key=lambda r: float(r.get("timestamp") or 0.0))
        freeze_start_ts = None
        for row in iid_rows:
            if (
                row.get("strict_gate_pass") is True
                and (_num(row.get("fit_observation_count")) or 0) >= 120
                and (_num(row.get("fit_icao_count")) or 0) >= 20
            ):
                freeze_start_ts = float(row.get("timestamp") or 0.0)
                break

        shadow_rows_by_variant: dict[str, list[dict[str, Any]]] = {v: [] for v in variants}
        for row in iid_rows:
            row_ts = float(row.get("timestamp") or 0.0)
            elapsed = (row_ts - freeze_start_ts) if freeze_start_ts is not None and row_ts >= freeze_start_ts else None
            for variant in variants:
                shadow = _shadow_eval_variant(
                    row,
                    variant,
                    elapsed_from_freeze_s=elapsed,
                    stable_threshold_30s=stable_threshold_30s,
                    active_slope_std_p95=active_slope_std_p95,
                )
                merged = {**row, **shadow}
                shadow_rows_by_variant[variant].append(merged)
                per_variant_counts[variant]["rows"] += 1
                if shadow["shadow_slope_converged"]:
                    per_variant_counts[variant]["slope_converged"] += 1
                if shadow["shadow_would_promote_if_delta_frozen"]:
                    per_variant_counts[variant]["would_promote"] += 1

        variant_summary: dict[str, Any] = {}
        for variant, vrows in shadow_rows_by_variant.items():
            promote_rows = [r for r in vrows if r.get("shadow_would_promote_if_delta_frozen") is True]
            safety = {
                "promote_rows": len(promote_rows),
                "strict_gate_pass_ratio": (
                    sum(1 for r in promote_rows if r.get("strict_gate_pass") is True) / len(promote_rows)
                    if promote_rows else None
                ),
                "holdover_ratio": (
                    sum(1 for r in promote_rows if r.get("holdover") is True) / len(promote_rows)
                    if promote_rows else None
                ),
                "sync_quality_p50": _q([_num(r.get("sync_quality")) for r in promote_rows], 0.5),
                "residual_p50": _q([_num(r.get("last_update_epoch_abs_residual_deg")) for r in promote_rows], 0.5),
                "residual_p95": _q([_num(r.get("last_update_epoch_abs_residual_deg")) for r in promote_rows], 0.95),
                "residual_p99": _q([_num(r.get("last_update_epoch_abs_residual_deg")) for r in promote_rows], 0.99),
                "fit_obs_p50": _q([_num(r.get("fit_observation_count")) for r in promote_rows], 0.5),
                "fit_icaos_p50": _q([_num(r.get("fit_icao_count")) for r in promote_rows], 0.5),
                "fit_span_p50": _q([_num(r.get("fit_span_s")) for r in promote_rows], 0.5),
                "hard_residual_reject_p95": _q([_num(r.get("consecutive_hard_residual_rejects")) for r in promote_rows], 0.95),
                "phase_discontinuity_max": max((_num(r.get("phase_offset_discontinuity_count")) or 0 for r in promote_rows), default=0),
                "phase_rebase_max": max((_num(r.get("phase_offset_discontinuity_rebased_gradual_drift_count")) or 0 for r in promote_rows), default=0),
            }
            # subsequent instability check after first shadow-promote.
            if promote_rows:
                first_promote_ts = min(float(r.get("timestamp") or 0.0) for r in promote_rows)
                future = [r for r in iid_rows if float(r.get("timestamp") or 0.0) > first_promote_ts]
                safety["subsequent_holdover_within_capture"] = any(r.get("holdover") is True for r in future)
                safety["subsequent_hard_reject_within_capture"] = any((_num(r.get("consecutive_hard_residual_rejects")) or 0) > 0 for r in future)
                safety["period_delta_jump_after_promotion_max_60s"] = max(
                    (_num(r.get("retained_go_delta_abs_movement_s_60s")) or 0 for r in future),
                    default=0.0,
                )
            else:
                safety["subsequent_holdover_within_capture"] = None
                safety["subsequent_hard_reject_within_capture"] = None
                safety["period_delta_jump_after_promotion_max_60s"] = None

            variant_summary[variant] = {
                "rows": len(vrows),
                "shadow_slope_converged_rows": sum(1 for r in vrows if r.get("shadow_slope_converged") is True),
                "shadow_would_promote_rows": len(promote_rows),
                "shadow_blocker_counts": _counter_str(str(r.get("shadow_blocker_if_delta_frozen") or "") for r in vrows),
                "shadow_non_converged_reason_counts": _counter_str(
                    str(r.get("shadow_slope_not_converged_reason") or "") for r in vrows
                ),
                "safety": safety,
            }

        # classification prioritizes A/B/C evidence and safety.
        a_prom = variant_summary["A_freeze_applied_after_first_stable_candidate"]["shadow_would_promote_rows"]
        b_prom = variant_summary["B_freeze_retained_delta_during_slope_window"]["shadow_would_promote_rows"]
        c_prom = variant_summary["C_delta_stability_prerequisite"]["shadow_would_promote_rows"]
        a_safety = variant_summary["A_freeze_applied_after_first_stable_candidate"]["safety"]
        hold_ratio = sum(1 for r in iid_rows if r.get("holdover") is True) / len(iid_rows)
        if len(iid_rows) < 10:
            classification = "insufficient data"
        elif hold_ratio >= 0.4:
            classification = "holdover/transition contaminated"
        elif a_prom > 0 and (a_safety.get("residual_p95") is not None and active_residual_p95 is not None) and a_safety["residual_p95"] <= active_residual_p95:
            classification = "freeze likely helps safely"
        elif a_prom > 0 and (a_safety.get("residual_p95") is not None and active_residual_p95 is not None) and a_safety["residual_p95"] > active_residual_p95:
            classification = "freeze helps but unsafe residuals"
        elif c_prom > a_prom:
            classification = "delta-stability delay likely better than freeze"
        elif a_prom == 0 and b_prom == 0 and c_prom == 0:
            classification = "slope remains unstable independent of delta movement"
        else:
            classification = "insufficient data"

        per_iid[str(iid)] = {
            "rows": len(iid_rows),
            "freeze_start_ts": freeze_start_ts,
            "actual": {
                "go_operational_active_rows": sum(1 for r in iid_rows if r.get("go_operational_active") is True),
                "holdover_rows": sum(1 for r in iid_rows if r.get("holdover") is True),
                "slope_not_converged_rows": sum(
                    1 for r in iid_rows
                    if (r.get("handoff_reason") == "slope_not_converged")
                    or str(r.get("slope_not_converged_subreason") or "") not in {"", "None"}
                ),
            },
            "variants": variant_summary,
            "classification": classification,
        }

    safety_actual_active = {
        "rows": len(active_rows),
        "sync_quality_p50": active_sync_quality_p50,
        "residual_p50": active_residual_p50,
        "residual_p95": active_residual_p95,
        "residual_p99": active_residual_p99,
        "fit_obs_p50": _q([_num(r.get("fit_observation_count")) for r in active_rows], 0.5),
        "fit_icaos_p50": _q([_num(r.get("fit_icao_count")) for r in active_rows], 0.5),
        "fit_span_p50": _q([_num(r.get("fit_span_s")) for r in active_rows], 0.5),
        "hard_residual_reject_p95": _q([_num(r.get("consecutive_hard_residual_rejects")) for r in active_rows], 0.95),
        "active_retained_delta_movement_30s_p95": stable_threshold_30s,
    }

    # Recommendation rule: require shadow safety no worse than active baseline.
    freeze_safe_iids = []
    for iid, detail in per_iid.items():
        s = detail["variants"]["A_freeze_applied_after_first_stable_candidate"]["safety"]
        if (
            detail["classification"] == "freeze likely helps safely"
            and s.get("residual_p95") is not None
            and active_residual_p95 is not None
            and s["residual_p95"] <= active_residual_p95
        ):
            freeze_safe_iids.append(iid)
    if freeze_safe_iids:
        recommendation = "add shadow-only live monitor"
    else:
        recommendation = "diagnostics only"

    out = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "input_rows": str(args.rows),
        "target_iids_requested": target_iids,
        "target_iids_present": present_iids,
        "variants": variants,
        "per_variant_counts": per_variant_counts,
        "safety_actual_active_rows": safety_actual_active,
        "per_iid": per_iid,
        "recommendation": recommendation,
    }

    out_dir = pathlib.Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_path = out_dir / f"shadow_freeze_delta_stability_experiment_{stamp}.json"
    with out_path.open("w", encoding="utf-8") as f:
        json.dump(out, f, indent=2)
    print(json.dumps({"report": str(out_path), "recommendation": recommendation, "present_iids": present_iids}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

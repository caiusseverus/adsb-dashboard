#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import math
import pathlib
import subprocess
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
    i = int(round((len(xs) - 1) * q))
    return xs[max(0, min(len(xs) - 1, i))]


def _load_rows(path: pathlib.Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    rows.sort(key=lambda r: float(r.get("timestamp") or 0.0))
    return rows


def _estimate_step_s(rows: list[dict[str, Any]]) -> float:
    ts = [float(r.get("timestamp") or 0.0) for r in rows]
    if len(ts) < 2:
        return 0.0
    deltas = [b - a for a, b in zip(ts, ts[1:]) if (b - a) > 0]
    return _q(deltas, 0.5) or 0.0


def _classify_iid(stats: dict[str, Any]) -> str:
    n = stats["rows"]
    if n < 30:
        return "insufficient data"
    if stats["shadow_fields_present_ratio"] < 0.05:
        return "insufficient data"
    if stats["shadow_transition_contaminated_dwell_ratio"] >= 0.4:
        return "unsafe/contaminated"
    if stats["shadow_pass_dwell_ratio"] <= 0.01:
        return "no benefit because other gates block"
    if stats["shadow_pass_transient_ratio"] >= 0.8:
        return "no benefit because too transient"
    if (
        stats["shadow_pass_later_active_ratio"] >= 0.7
        and stats["shadow_would_promote_dwell_ratio"] <= 0.01
    ):
        return "no benefit because naturally recovers"
    if stats["shadow_would_promote_dwell_ratio"] <= 0.01:
        return "no benefit because other gates block"
    if (
        stats["shadow_safe_dwell_ratio"] >= 0.1
        and stats["safe_candidate_followup_holdover_rate"] <= stats["actual_active_holdover_rate"]
        and stats["safe_candidate_followup_hard_reject_rate"] <= stats["actual_active_hard_reject_rate"]
    ):
        return "strong future candidate"
    if stats["shadow_safe_dwell_ratio"] >= 0.05:
        return "possible candidate"
    if stats["shadow_unsafe_dwell_ratio"] >= 0.1:
        return "unsafe/contaminated"
    return "possible candidate"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:8000")
    ap.add_argument("--duration-s", type=int, default=1800)
    ap.add_argument("--interval-s", type=float, default=5.0)
    ap.add_argument("--top-n", type=int, default=40)
    ap.add_argument("--label", default="shadow_freeze_live_monitor")
    ap.add_argument("--rows", default="")
    ap.add_argument("--out-dir", default="tasks/radar_sync_baseline")
    args = ap.parse_args()

    out_dir = pathlib.Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    rows_path: pathlib.Path
    if args.rows:
        rows_path = pathlib.Path(args.rows)
    else:
        cmd = [
            "python3", "tools/blocker_baseline_compact.py",
            "--base-url", args.base_url,
            "--duration-s", str(args.duration_s),
            "--interval-s", str(args.interval_s),
            "--top-n", str(args.top_n),
            "--label", args.label,
        ]
        proc = subprocess.run(cmd, check=True, capture_output=True, text=True)
        payload = json.loads(proc.stdout.strip().splitlines()[-1])
        rows_path = pathlib.Path(payload["rows_file"])

    rows = _load_rows(rows_path)
    by_iid: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_iid[int(r.get("iid") or -1)].append(r)

    active_all = [r for r in rows if r.get("go_operational_active") is True]
    active_holdover_rate = sum(1 for r in active_all if r.get("holdover") is True) / len(active_all) if active_all else 1.0
    active_hard_reject_rate = (
        sum(1 for r in active_all if (_num(r.get("consecutive_hard_residual_rejects")) or 0) > 0) / len(active_all)
        if active_all else 1.0
    )
    active_residual_p95 = _q([_num(r.get("last_update_epoch_abs_residual_deg")) for r in active_all], 0.95)

    per_iid: dict[str, dict[str, Any]] = {}
    total_safe_opps = 0
    total_unsafe_opps = 0
    total_contam_opps = 0
    no_benefit_causes = Counter()
    ranked_candidates: list[dict[str, Any]] = []

    for iid, iid_rows in sorted(by_iid.items()):
        n = len(iid_rows)
        step_s = _estimate_step_s(iid_rows)
        actual_operational = [r for r in iid_rows if r.get("go_operational_active") is True]
        actual_slope_blocked = [
            r for r in iid_rows
            if (r.get("handoff_reason") == "slope_not_converged")
            or str(r.get("slope_not_converged_subreason") or "") not in {"", "None"}
        ]
        shadow_would_promote = [r for r in iid_rows if r.get("shadow_delta_freeze_would_promote") is True]
        shadow_pass = [
            r for r in iid_rows
            if bool(r.get("shadow_delta_freeze_variant_a_would_pass"))
            or bool(r.get("shadow_delta_freeze_variant_b_would_pass"))
            or bool(r.get("shadow_delta_stability_variant_c_would_pass"))
        ]
        shadow_safe = [r for r in iid_rows if str(r.get("shadow_delta_freeze_safety_class") or "") == "safe_candidate"]
        shadow_unsafe = [
            r for r in iid_rows
            if str(r.get("shadow_delta_freeze_safety_class") or "") in {"unsafe_residual_risk", "unsafe_hard_reject_risk"}
        ]
        shadow_contam = [r for r in iid_rows if str(r.get("shadow_delta_freeze_safety_class") or "") == "transition_contaminated"]

        total_safe_opps += len(shadow_safe)
        total_unsafe_opps += len(shadow_unsafe)
        total_contam_opps += len(shadow_contam)

        safe_follow_hold = 0
        safe_follow_hr = 0
        pass_later_active = 0
        pass_later_hold = 0
        pass_later_hr = 0
        pass_transient = 0
        pass_other_gate_block = 0
        pass_non_operational_authority = 0
        pass_near_holdover = 0
        pass_insufficient_support = 0
        pass_blocker_counter = Counter()
        next_state_counter = Counter()
        safe_next_state_counter = Counter()
        for row in shadow_pass:
            ts = float(row.get("timestamp") or 0.0)
            later = [r for r in iid_rows if float(r.get("timestamp") or 0.0) > ts]
            if any(r.get("go_operational_active") is True for r in later):
                pass_later_active += 1
            if any(r.get("holdover") is True for r in later):
                pass_later_hold += 1
            if any((_num(r.get("consecutive_hard_residual_rejects")) or 0) > 0 for r in later):
                pass_later_hr += 1
            if len(later) <= 3:
                pass_transient += 1
            blocker = str(row.get("go_operational_blocking_gate") or row.get("shadow_delta_freeze_blocker_if_not") or "")
            if blocker:
                pass_blocker_counter[blocker] += 1
            if row.get("shadow_delta_freeze_support_ok") is False:
                pass_insufficient_support += 1
            if str(row.get("period_authority") or "") != "go_refined":
                pass_non_operational_authority += 1
            if row.get("holdover") is True or row.get("shadow_delta_freeze_recent_holdover") is True:
                pass_near_holdover += 1
            if later:
                next_row = later[0]
                next_state_counter[(str(next_row.get("handoff_state") or ""), str(next_row.get("handoff_reason") or ""))] += 1
            if row.get("shadow_delta_freeze_would_promote") is not True:
                pass_other_gate_block += 1
        for row in shadow_safe:
            ts = float(row.get("timestamp") or 0.0)
            later = [r for r in iid_rows if float(r.get("timestamp") or 0.0) > ts]
            if any(r.get("holdover") is True for r in later):
                safe_follow_hold += 1
            if any((_num(r.get("consecutive_hard_residual_rejects")) or 0) > 0 for r in later):
                safe_follow_hr += 1
            if later:
                next_row = later[0]
                safe_next_state_counter[(str(next_row.get("handoff_state") or ""), str(next_row.get("handoff_reason") or ""))] += 1
        safe_follow_hold_rate = safe_follow_hold / len(shadow_safe) if shadow_safe else 0.0
        safe_follow_hr_rate = safe_follow_hr / len(shadow_safe) if shadow_safe else 0.0
        pass_later_active_ratio = pass_later_active / len(shadow_pass) if shadow_pass else 0.0
        pass_later_hold_ratio = pass_later_hold / len(shadow_pass) if shadow_pass else 0.0
        pass_later_hr_ratio = pass_later_hr / len(shadow_pass) if shadow_pass else 0.0
        pass_transient_ratio = pass_transient / len(shadow_pass) if shadow_pass else 0.0

        stats = {
            "rows": n,
            "shadow_fields_present_ratio": (
                sum(1 for r in iid_rows if r.get("shadow_delta_freeze_safety_class") is not None) / n if n else 0.0
            ),
            "actual_operational_dwell_ratio": len(actual_operational) / n if n else 0.0,
            "actual_operational_dwell_rows": len(actual_operational),
            "actual_operational_dwell_s": len(actual_operational) * step_s,
            "actual_slope_blocked_dwell_ratio": len(actual_slope_blocked) / n if n else 0.0,
            "actual_slope_blocked_dwell_rows": len(actual_slope_blocked),
            "actual_slope_blocked_dwell_s": len(actual_slope_blocked) * step_s,
            "shadow_pass_dwell_ratio": len(shadow_pass) / n if n else 0.0,
            "shadow_pass_dwell_rows": len(shadow_pass),
            "shadow_pass_dwell_s": len(shadow_pass) * step_s,
            "shadow_would_promote_dwell_ratio": len(shadow_would_promote) / n if n else 0.0,
            "shadow_would_promote_dwell_rows": len(shadow_would_promote),
            "shadow_would_promote_dwell_s": len(shadow_would_promote) * step_s,
            "shadow_safe_dwell_ratio": len(shadow_safe) / n if n else 0.0,
            "shadow_safe_dwell_rows": len(shadow_safe),
            "shadow_safe_dwell_s": len(shadow_safe) * step_s,
            "shadow_unsafe_dwell_ratio": len(shadow_unsafe) / n if n else 0.0,
            "shadow_transition_contaminated_dwell_ratio": len(shadow_contam) / n if n else 0.0,
            "shadow_transition_contaminated_dwell_rows": len(shadow_contam),
            "shadow_transition_contaminated_dwell_s": len(shadow_contam) * step_s,
            "shadow_pass_later_active_ratio": pass_later_active_ratio,
            "shadow_pass_later_holdover_ratio": pass_later_hold_ratio,
            "shadow_pass_later_hard_reject_ratio": pass_later_hr_ratio,
            "shadow_pass_later_becomes_active": pass_later_active > 0,
            "shadow_pass_later_enters_holdover_or_hard_reject": (pass_later_hold > 0 or pass_later_hr > 0),
            "shadow_pass_transient_ratio": pass_transient_ratio,
            "safe_candidate_followup_holdover_rate": safe_follow_hold_rate,
            "safe_candidate_followup_hard_reject_rate": safe_follow_hr_rate,
            "actual_active_holdover_rate": active_holdover_rate,
            "actual_active_hard_reject_rate": active_hard_reject_rate,
            "shadow_safe_residual_p95": _q([_num(r.get("last_update_epoch_abs_residual_deg")) for r in shadow_safe], 0.95),
            "shadow_safe_residual_median": _q([_num(r.get("last_update_epoch_abs_residual_deg")) for r in shadow_safe], 0.5),
            "shadow_safe_fit_obs_median": _q([_num(r.get("fit_observation_count")) for r in shadow_safe], 0.5),
            "shadow_safe_fit_icaos_median": _q([_num(r.get("fit_icao_count")) for r in shadow_safe], 0.5),
            "shadow_safe_fit_span_median": _q([_num(r.get("fit_span_s")) for r in shadow_safe], 0.5),
            "shadow_safe_strict_gate_pass_rate": (
                sum(1 for r in shadow_safe if r.get("strict_gate_pass") is True) / len(shadow_safe)
                if shadow_safe else 0.0
            ),
            "shadow_safe_holdover_rate": (
                sum(1 for r in shadow_safe if r.get("holdover") is True) / len(shadow_safe)
                if shadow_safe else 0.0
            ),
            "shadow_safe_hard_reject_rate": (
                sum(1 for r in shadow_safe if (_num(r.get("consecutive_hard_residual_rejects")) or 0) > 0) / len(shadow_safe)
                if shadow_safe else 0.0
            ),
            "most_common_real_blocker_during_shadow_pass": (pass_blocker_counter.most_common(1)[0][0] if pass_blocker_counter else None),
            "next_state_after_shadow_pass_top": [
                {"handoff_state": hs, "handoff_reason": hr, "count": c}
                for (hs, hr), c in next_state_counter.most_common(3)
            ],
            "next_state_after_shadow_pass": (
                {
                    "handoff_state": next_state_counter.most_common(1)[0][0][0],
                    "handoff_reason": next_state_counter.most_common(1)[0][0][1],
                    "count": next_state_counter.most_common(1)[0][1],
                } if next_state_counter else None
            ),
            "shadow_pass_other_gate_block_count": pass_other_gate_block,
            "shadow_pass_non_operational_authority_count": pass_non_operational_authority,
            "shadow_pass_near_holdover_count": pass_near_holdover,
            "shadow_pass_insufficient_support_count": pass_insufficient_support,
            "actual_active_residual_p95": active_residual_p95,
            "shadow_safe_opportunities": {
                "count": len(shadow_safe),
                "dwell_rows": len(shadow_safe),
                "dwell_s": len(shadow_safe) * step_s,
                "residual_median": _q([_num(r.get("last_update_epoch_abs_residual_deg")) for r in shadow_safe], 0.5),
                "residual_p95": _q([_num(r.get("last_update_epoch_abs_residual_deg")) for r in shadow_safe], 0.95),
                "fit_observation_count_median": _q([_num(r.get("fit_observation_count")) for r in shadow_safe], 0.5),
                "fit_icao_count_median": _q([_num(r.get("fit_icao_count")) for r in shadow_safe], 0.5),
                "fit_span_s_median": _q([_num(r.get("fit_span_s")) for r in shadow_safe], 0.5),
                "strict_gate_pass_rate": (
                    sum(1 for r in shadow_safe if r.get("strict_gate_pass") is True) / len(shadow_safe)
                    if shadow_safe else 0.0
                ),
                "holdover_rate": (
                    sum(1 for r in shadow_safe if r.get("holdover") is True) / len(shadow_safe)
                    if shadow_safe else 0.0
                ),
                "hard_reject_rate": (
                    sum(1 for r in shadow_safe if (_num(r.get("consecutive_hard_residual_rejects")) or 0) > 0) / len(shadow_safe)
                    if shadow_safe else 0.0
                ),
                "next_state_outcome": (
                    {
                        "handoff_state": safe_next_state_counter.most_common(1)[0][0][0],
                        "handoff_reason": safe_next_state_counter.most_common(1)[0][0][1],
                        "count": safe_next_state_counter.most_common(1)[0][1],
                    } if safe_next_state_counter else None
                ),
            },
        }
        stats["classification"] = _classify_iid(stats)
        if stats["classification"].startswith("no benefit"):
            if len(shadow_pass) == 0:
                cause = "no shadow pass"
            elif pass_other_gate_block >= len(shadow_pass) * 0.8:
                cause = "shadow pass but another gate blocks"
            elif pass_transient_ratio >= 0.8:
                cause = "shadow pass only for very short dwell"
            elif pass_non_operational_authority >= len(shadow_pass) * 0.8:
                cause = "shadow pass occurs during non-operational authority"
            elif pass_near_holdover >= len(shadow_pass) * 0.5:
                cause = "shadow pass occurs during/near holdover"
            elif pass_later_active_ratio >= 0.7:
                cause = "shadow pass later becomes active without freeze"
            elif pass_later_hold_ratio >= 0.5 or pass_later_hr_ratio >= 0.5:
                cause = "shadow pass followed by hard reject/holdover"
            elif pass_insufficient_support > 0:
                cause = "insufficient support despite shadow pass"
            else:
                cause = "shadow pass but not promotion-eligible"
            stats["no_benefit_cause"] = cause
            no_benefit_causes[cause] += 1
        per_iid[str(iid)] = stats
        ranked_candidates.append({
            "iid": iid,
            "classification": stats["classification"],
            "shadow_safe_dwell_ratio": stats["shadow_safe_dwell_ratio"],
            "shadow_would_promote_dwell_ratio": stats["shadow_would_promote_dwell_ratio"],
            "shadow_pass_dwell_ratio": stats["shadow_pass_dwell_ratio"],
            "actual_operational_dwell_ratio": stats["actual_operational_dwell_ratio"],
            "actual_slope_blocked_dwell_ratio": stats["actual_slope_blocked_dwell_ratio"],
            "most_common_real_blocker_during_shadow_pass": stats["most_common_real_blocker_during_shadow_pass"],
            "no_benefit_cause": stats.get("no_benefit_cause"),
        })

    ranked_candidates.sort(
        key=lambda r: (
            0 if r["classification"] == "strong future candidate" else
            1 if r["classification"] == "possible candidate" else
            2 if r["classification"] == "no benefit because other gates block" else
            3 if r["classification"] == "no benefit because too transient" else
            4 if r["classification"] == "no benefit because naturally recovers" else
            5 if r["classification"] == "unsafe/contaminated" else
            6,
            -r["shadow_safe_dwell_ratio"],
            -r["shadow_pass_dwell_ratio"],
        )
    )

    recommendation = "implement additional diagnostics only"
    class_counts = Counter(v["classification"] for v in per_iid.values())
    if class_counts.get("strong future candidate", 0) > 0:
        recommendation = "consider a narrow shadow-to-live experiment later"
    elif class_counts.get("possible candidate", 0) > 0 and class_counts.get("unsafe/contaminated", 0) > 0:
        recommendation = "investigate a specific IID manually"
    elif class_counts.get("strong future candidate", 0) == 0 and class_counts.get("possible candidate", 0) == 0:
        recommendation = "collect longer 2–4 hour capture"
    elif class_counts.get("possible candidate", 0) > 0 and class_counts.get("strong future candidate", 0) == 0:
        recommendation = "continue passive monitoring only"

    out = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "rows_file": str(rows_path),
        "rows": len(rows),
        "duration_s_requested": args.duration_s if not args.rows else None,
        "totals": {
            "shadow_safe_opportunities": total_safe_opps,
            "shadow_unsafe_opportunities": total_unsafe_opps,
            "shadow_transition_contaminated_opportunities": total_contam_opps,
        },
        "actual_active_baseline": {
            "rows": len(active_all),
            "holdover_rate": active_holdover_rate,
            "hard_reject_rate": active_hard_reject_rate,
            "residual_abs_p95": active_residual_p95,
        },
        "no_benefit_cause_counts": dict(no_benefit_causes),
        "ranked_candidates": ranked_candidates,
        "recommendation": recommendation,
        "per_iid": per_iid,
    }
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_path = out_dir / f"shadow_freeze_live_monitor_report_{stamp}.json"
    with out_path.open("w", encoding="utf-8") as f:
        json.dump(out, f, indent=2)
    print(json.dumps({"report": str(out_path), "rows_file": str(rows_path), "rows": len(rows)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

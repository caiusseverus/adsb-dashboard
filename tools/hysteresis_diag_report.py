#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path


def _load_rows(path: Path) -> list[dict]:
    rows: list[dict] = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            rows.append(json.loads(line))
    return rows


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("rows_jsonl", type=Path)
    args = ap.parse_args()

    rows = _load_rows(args.rows_jsonl)
    rows.sort(key=lambda r: (int(r.get("iid", -1)), float(r.get("timestamp", 0.0))))

    hysteresis = [r for r in rows if r.get("go_operational_blocking_gate") == "go_readiness_hysteresis"]
    by_iid = Counter(int(r["iid"]) for r in hysteresis)
    streak_dist = Counter(int(r.get("go_operational_ready_streak") or 0) for r in hysteresis)
    reset_reason_dist = Counter((r.get("go_operational_streak_reset_reason") or "null") for r in hysteresis)
    reset_gate_dist = Counter((r.get("go_operational_streak_reset_gate") or "null") for r in hysteresis)
    soft_interaction = sum(1 for r in hysteresis if bool(r.get("go_operational_soft_failure_active")))
    stuck_ge_threshold = []
    promote_after_hyst: set[int] = set()
    end_hyst: dict[int, dict] = {}
    reset_to_gate = Counter()

    by_iid_rows: dict[int, list[dict]] = defaultdict(list)
    for r in rows:
        by_iid_rows[int(r.get("iid", -1))].append(r)

    for iid, seq in by_iid_rows.items():
        seen_hyst = False
        for i, r in enumerate(seq):
            gate = r.get("go_operational_blocking_gate")
            if gate == "go_readiness_hysteresis":
                seen_hyst = True
                streak = int(r.get("go_operational_ready_streak") or 0)
                threshold = int(r.get("go_operational_promotion_threshold") or 0)
                soft = bool(r.get("go_operational_soft_failure_active"))
                if threshold > 0 and streak >= threshold and not soft and not bool(r.get("go_operational_active")):
                    stuck_ge_threshold.append({
                        "iid": iid,
                        "timestamp": r.get("timestamp"),
                        "ready_streak": streak,
                        "threshold": threshold,
                        "soft_failure_active": soft,
                        "hysteresis_decision": r.get("go_operational_hysteresis_decision"),
                        "handoff_reason": r.get("handoff_reason"),
                    })
                if i + 1 < len(seq):
                    nxt = seq[i + 1]
                    nxt_gate = nxt.get("go_operational_blocking_gate")
                    if nxt_gate != "go_readiness_hysteresis":
                        reset_to_gate[nxt_gate or "null"] += 1
            if seen_hyst and bool(r.get("go_operational_active")) and (r.get("go_operational_blocking_gate") is None):
                promote_after_hyst.add(iid)
        if seq and seq[-1].get("go_operational_blocking_gate") == "go_readiness_hysteresis":
            last = seq[-1]
            end_hyst[iid] = {
                "ready_streak": last.get("go_operational_ready_streak"),
                "threshold": last.get("go_operational_promotion_threshold"),
                "hysteresis_decision": last.get("go_operational_hysteresis_decision"),
                "streak_reset_reason": last.get("go_operational_streak_reset_reason"),
                "streak_reset_gate": last.get("go_operational_streak_reset_gate"),
                "soft_failure_active": last.get("go_operational_soft_failure_active"),
            }

    out = {
        "rows_total": len(rows),
        "hysteresis_rows_total": len(hysteresis),
        "hysteresis_rows_by_iid": dict(sorted(by_iid.items())),
        "ready_streak_distribution": dict(sorted(streak_dist.items())),
        "rows_streak_gte_threshold_not_promoted_no_soft_failure": stuck_ge_threshold,
        "reset_reason_distribution": dict(reset_reason_dist),
        "reset_gate_distribution": dict(reset_gate_dist),
        "soft_failure_interaction_count": soft_interaction,
        "hysteresis_iids_that_later_promote": sorted(promote_after_hyst),
        "hysteresis_resets_to_blocker_distribution": dict(reset_to_gate),
        "iids_ending_capture_in_hysteresis": end_hyst,
    }
    print(json.dumps(out, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import math
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Summarize transport-vs-sync diagnostics by minute.")
    ap.add_argument("--capture", required=True, help="NDJSON from tools/radar_sync_capture.py with --include-status.")
    ap.add_argument("--rows", required=True, help="Compact blocker rows JSONL.")
    return ap.parse_args()


def _num(value: Any) -> float | None:
    if isinstance(value, (int, float)) and math.isfinite(float(value)):
        return float(value)
    return None


def _q(values: list[float], p: float) -> float | None:
    if not values:
        return None
    vals = sorted(values)
    idx = min(len(vals) - 1, int(len(vals) * p))
    return vals[idx]


def _corr(xs: list[float], ys: list[float]) -> float | None:
    if len(xs) != len(ys) or len(xs) < 2:
        return None
    mx = sum(xs) / len(xs)
    my = sum(ys) / len(ys)
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    den_x = sum((x - mx) ** 2 for x in xs)
    den_y = sum((y - my) ** 2 for y in ys)
    den = math.sqrt(den_x * den_y)
    if den == 0:
        return None
    return num / den


def _delta(curr: dict[str, Any], prev: dict[str, Any], key: str) -> float:
    a = _num(curr.get(key)) or 0.0
    b = _num(prev.get(key)) or 0.0
    return max(0.0, a - b)


def load_transport(capture_path: Path) -> tuple[dict[int, dict[str, Any]], bool]:
    minute_samples: dict[int, list[dict[str, Any]]] = defaultdict(list)
    with capture_path.open() as f:
        for line in f:
            rec = json.loads(line)
            if rec.get("endpoint") != "api/status" or not rec.get("ok"):
                continue
            payload = rec.get("payload") or {}
            radar_core = payload.get("radar_core") or {}
            transport = (radar_core.get("transport") or {}).get("python_event_queue") or {}
            go_ingest = (radar_core.get("transport") or {}).get("go_ingest") or {}
            minute = int((float(rec.get("capture_monotonic_s") or 0.0)) // 60)
            minute_samples[minute].append({
                "capture_s": float(rec.get("capture_monotonic_s") or 0.0),
                "python": transport,
                "go": go_ingest,
            })

    out: dict[int, dict[str, Any]] = {}
    starvation = False
    for minute, samples in sorted(minute_samples.items()):
        samples.sort(key=lambda row: row["capture_s"])
        first = samples[0]
        last = samples[-1]
        duration_s = max(1.0, last["capture_s"] - first["capture_s"])
        py_first = first["python"]
        py_last = last["python"]
        go_first = first["go"]
        go_last = last["go"]

        sent = _delta(py_last, py_first, "radar_events_sent_total")
        dropped = _delta(py_last, py_first, "radar_events_dropped_total")
        queued = _delta(py_last, py_first, "radar_events_queued_total")
        seen = _delta(py_last, py_first, "radar_events_seen_total")
        go_received = _delta(go_last, go_first, "radar_events_received_total")
        go_decoded = _delta(go_last, go_first, "radar_events_decoded_total")
        go_dispatched = _delta(go_last, go_first, "radar_events_dispatch_total")

        queue_p50 = _num(py_last.get("event_queue_depth_p50")) or 0.0
        queue_p95 = _num(py_last.get("event_queue_depth_p95")) or 0.0
        queue_max = _num(py_last.get("event_queue_depth_max")) or 0.0
        if queue_p50 >= 0.95 * 2000 and queue_p95 >= 0.95 * 2000:
            starvation = True

        out[minute] = {
            "offered_radar_events_per_s": round(seen / duration_s, 3),
            "queued_per_s": round(queued / duration_s, 3),
            "sent_per_s": round(sent / duration_s, 3),
            "dropped_per_s": round(dropped / duration_s, 3),
            "drop_pct": round((dropped / seen) * 100.0, 3) if seen > 0 else None,
            "queue_depth_p50": queue_p50,
            "queue_depth_p95": queue_p95,
            "queue_depth_max": queue_max,
            "enqueue_to_send_age_ms_p50": _num(py_last.get("event_enqueue_to_send_age_ms_p50")),
            "enqueue_to_send_age_ms_p95": _num(py_last.get("event_enqueue_to_send_age_ms_p95")),
            "enqueue_to_send_age_ms_max": _num(py_last.get("event_enqueue_to_send_age_ms_max")),
            "sender_loop_encode_time_us_p50": _num(py_last.get("sender_loop_encode_time_us_p50")),
            "sender_loop_encode_time_us_p95": _num(py_last.get("sender_loop_encode_time_us_p95")),
            "sender_loop_write_time_us_p50": _num(py_last.get("sender_loop_write_time_us_p50")),
            "sender_loop_write_time_us_p95": _num(py_last.get("sender_loop_write_time_us_p95")),
            "go_received_per_s": round(go_received / duration_s, 3),
            "go_decoded_per_s": round(go_decoded / duration_s, 3),
            "go_dispatched_per_s": round(go_dispatched / duration_s, 3),
            "go_read_latency_us_p50": _num(go_last.get("radar_event_read_latency_us_p50")),
            "go_read_latency_us_p95": _num(go_last.get("radar_event_read_latency_us_p95")),
            "go_decode_us_p50": _num(go_last.get("radar_event_decode_us_p50")),
            "go_decode_us_p95": _num(go_last.get("radar_event_decode_us_p95")),
            "go_dispatch_us_p50": _num(go_last.get("radar_event_dispatch_us_p50")),
            "go_dispatch_us_p95": _num(go_last.get("radar_event_dispatch_us_p95")),
            "go_ingest_hint": go_last.get("radar_event_ingest_hint"),
        }
    return out, starvation


def load_sync(rows_path: Path) -> dict[int, dict[str, Any]]:
    rows_by_minute: dict[int, list[dict[str, Any]]] = defaultdict(list)
    rows = [json.loads(line) for line in rows_path.open()]
    start = min(float(r.get("timestamp") or 0.0) for r in rows) if rows else 0.0
    for row in rows:
        minute = int((float(row.get("timestamp") or start) - start) // 60)
        rows_by_minute[minute].append(row)

    out: dict[int, dict[str, Any]] = {}
    for minute, items in sorted(rows_by_minute.items()):
        fit_obs = [_num(r.get("fit_observation_count")) or 0.0 for r in items]
        fit_icao = [_num(r.get("fit_icao_count")) or 0.0 for r in items]
        fit_span = [_num(r.get("fit_span_s")) or 0.0 for r in items]
        df11_states = Counter(str(r.get("df11_verification_state")) for r in items)
        out[minute] = {
            "hard_residual_reject_rows": sum(
                1
                for r in items
                if str(r.get("holdover_reason") or "").startswith("hard_residual_reject")
                or (_num(r.get("consecutive_hard_residual_rejects")) or 0.0) > 0.0
            ),
            "holdover_rows": sum(1 for r in items if r.get("holdover") is True),
            "candidate_delta_not_stable_rows": sum(
                1 for r in items if r.get("candidate_internal_gate_first_failed") == "candidate_delta_not_stable"
            ),
            "fit_obs_p50": _q(fit_obs, 0.50),
            "fit_icao_p50": _q(fit_icao, 0.50),
            "fit_span_p50": _q(fit_span, 0.50),
            "df11_verifier_states": dict(df11_states),
            "lock_eligibility_rows": sum(1 for r in items if r.get("candidate_lock_eligible") is True),
            "refined_locked_rows": sum(1 for r in items if r.get("handoff_state") == "REFINED_LOCKED"),
            "active_refined_worse_rows": sum(
                1
                for r in items
                if r.get("go_operational_active")
                and (
                    r.get("df11_verification_state") == "refined_worse"
                    or r.get("df11_refined_better_than_base") is False
                )
            ),
        }
    return out


def main() -> int:
    args = parse_args()
    transport, starvation = load_transport(Path(args.capture))
    sync = load_sync(Path(args.rows))
    minutes = sorted(set(transport) | set(sync))
    by_minute: dict[int, dict[str, Any]] = {}
    for minute in minutes:
        by_minute[minute] = {
            "transport": transport.get(minute, {}),
            "sync": sync.get(minute, {}),
        }

    drop_rates = [transport[m]["dropped_per_s"] for m in minutes if m in transport and m in sync]
    age_p95 = [transport[m]["enqueue_to_send_age_ms_p95"] or 0.0 for m in minutes if m in transport and m in sync]
    hard_rejects = [float(sync[m]["hard_residual_reject_rows"]) for m in minutes if m in transport and m in sync]
    candidate_unstable = [float(sync[m]["candidate_delta_not_stable_rows"]) for m in minutes if m in transport and m in sync]
    fit_support = [float(sync[m]["fit_obs_p50"] or 0.0) for m in minutes if m in transport and m in sync]
    queue_p95 = [float(transport[m]["queue_depth_p95"]) for m in minutes if m in transport and m in sync]
    df11_insufficient = [
        float((sync[m]["df11_verifier_states"].get("insufficient_data", 0) + sync[m]["df11_verifier_states"].get("unavailable", 0)))
        for m in minutes if m in transport and m in sync
    ]

    report = {
        "classification": "persistent_starvation" if starvation else "variable_pressure",
        "by_minute": by_minute,
        "correlation": {
            "drop_rate_vs_hard_residual_reject": _corr(drop_rates, hard_rejects),
            "send_age_vs_hard_residual_reject": _corr(age_p95, hard_rejects),
            "drop_rate_vs_candidate_delta_not_stable": _corr(drop_rates, candidate_unstable),
            "drop_rate_vs_df11_insufficient_or_unavailable": _corr(drop_rates, df11_insufficient),
            "queue_depth_vs_fit_obs_p50": _corr(queue_p95, fit_support),
        },
        "ordering_assessment": {
            "per_iid_order_required": True,
            "global_order_required": False,
            "reason": (
                "Go ingest fans raw events into per-IID builders/states/accumulators. "
                "The queue currently preserves one global FIFO, but the operational semantics are driven by IID-local "
                "timestamped processing in burst builders and sync state. Any future batching must preserve event order within each IID."
            ),
        },
    }
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

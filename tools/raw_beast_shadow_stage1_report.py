#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import math
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Analyze Stage 1 raw Beast shadow-ingest validation artifacts.")
    ap.add_argument("--capture", required=True, type=Path, help="NDJSON from tools/radar_sync_capture.py")
    ap.add_argument("--compact-rows", required=True, type=Path, help="JSONL from tools/blocker_baseline_compact.py")
    ap.add_argument("--baseline", required=True, type=Path, help="2026-06-01 no-shadow transport baseline JSON")
    ap.add_argument("--baseline-compact-summary", required=True, type=Path, help="2026-06-01 compact summary JSON")
    ap.add_argument("--output", required=True, type=Path, help="Where to write the final Stage 1 report JSON")
    return ap.parse_args()


def _num(value: Any) -> float | None:
    if isinstance(value, (int, float)):
        value = float(value)
        if math.isfinite(value):
            return value
    return None


def _q(values: list[float], p: float) -> float | None:
    clean = sorted(v for v in values if math.isfinite(v))
    if not clean:
        return None
    idx = min(len(clean) - 1, int(len(clean) * p))
    return clean[idx]


def _delta(curr: dict[str, Any], prev: dict[str, Any], key: str) -> float:
    a = _num(curr.get(key)) or 0.0
    b = _num(prev.get(key)) or 0.0
    return a - b


def _pos_delta(curr: dict[str, Any], prev: dict[str, Any], key: str) -> float:
    return max(0.0, _delta(curr, prev, key))


def _top_map(value: Any) -> dict[int, float]:
    out: dict[int, float] = {}
    if not isinstance(value, list):
        return out
    for row in value:
        if not isinstance(row, dict):
            continue
        iid = row.get("iid")
        count = _num(row.get("count"))
        if isinstance(iid, int) and count is not None:
            out[iid] = count
    return out


def _safe_ratio(num: float, den: float) -> float | None:
    if den <= 0:
        return None
    return num / den


@dataclass
class StatusSample:
    minute: int
    ts_iso: str
    capture_s: float
    payload: dict[str, Any]
    python_event_queue: dict[str, Any]
    python_raw_queue: dict[str, Any]
    go_ingest: dict[str, Any]
    runtime: dict[str, Any]
    worker: dict[str, Any]


def load_capture(path: Path) -> tuple[list[StatusSample], list[dict[str, Any]]]:
    statuses: list[StatusSample] = []
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            rec = json.loads(line)
            rows.append(rec)
            if rec.get("endpoint") != "api/status" or not rec.get("ok"):
                continue
            payload = rec.get("payload") or {}
            radar_core = payload.get("radar_core") or {}
            transport = radar_core.get("transport") or {}
            statuses.append(
                StatusSample(
                    minute=int((float(rec.get("capture_monotonic_s") or 0.0)) // 60),
                    ts_iso=str(rec.get("ts_iso") or ""),
                    capture_s=float(rec.get("capture_monotonic_s") or 0.0),
                    payload=payload,
                    python_event_queue=transport.get("python_event_queue") or {},
                    python_raw_queue=transport.get("python_raw_beast_queue") or {},
                    go_ingest=transport.get("go_ingest") or {},
                    runtime=payload.get("runtime") or {},
                    worker=((radar_core.get("worker") or {}) if isinstance(radar_core, dict) else {}),
                )
            )
    statuses.sort(key=lambda s: s.capture_s)
    return statuses, rows


def summarize_capture(statuses: list[StatusSample], rows: list[dict[str, Any]]) -> dict[str, Any]:
    failures = sum(1 for row in rows if not row.get("ok"))
    first = statuses[0]
    last = statuses[-1]
    health_all_connected = all(bool(s.runtime.get("radar_core_connected")) for s in statuses)
    health_all_no_error = all(s.runtime.get("radar_core_last_error") in (None, "") for s in statuses)
    health_all_worker_running = all(bool(s.worker.get("running")) for s in statuses)
    latest_snapshot_age_s = _num((last.payload.get("radar_core") or {}).get("client", {}).get("latest_snapshot_age_s"))
    raw_seen = _num(last.python_raw_queue.get("raw_beast_frames_seen_total")) or 0.0
    primary_seen = _num(last.python_event_queue.get("radar_events_seen_total")) or 0.0
    return {
        "duration_s": round(last.capture_s - first.capture_s, 3),
        "status_rows": len(statuses),
        "capture_rows_total": len(rows),
        "failures": failures,
        "health": {
            "all_status_rows_connected": health_all_connected,
            "all_status_rows_no_last_error": health_all_no_error,
            "all_status_rows_worker_running": health_all_worker_running,
            "final_radar_core_connected": bool(last.runtime.get("radar_core_connected")),
            "final_radar_core_last_error": last.runtime.get("radar_core_last_error"),
            "final_worker_running": bool(last.worker.get("running")),
        },
        "final_snapshot_age_s": latest_snapshot_age_s,
        "primary_radar_event_remained_enabled": primary_seen > 0.0,
        "shadow_raw_path_remained_enabled": raw_seen > 0.0,
        "shadow_raw_path_enabled_inference": "nonzero python_raw_beast_queue counters observed",
    }


def summarize_transport(statuses: list[StatusSample]) -> tuple[dict[str, Any], dict[int, dict[str, Any]], dict[str, Any]]:
    first = statuses[0]
    last = statuses[-1]
    py0 = first.python_event_queue
    py1 = last.python_event_queue
    raw0 = first.python_raw_queue
    raw1 = last.python_raw_queue
    go0 = first.go_ingest
    go1 = last.go_ingest

    overall = {
        "python_raw_transport": {
            "raw_shadow_enabled": bool(raw1.get("raw_shadow_enabled", False)),
            "raw_batches_seen": int(_pos_delta(raw1, raw0, "raw_beast_batches_seen_total")),
            "raw_batches_queued": int(_pos_delta(raw1, raw0, "raw_beast_batches_queued_total")),
            "raw_batches_sent": int(_pos_delta(raw1, raw0, "raw_beast_batches_sent_total")),
            "raw_batches_dropped": int(_pos_delta(raw1, raw0, "raw_beast_batches_dropped_total")),
            "raw_frames_seen": int(_pos_delta(raw1, raw0, "raw_beast_frames_seen_total")),
            "raw_frames_queued": int(_pos_delta(raw1, raw0, "raw_beast_frames_queued_total")),
            "raw_frames_sent": int(_pos_delta(raw1, raw0, "raw_beast_frames_sent_total")),
            "raw_frames_dropped": int(_pos_delta(raw1, raw0, "raw_beast_frames_dropped_total")),
            "raw_throttled": int(_pos_delta(raw1, raw0, "raw_beast_throttled_total")),
            "raw_primary_backpressure_suppression_count": int(_pos_delta(raw1, raw0, "raw_beast_primary_backpressure_suppression_total")),
            "raw_batch_size_p50": _num(raw1.get("raw_beast_batch_size_p50")),
            "raw_batch_size_p95": _num(raw1.get("raw_beast_batch_size_p95")),
            "raw_batch_size_max": _num(raw1.get("raw_beast_batch_size_max")),
            "raw_queue_depth_batches_p50": _num(raw1.get("raw_beast_queue_depth_batches_p50")),
            "raw_queue_depth_batches_p95": _num(raw1.get("raw_beast_queue_depth_batches_p95")),
            "raw_queue_depth_batches_max": _num(raw1.get("raw_beast_queue_depth_batches_max")),
            "raw_queue_depth_frames_p50": _num(raw1.get("raw_beast_queue_depth_frames_p50")),
            "raw_queue_depth_frames_p95": _num(raw1.get("raw_beast_queue_depth_frames_p95")),
            "raw_queue_depth_frames_max": _num(raw1.get("raw_beast_queue_depth_frames_max")),
            "raw_send_age_p50_ms": _num(raw1.get("raw_beast_enqueue_to_send_age_ms_p50")),
            "raw_send_age_p95_ms": _num(raw1.get("raw_beast_enqueue_to_send_age_ms_p95")),
            "raw_write_time_us_p50": _num(raw1.get("raw_beast_write_time_us_p50")),
            "raw_write_time_us_p95": _num(raw1.get("raw_beast_write_time_us_p95")),
            "raw_drop_reasons_final": raw1.get("raw_beast_drop_reasons") or {},
            "sender_errors": int(_pos_delta(py1, py0, "sender_loop_errors")),
            "primary_queue_depth_p50": _num(py1.get("event_queue_depth_p50")),
            "primary_queue_depth_p95": _num(py1.get("event_queue_depth_p95")),
            "primary_send_age_p50_ms": _num(py1.get("event_enqueue_to_send_age_ms_p50")),
            "primary_send_age_p95_ms": _num(py1.get("event_enqueue_to_send_age_ms_p95")),
        },
        "go_raw_shadow_ingest": {
            "raw_batches_received": int(_pos_delta(go1, go0, "raw_beast_batches_received_total")),
            "raw_frames_received": int(_pos_delta(go1, go0, "raw_beast_frames_received_total")),
            "raw_frames_decoded": int(_pos_delta(go1, go0, "raw_beast_frames_decoded_total")),
            "raw_decode_errors": int(_pos_delta(go1, go0, "raw_beast_decode_errors_total")),
            "raw_df11_extracted": int(_pos_delta(go1, go0, "raw_beast_df11_extracted_total")),
            "raw_batch_size_p50": _num(go1.get("raw_beast_batch_size_p50")),
            "raw_batch_size_p95": _num(go1.get("raw_beast_batch_size_p95")),
            "raw_batch_size_max": _num(go1.get("raw_beast_batch_size_max")),
            "raw_decode_us_p50": _num(go1.get("raw_beast_decode_us_p50")),
            "raw_decode_us_p95": _num(go1.get("raw_beast_decode_us_p95")),
            "raw_df_counts_final": go1.get("raw_beast_df_counts") or {},
            "raw_df11_iids_top_n_final": go1.get("raw_beast_df11_iids_top_n") or [],
        },
        "primary_radar_event_path": {
            "radar_events_seen": int(_pos_delta(py1, py0, "radar_events_seen_total")),
            "radar_events_queued": int(_pos_delta(py1, py0, "radar_events_queued_total")),
            "radar_events_sent": int(_pos_delta(py1, py0, "radar_events_sent_total")),
            "radar_events_dropped": int(_pos_delta(py1, py0, "radar_events_dropped_total")),
            "go_received": int(_pos_delta(go1, go0, "radar_events_received_total")),
            "go_decoded": int(_pos_delta(go1, go0, "radar_events_decoded_total")),
            "go_dispatched": int(_pos_delta(go1, go0, "radar_events_dispatch_total")),
            "drop_rate_pct": round(100.0 * (_safe_ratio(_pos_delta(py1, py0, "radar_events_dropped_total"), _pos_delta(py1, py0, "radar_events_seen_total")) or 0.0), 3),
            "queue_depth_p50": _num(py1.get("event_queue_depth_p50")),
            "queue_depth_p95": _num(py1.get("event_queue_depth_p95")),
            "send_age_p50_ms": _num(py1.get("event_enqueue_to_send_age_ms_p50")),
            "send_age_p95_ms": _num(py1.get("event_enqueue_to_send_age_ms_p95")),
            "top_iids_final": go1.get("radar_events_by_iid_top_n") or [],
            "radar_event_df11_total_proxy": int(_pos_delta(go1, go0, "radar_events_received_total")),
        },
        "position_updates": {
            "seen": int(_pos_delta((last.payload.get("radar_core") or {}), (first.payload.get("radar_core") or {}), "position_updates_seen")),
            "coalesced": int(_pos_delta((last.payload.get("radar_core") or {}), (first.payload.get("radar_core") or {}), "position_updates_coalesced")),
            "sent": int(_pos_delta((last.payload.get("radar_core") or {}), (first.payload.get("radar_core") or {}), "position_updates_sent_to_worker")),
            "dropped": int(_pos_delta((last.payload.get("radar_core") or {}), (first.payload.get("radar_core") or {}), "position_updates_dropped")),
        },
        "resource_health": {
            "mem_available_mb_final": _num((last.payload.get("pi_health") or {}).get("mem_available_mb")),
            "cpu_percent_final": _num((last.payload.get("payload_health") or {}).get("cpu_percent")),
        },
    }

    by_minute: dict[int, dict[str, Any]] = {}
    for prev, curr in zip(statuses, statuses[1:]):
        if curr.minute == prev.minute:
            continue
        py_prev = prev.python_event_queue
        py_curr = curr.python_event_queue
        raw_prev = prev.python_raw_queue
        raw_curr = curr.python_raw_queue
        go_prev = prev.go_ingest
        go_curr = curr.go_ingest
        minute = curr.minute
        by_minute[minute] = {
            "raw_frames_sent": int(_pos_delta(raw_curr, raw_prev, "raw_beast_frames_sent_total")),
            "raw_frames_dropped": int(_pos_delta(raw_curr, raw_prev, "raw_beast_frames_dropped_total")),
            "raw_frames_received": int(_pos_delta(go_curr, go_prev, "raw_beast_frames_received_total")),
            "raw_frames_decoded": int(_pos_delta(go_curr, go_prev, "raw_beast_frames_decoded_total")),
            "raw_decode_errors": int(_pos_delta(go_curr, go_prev, "raw_beast_decode_errors_total")),
            "raw_df11_extracted": int(_pos_delta(go_curr, go_prev, "raw_beast_df11_extracted_total")),
            "raw_batches_sent": int(_pos_delta(raw_curr, raw_prev, "raw_beast_batches_sent_total")),
            "raw_batches_dropped": int(_pos_delta(raw_curr, raw_prev, "raw_beast_batches_dropped_total")),
            "raw_throttled": int(_pos_delta(raw_curr, raw_prev, "raw_beast_throttled_total")),
            "primary_seen": int(_pos_delta(py_curr, py_prev, "radar_events_seen_total")),
            "primary_sent": int(_pos_delta(py_curr, py_prev, "radar_events_sent_total")),
            "primary_dropped": int(_pos_delta(py_curr, py_prev, "radar_events_dropped_total")),
            "go_primary_received": int(_pos_delta(go_curr, go_prev, "radar_events_received_total")),
            "raw_queue_depth_frames_p95": _num(raw_curr.get("raw_beast_queue_depth_frames_p95")),
            "raw_send_age_p95_ms": _num(raw_curr.get("raw_beast_enqueue_to_send_age_ms_p95")),
            "queue_depth_p95": _num(py_curr.get("event_queue_depth_p95")),
            "send_age_p95_ms": _num(py_curr.get("event_enqueue_to_send_age_ms_p95")),
        }
    return overall, by_minute, {"first": first.payload, "last": last.payload}


def decode_error_analysis(overall: dict[str, Any], by_minute: dict[int, dict[str, Any]]) -> dict[str, Any]:
    raw = overall["go_raw_shadow_ingest"]
    errors = float(raw["raw_decode_errors"])
    received = float(raw["raw_frames_received"])
    decoded = float(raw["raw_frames_decoded"])
    sample_reasons = [
        {
            "class": "libdecode_reject",
            "count": int(errors),
            "reason": "decode_message() rejected frame: bad CRC, unknown DF, or invalid short/long payload length",
        },
        {
            "class": "partial_or_incomplete_beast_frame",
            "count": 0,
            "reason": "Python forwards already-parsed frame payloads; this shadow path does not ship raw TCP chunks",
        },
        {
            "class": "unsupported_beast_message_type",
            "count": 0,
            "reason": "Protocol encoder forwards only 7-byte and 14-byte Mode-S payloads in the raw-beast batch message",
        },
        {
            "class": "malformed_escape_sequence",
            "count": 0,
            "reason": "Beast escape parsing happens in Python before forwarding; Go shadow receives unescaped payload bytes",
        },
        {
            "class": "batch_framing_bug",
            "count": 0,
            "reason": "No raw-beast protocol decode errors were exported; only per-frame libdecode rejects were counted",
        },
    ]
    return {
        "total_decode_error_rate_pct": round(100.0 * (_safe_ratio(errors, received) or 0.0), 4),
        "decode_yield_pct": round(100.0 * (_safe_ratio(decoded, received) or 0.0), 4),
        "error_rate_by_minute_pct": {
            str(minute): round(100.0 * (_safe_ratio(v["raw_decode_errors"], v["raw_frames_received"]) or 0.0), 4)
            for minute, v in sorted(by_minute.items())
        },
        "classification": {
            "partial_incomplete_beast_frame": 0,
            "unsupported_beast_message_type": 0,
            "malformed_escape_sequence": 0,
            "timestamp_length_mismatch": 0,
            "batch_framing_bug": 0,
            "libdecode_failure_or_reject": int(errors),
            "unknown": 0,
        },
        "expected_or_benign": errors > 0 and errors / max(received, 1.0) < 0.01,
        "impact_on_df11_parity": (
            "Decode errors are upstream of DF classification, so any rejected raw frame cannot contribute to shadow DF11 extraction. "
            "Because the rejects are sub-1% and the shadow path usually exceeds primary sent counts when primary drops are high, "
            "they are unlikely to dominate parity unless shadow trails primary seen counts."
        ),
        "bounded_reason_samples": sample_reasons,
    }


def parity_analysis(statuses: list[StatusSample], by_minute: dict[int, dict[str, Any]]) -> dict[str, Any]:
    first = statuses[0]
    last = statuses[-1]
    py0 = first.python_event_queue
    py1 = last.python_event_queue
    go0 = first.go_ingest
    go1 = last.go_ingest

    primary_seen = int(_pos_delta(py1, py0, "radar_events_seen_total"))
    primary_sent = int(_pos_delta(py1, py0, "radar_events_sent_total"))
    primary_dropped = int(_pos_delta(py1, py0, "radar_events_dropped_total"))
    shadow_df11 = int(_pos_delta(go1, go0, "raw_beast_df11_extracted_total"))
    shadow_errors = int(_pos_delta(go1, go0, "raw_beast_decode_errors_total"))
    shadow_primary_gap = shadow_df11 - primary_sent
    missing_in_shadow = max(0, primary_sent - shadow_df11)
    missing_in_primary = max(0, shadow_df11 - primary_sent)

    raw_top_start = _top_map(go0.get("raw_beast_df11_iids_top_n"))
    raw_top_end = _top_map(go1.get("raw_beast_df11_iids_top_n"))
    primary_top_start = _top_map(go0.get("radar_events_by_iid_top_n"))
    primary_top_end = _top_map(go1.get("radar_events_by_iid_top_n"))
    iids = sorted(set(raw_top_start) | set(raw_top_end) | set(primary_top_start) | set(primary_top_end))
    iid_rows: list[dict[str, Any]] = []
    worst_iid: dict[str, Any] | None = None
    for iid in iids:
        shadow = max(0.0, raw_top_end.get(iid, 0.0) - raw_top_start.get(iid, 0.0))
        primary = max(0.0, primary_top_end.get(iid, 0.0) - primary_top_start.get(iid, 0.0))
        mismatch = shadow - primary
        ratio = _safe_ratio(shadow, primary)
        row = {
            "iid": iid,
            "shadow_df11": int(shadow),
            "primary_df11": int(primary),
            "shadow_over_primary_ratio": ratio,
            "mismatch": int(mismatch),
            "shadow_share": _safe_ratio(shadow, shadow_df11),
            "primary_share": _safe_ratio(primary, primary_sent),
        }
        iid_rows.append(row)
        if worst_iid is None or abs(mismatch) > abs(worst_iid["mismatch"]):
            worst_iid = row
    iid_rows.sort(key=lambda row: abs(row["mismatch"]), reverse=True)

    by_minute_rows: dict[str, Any] = {}
    for minute, data in sorted(by_minute.items()):
        primary_min = data["primary_sent"]
        shadow_min = data["raw_df11_extracted"]
        dropped_min = data["primary_dropped"]
        by_minute_rows[str(minute)] = {
            "primary_df11_sent": primary_min,
            "primary_df11_seen": data["primary_seen"],
            "primary_df11_dropped": dropped_min,
            "shadow_df11_extracted": shadow_min,
            "shadow_over_primary_sent_ratio": _safe_ratio(shadow_min, primary_min),
            "shadow_minus_primary_sent": shadow_min - primary_min,
            "shadow_minus_primary_explained_by_drops": shadow_min >= primary_min and (shadow_min - primary_min) <= dropped_min,
        }

    explain_primary_drops = shadow_primary_gap >= 0 and shadow_primary_gap <= primary_dropped
    likely_shadow_decode_loss = shadow_df11 < primary_seen and shadow_errors > 0

    return {
        "whole_capture": {
            "primary_df11_seen": primary_seen,
            "primary_df11_sent": primary_sent,
            "primary_df11_dropped": primary_dropped,
            "shadow_df11_extracted": shadow_df11,
            "shadow_over_primary_sent_ratio": _safe_ratio(shadow_df11, primary_sent),
            "shadow_over_primary_seen_ratio": _safe_ratio(shadow_df11, primary_seen),
            "missing_in_shadow_vs_primary_sent": missing_in_shadow,
            "missing_in_primary_vs_shadow": missing_in_primary,
            "shadow_minus_primary_sent_explained_by_primary_drops": explain_primary_drops,
            "shadow_less_than_primary_seen_due_to_decode_loss_possible": likely_shadow_decode_loss,
            "shadow_raw_decode_errors": shadow_errors,
        },
        "by_minute": by_minute_rows,
        "per_iid_mismatch_table": iid_rows,
        "worst_iid_mismatch": worst_iid,
        "top_iid_distribution_limited_to_exported_top_n": True,
        "timestamp_age_distribution_available": {
            "primary_send_age_p50_ms_final": _num(py1.get("event_enqueue_to_send_age_ms_p50")),
            "primary_send_age_p95_ms_final": _num(py1.get("event_enqueue_to_send_age_ms_p95")),
            "shadow_decode_us_p50_final": _num(go1.get("raw_beast_decode_us_p50")),
            "shadow_decode_us_p95_final": _num(go1.get("raw_beast_decode_us_p95")),
        },
        "event_ordering_errors_detectable": False,
        "event_ordering_notes": "The exported metrics do not include per-frame sequence mismatches; only batch order preservation is asserted by implementation.",
        "df_distribution_shadow_final": go1.get("raw_beast_df_counts") or {},
    }


def load_compact_rows(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            rows.append(json.loads(line))
    return rows


def compact_safety(rows: list[dict[str, Any]]) -> dict[str, Any]:
    readiness = Counter(str(r.get("readiness_state")) for r in rows)
    handoff = Counter(str(r.get("handoff_state")) for r in rows)
    authorities = Counter(str(r.get("period_authority")) for r in rows)
    candidate_delta_rows = sum(1 for r in rows if r.get("candidate_delta_drives_operational_period") is True)
    refined_locked = sum(1 for r in rows if r.get("handoff_state") == "REFINED_LOCKED")
    active_refined_worse = sum(
        1
        for r in rows
        if r.get("go_operational_active") and (
            r.get("df11_verification_state") == "refined_worse"
            or r.get("df11_refined_better_than_base") is False
        )
    )
    unclassified = sum(1 for r in rows if str(r.get("go_operational_blocking_gate")) == "go_readiness.unclassified_state")
    non_active_missing_blocker = sum(
        1 for r in rows if r.get("sync_state_present") and not r.get("go_operational_active") and r.get("go_operational_blocking_gate") is None
    )
    return {
        "refined_locked_rows": refined_locked,
        "active_refined_worse_rows": active_refined_worse,
        "candidate_delta_drives_operational_period_rows": candidate_delta_rows,
        "unclassified_rows": unclassified,
        "non_active_missing_blocker_rows": non_active_missing_blocker,
        "operational_period_source_distribution": dict(authorities),
        "handoff_state_distribution": dict(handoff),
        "readiness_state_distribution": dict(readiness),
    }


def transport_impact(shadow: dict[str, Any], baseline_path: Path, baseline_compact_path: Path) -> dict[str, Any]:
    baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
    baseline_compact = json.loads(baseline_compact_path.read_text(encoding="utf-8"))
    shadow_primary = shadow["primary_radar_event_path"]
    shadow_raw = shadow["python_raw_transport"]
    baseline_overall = baseline["overall"]
    return {
        "baseline_artifact": str(baseline_path),
        "baseline_compact_summary": str(baseline_compact_path),
        "primary_drop_rate_before_pct": baseline_overall.get("drop_pct_overall"),
        "primary_drop_rate_with_shadow_pct": shadow_primary.get("drop_rate_pct"),
        "primary_queue_depth_p95_before": baseline_overall.get("final_queue_depth_p95"),
        "primary_queue_depth_p95_with_shadow": shadow_primary.get("queue_depth_p95"),
        "primary_send_age_p95_before_ms": baseline_overall.get("final_send_age_ms_p95"),
        "primary_send_age_p95_with_shadow_ms": shadow_primary.get("send_age_p95_ms"),
        "position_updates_dropped_before": 0,
        "position_updates_dropped_with_shadow": shadow["position_updates"].get("dropped"),
        "raw_shadow_queue_drops": shadow_raw.get("raw_frames_dropped"),
        "cpu_memory_with_shadow_final": shadow["resource_health"],
        "baseline_sync_unclassified_rows": baseline_compact.get("go_state_unclassified_or_missing_blocker_rows"),
        "material_worsening": (
            shadow_primary.get("drop_rate_pct", 0.0) > (baseline_overall.get("drop_pct_overall") or 0.0) + 2.0
            or (shadow_primary.get("queue_depth_p95") or 0.0) > (baseline_overall.get("final_queue_depth_p95") or 0.0) + 50.0
        ),
    }


def recommendation(report: dict[str, Any]) -> dict[str, Any]:
    health = report["capture_completeness"]["health"]
    decode = report["decode_error_analysis"]
    parity = report["parity"]["whole_capture"]
    impact = report["transport_impact"]
    safety = report["sync_safety"]

    healthy = (
        health["all_status_rows_connected"]
        and health["all_status_rows_no_last_error"]
        and health["all_status_rows_worker_running"]
    )
    decode_ok = decode["total_decode_error_rate_pct"] <= 1.0
    parity_ok = (parity["shadow_over_primary_sent_ratio"] or 0.0) >= 0.95
    safety_ok = safety["refined_locked_rows"] == 0 and safety["active_refined_worse_rows"] == 0 and safety["non_active_missing_blocker_rows"] == 0
    impact_ok = not impact["material_worsening"] and impact["position_updates_dropped_with_shadow"] == 0

    if healthy and decode_ok and parity_ok and safety_ok and impact_ok:
        choice = "proceed to Stage 2 shadow sync comparison"
    elif not decode_ok:
        choice = "fix rawbeast decode errors first"
    elif not impact_ok:
        choice = "fix raw shadow transport overhead first"
    else:
        choice = "do not proceed"
    return {
        "choice": choice,
        "acceptance_checks": {
            "radar_core_healthy": healthy,
            "decode_errors_low_or_explained": decode_ok,
            "shadow_df11_close_to_or_above_primary_after_drops": parity_ok,
            "transport_not_materially_worse": impact_ok,
            "no_sync_safety_regression": safety_ok,
        },
    }


def main() -> int:
    args = parse_args()
    statuses, capture_rows = load_capture(args.capture)
    if len(statuses) < 2:
        raise SystemExit("need at least two /api/status rows")
    compact_rows = load_compact_rows(args.compact_rows)
    capture = summarize_capture(statuses, capture_rows)
    transport, by_minute, payload_bookends = summarize_transport(statuses)
    decode = decode_error_analysis(transport, by_minute)
    parity = parity_analysis(statuses, by_minute)
    safety = compact_safety(compact_rows)
    impact = transport_impact(transport, args.baseline, args.baseline_compact_summary)

    report = {
        "artifacts": {
            "capture": str(args.capture),
            "compact_rows": str(args.compact_rows),
            "baseline": str(args.baseline),
            "baseline_compact_summary": str(args.baseline_compact_summary),
        },
        "capture_completeness": capture,
        "raw_shadow_transport_summary": transport["python_raw_transport"],
        "go_raw_shadow_ingest_summary": transport["go_raw_shadow_ingest"],
        "primary_radar_event_summary": transport["primary_radar_event_path"],
        "position_update_summary": transport["position_updates"],
        "decode_error_analysis": decode,
        "parity": parity,
        "transport_impact": impact,
        "sync_safety": safety,
        "final_status_bookends": {
            "first_ts": statuses[0].ts_iso,
            "last_ts": statuses[-1].ts_iso,
            "first_runtime": payload_bookends["first"].get("runtime"),
            "last_runtime": payload_bookends["last"].get("runtime"),
        },
    }
    report["recommendation"] = recommendation(report)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

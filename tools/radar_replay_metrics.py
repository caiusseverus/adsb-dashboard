"""Local metrics and comparability for configured radar replay, not a runner."""
from __future__ import annotations

import math
import os
from pathlib import Path
import platform
from statistics import median
from threading import Lock


WIRE_KINDS = ("FRAME_READY", "RADAR_SYNC", "SITE_FIT")


def read_text(path):
    try:
        return path.read_text().strip()
    except (OSError, UnicodeError):
        return None


def process_metrics(pid, proc_root=Path("/proc"), *, clock_ticks=None):
    """Read only this owned process; unauthorised/unavailable is null, not zero."""
    root = proc_root / str(pid)
    result = {"cpu_s": None, "rss_bytes": None, "peak_rss_bytes": None}
    stat = read_text(root / "stat")
    if stat:
        # comm can contain spaces and parentheses; fields after it start at 3.
        try:
            fields = stat.rsplit(")", 1)[1].split()
            hz = os.sysconf("SC_CLK_TCK") if clock_ticks is None else clock_ticks
            result["cpu_s"] = (int(fields[11]) + int(fields[12])) / hz
        except (IndexError, OSError, ValueError, ZeroDivisionError):
            pass
    status = read_text(root / "status")
    if status:
        sizes = {"VmRSS:": "rss_bytes", "VmHWM:": "peak_rss_bytes"}
        for line in status.splitlines():
            args = line.split()
            if len(args) == 3 and args[0] in sizes and args[2] == "kB":
                try:
                    result[sizes[args[0]]] = int(args[1]) * 1024
                except ValueError:
                    pass
    return result


def sysfs_paths(root, pattern):
    try:
        return sorted(root.glob(pattern))
    except OSError:
        return []


def host_conditions(sys_root=Path("/sys")):
    """Coarse comparison context without hostname, serial, or receiver data."""
    try:
        available_cpus = len(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        available_cpus = os.cpu_count()
    governors = set()
    frequencies = []
    for policy in sysfs_paths(sys_root, "devices/system/cpu/cpufreq/policy*"):
        governor = read_text(policy / "scaling_governor")
        if governor:
            governors.add(governor)
        raw = read_text(policy / "scaling_cur_freq")
        if raw and raw.isdigit():
            frequencies.append(int(raw))
    temperature = []
    for zone in sysfs_paths(sys_root, "class/thermal/thermal_zone*/temp"):
        raw = read_text(zone)
        if raw:
            try:
                temperature.append(int(raw) / 1000)
            except ValueError:
                pass
    return {
        "arch": platform.machine(),
        "kernel": platform.release(),
        "python": platform.python_version(),
        "available_cpus": available_cpus,
        "governors": sorted(governors) or None,
        "cpu_frequency_khz_min_max": [min(frequencies), max(frequencies)] if frequencies else None,
        "max_reported_temperature_c": max(temperature) if temperature else None,
    }


def arm_order(repeat):
    return ("before", "after") if repeat % 2 else ("after", "before")


def wire_observation(before, after):
    """Missing support is unknown; supported-but-unseen is numeric zero."""
    results = {}
    for kind in WIRE_KINDS:
        a, b = before.get(kind), after.get(kind)
        if a is None or b is None:
            exercise = "unknown"
        else:
            exercise = ("both" if a and b else "baseline_only" if a
                        else "candidate_only" if b else "not_exercised")
        results[kind] = {"before": a, "after": b, "exercise": exercise}
    return results


WORK_FIELDS = ("ingress", "accepted", "clock_rejected", "bursts", "completed_lane_frames")
PAYLOAD_KINDS = {
    "burst_events": "BURST_FIRED", "burst_replies": "BURST_FIRED",
    "positioned_bursts": "BURST_FIRED", "lane_assignments": "BURST_FIRED",
    "frame_events": "FRAME_READY", "frame_observations": "FRAME_READY",
    "site_fit_events": "SITE_FIT", "site_fit_evidence_bursts": "SITE_FIT",
    "sync_events": "RADAR_SYNC",
}


def count_or_unknown(value):
    return value if type(value) is int and value >= 0 else None


def worker_work(snapshot):
    """Only the explicit worker contract can turn missing work into zero."""
    data = snapshot.get("replay_work")
    if not isinstance(data, dict) or type(data.get("version")) is not int or data["version"] != 1:
        data = {}
    return {"version": data.get("version"), **{k: count_or_unknown(data.get(k)) for k in WORK_FIELDS}}


class ReplayPayloadCounts:
    """Count selected decoded wire payload entries, independent of batching.

    Only aggregates are retained. This private replay observer is not in the
    production receiver or sender hot path.
    """
    def __init__(self, labels):
        self.labels = labels
        self.lock = Lock()
        known = frozenset(labels.values())
        self.counts = {name: 0 if kind in known else None for name, kind in PAYLOAD_KINDS.items()}

    def add(self, message):
        label = self.labels.get(message.get("t"))
        with self.lock:
            def record(name, value):
                current = self.counts[name]
                if current is not None:
                    n = count_or_unknown(value)
                    self.counts[name] = current + n if n is not None else None

            def rows_count(value):
                return len(value) if isinstance(value, list) and all(isinstance(row, dict) for row in value) else None

            if label in ("BURST_FIRED", "BURST_FIRED_BATCH"):
                rows = [message] if label == "BURST_FIRED" else message.get("e")
                n = rows_count(rows)
                if label == "BURST_FIRED_BATCH" and (
                    n is None or (count_or_unknown(message.get("n")) != n)
                ):
                    for name, kind in PAYLOAD_KINDS.items():
                        if kind == "BURST_FIRED":
                            record(name, None)
                else:
                    record("burst_events", n)
                    for row in rows:
                        record("burst_replies", row.get("n"))
                        record("positioned_bursts", int(row.get("la") is not None and row.get("lo") is not None))
                        # Go omits the empty lanes array.
                        record("lane_assignments", rows_count(row.get("ln", [])))
            elif label == "FRAME_READY":
                record("frame_events", 1)
                # Go represents an empty slice as nil.
                obs = message.get("obs")
                record("frame_observations", 0 if "obs" in message and obs is None else rows_count(obs))
            elif label == "SITE_FIT":
                record("site_fit_events", 1)
                record("site_fit_evidence_bursts", message.get("n"))
            elif label == "RADAR_SYNC":
                record("sync_events", 1)

    def snapshot(self):
        with self.lock:
            return dict(self.counts)


def compare_count_fields(before, after, fields):
    rows = {}
    for k in fields:
        a, b = count_or_unknown(before.get(k)), count_or_unknown(after.get(k))
        state = ("unknown" if a is None or b is None else "different" if a != b
                 else "equal" if a else "not_exercised")
        rows[k] = {"before": a, "after": b, "state": state}
    return rows


def compare_settings(before, after):
    matched, unknown, differing = [], [], []
    for key in sorted(before.keys() | after.keys()):
        a, b = before.get(key), after.get(key)
        (unknown if a is None or b is None else matched if a == b else differing).append(key)
    return {"matched": matched, "unknown": unknown, "differing": differing,
            "all_known_and_equal": bool(matched) and not (unknown or differing)}


def compare_host_profiles(*profiles):
    """Compare known host runtime, not temperature or a performance threshold."""
    required = ("arch", "kernel", "python", "available_cpus")
    optional = ("governors",)
    matched, unknown, differing = [], [], []
    for key in (*required, *optional):
        values = [profile.get(key) for profile in profiles]
        known = [v for v in values if v is not None]
        if known and any(v != known[0] for v in known):
            differing.append(key)
        elif len(known) != len(values) or not known:
            unknown.append(key)
        else:
            matched.append(key)
    return {
        "matched": matched, "unknown": unknown, "differing": differing,
        "compatible_known_runtime": not differing and all(key in matched for key in required),
    }


def effective_settings(main, client):
    """Allow-listed operational values; never serialize config wholesale."""
    cfg = getattr(main, "config", None)
    return {
        "receiver_coordinates_present": (
            getattr(cfg, "RECEIVER_LAT", None) is not None and getattr(cfg, "RECEIVER_LON", None) is not None
        ) if cfg is not None else None,
        "ingest_mode": getattr(cfg, "INGEST_MODE", None),
        "radar_diagnostics": getattr(cfg, "RADAR_DIAGNOSTICS", None),
        "max_range_nm": getattr(cfg, "MAX_RANGE_NM", None),
        "position_fresh_s": getattr(cfg, "POS_FRESH_S", None),
        "altitude_fresh_s": getattr(cfg, "ALT_FRESH_S", None),
        "decoder_batch": getattr(cfg, "DECODE_BATCH_SIZE", None),
        "decoder_batch_max": getattr(cfg, "DECODE_BATCH_SIZE_MAX", None),
        "decoder_backlog_threshold": getattr(cfg, "DECODE_BATCH_BACKLOG_THRESHOLD", None),
        "frame_queue_capacity": getattr(getattr(main, "_msg_queue", None), "maxsize", None),
        "radar_stage_queue_capacity": getattr(getattr(main, "_radar_queue", None), "maxsize", None),
        "radar_stage_batch": getattr(main, "_RADAR_BATCH_SIZE", None),
        "radar_stage_batch_max": getattr(main, "_RADAR_BATCH_SIZE_MAX", None),
        "radar_stage_backlog_threshold": getattr(main, "_RADAR_BATCH_BACKLOG_THRESHOLD", None),
        "position_publish_interval_s": getattr(main, "_RADAR_CORE_POSITION_INTERVAL_S", None),
        "position_refresh_s": getattr(main, "_RADAR_CORE_POSITION_REFRESH_S", None),
        "frame_ready_enabled": getattr(client, "_frame_ready_output_enabled", None),
        "sender_queue_capacity": getattr(getattr(client, "_send_queue", None), "maxsize", None),
        "sender_radar_batch_max": getattr(client, "_radar_event_batch_max", None),
        "sender_radar_batch_wait_s": getattr(client, "_radar_event_batch_wait_s", None),
    }


def numeric_summary(values, expected):
    measured = [v for v in values if type(v) in (int, float) and math.isfinite(v)]
    return {
        "observed": len(measured), "expected": expected,
        "median": median(measured) if measured else None,
        "min": min(measured) if measured else None, "max": max(measured) if measured else None,
    }


def perf_summary(runs):
    def value(path, row):
        for key in path.split("."):
            if not isinstance(row, dict):
                return None
            row = row.get(key)
        return row
    metrics = {
        "input_byte_rate": "actual_sender_byte_rate",
        "tcp_to_decoder_drain_cpu_s": "process_cpu_s",
        "python_configured_arm_cpu_s": "solver.resources.python_cpu_s",
        "python_peak_rss_bytes": "solver.resources.python_process.peak_rss_bytes",
        "go_worker_cpu_s": "solver.resources.go_worker.cpu_s",
        "go_worker_peak_rss_bytes": "solver.resources.go_worker.peak_rss_bytes",
        "input_fifo_peak_frames": "frame_fifo.peak_frames",
        "input_fifo_p95_ms": "frame_fifo.age_ms_p95",
        "radar_fifo_peak_events": "radar_stage_fifo.peak_frames",
        "radar_fifo_p95_ms": "radar_stage_fifo.age_ms_p95",
        "sender_radar_queue_p95_events": "solver.sender_latency.event_queue_depth_p95",
        "sender_radar_enqueue_to_send_p95_ms": "solver.sender_latency.event_enqueue_to_send_age_ms_p95",
    }
    for kind in WIRE_KINDS:
        metrics["serialized_" + kind.lower()] = f"solver.wire_observed.{kind}"
    out = {}
    for side in ("before", "after"):
        arms = [r for r in runs if r["side"] == side]
        out[side] = {
            key: numeric_summary((value(path, row) for row in arms), len(arms))
            for key, path in metrics.items()
        }
    return out

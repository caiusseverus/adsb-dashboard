#!/usr/bin/env python3
"""Pair full configured replay arms using the real production Unix worker.

No raw capture, positions, site coordinates or aircraft addresses are written
to the report. Internal arm exchange stays in a private subprocess pipe.
"""
from __future__ import annotations

import argparse
import asyncio
from concurrent.futures import Future
import hashlib
import json
import math
import os
from queue import Empty, Queue
from pathlib import Path
import secrets
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time

import paired_beast_replay as ingestion
from radar_replay_metrics import (
    WIRE_KINDS, arm_order, compare_host_profiles, compare_settings, effective_settings, host_conditions,
    perf_summary, process_metrics, wire_observation, ReplayPayloadCounts, WORK_FIELDS, PAYLOAD_KINDS,
    compare_count_fields, worker_work,
)


class SocketUnavailable(PermissionError):
    """The named production transport cannot be exercised on this host."""


_SNAPSHOT_TIMEOUT_STAGES = {
    "startup", "final_request", "final_response", "final_uncached",
}


class SnapshotTimeout(TimeoutError):
    def __init__(self, stage):
        if stage not in _SNAPSHOT_TIMEOUT_STAGES:
            raise ValueError("invalid snapshot stage")
        self.stage = stage
        super().__init__("snapshot deadline expired at " + stage)


def wait_predicate(fn, seconds, description):
    async def poll():
        deadline = asyncio.get_running_loop().time() + seconds
        while True:
            result = fn()
            if result:
                return result
            if asyncio.get_running_loop().time() >= deadline:
                raise TimeoutError(description)
            await asyncio.sleep(.05)
    return poll()


def digest_file(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def distance_km(a, b):
    p, q = math.radians(a["lat"]), math.radians(b["lat"])
    dl = math.radians(b["lon"] - a["lon"])
    h = math.sin((p - q) / 2) ** 2 + math.cos(p) * math.cos(q) * math.sin(dl / 2) ** 2
    return 2 * 6371.0088 * math.asin(math.sqrt(min(1, max(0, h))))


def track_summary(row):
    sync = row.get("sync")
    return {
        "iid": row["iid"], "number": row["number"], "confirmed": row["confirmed"],
        "period_s": row["period_s"], "fit_count": row["fits"], "fit_spread_km": row["spread_km"],
        "median_loss_s": row.get("median_loss_s"), "retained_fits": row["retained_fits"],
        "sync": {key: sync.get(key) for key in (
            "present", "usable", "holdover", "not_usable", "main", "period_s", "quality",
            "jitter_deg", "residual_deg", "sync_frames", "rejected_frames",
        )} if sync else None,
    }


def measured_number(v):
    return type(v) in (int, float) and math.isfinite(v)


def measured_fit_loss(track):
    return measured_number(track["median_loss_s"]) and any(
        measured_number(fit["loss_s"]) for fit in track["retained_fits"]
    )


def measured_usable_lane(track):
    sync = track["sync"]
    return bool(sync and sync["present"] is True and sync["usable"] is True
                and measured_number(sync["quality"]) and measured_number(sync["period_s"])
                and type(sync["sync_frames"]) is int and sync["sync_frames"] > 0
                and type(sync["rejected_frames"]) is int and sync["rejected_frames"] >= 0)


def track_state_changes(a, b):
    """Ignore allocation number and raw wall timestamps, compare retained output."""
    changed = [key for key in ("confirmed", "fit_count", "fit_spread_km", "median_loss_s", "retained_fits")
               if a[key] != b[key]]
    if a["sync"] is None or b["sync"] is None:
        if a["sync"] != b["sync"]:
            changed.append("sync.presence")
    else:
        changed.extend("sync." + key for key in a["sync"] if a["sync"][key] != b["sync"][key])
    missing = []
    for row in (a, b):
        if type(row["confirmed"]) is not bool or type(row["fit_count"]) is not int:
            missing.append("fit_state")
        if row["sync"] is not None and not all(type(row["sync"][k]) is bool for k in ("present", "usable", "holdover")):
            missing.append("sync_state")
    return changed, sorted(set(missing))


def compare_tracks(before, after, period_limit, site_limit):
    """Symmetric, unique mutual match; never resolve ambiguity by list order."""
    left, right, edges = {}, {}, {}
    def valid(track):
        return (all(measured_number(track.get(k)) for k in ("lat", "lon", "period_s"))
                and abs(track["lat"]) <= 90 and abs(track["lon"]) <= 180 and track["period_s"] > 0)
    valid_before, valid_after = set(i for i, t in enumerate(before) if valid(t)), set(
        j for j, t in enumerate(after) if valid(t))
    for i, a in enumerate(before):
        for j, b in enumerate(after):
            if i not in valid_before or j not in valid_after or a["iid"] != b["iid"]:
                continue
            delta = abs(a["period_s"] - b["period_s"]) / max(a["period_s"], b["period_s"])
            if delta > period_limit:
                continue
            distance = distance_km(a, b)
            if distance <= site_limit:
                left.setdefault(i, []).append(j)
                right.setdefault(j, []).append(i)
                edges[i, j] = distance
    pairs = [(i, js[0]) for i, js in left.items() if len(js) == 1 and right[js[0]] == [i]]
    used_l, used_r = {i for i, _ in pairs}, {j for _, j in pairs}
    matched = []
    for i, j in sorted(pairs):
        a, b = track_summary(before[i]), track_summary(after[j])
        changed, unknown = track_state_changes(a, b)
        matched.append({"before": a, "after": b, "site_separation_km": edges[i, j],
                        "changed_quality_fields": changed, "unknown_quality_fields": unknown})
    return {
        "matched": matched,
        "before_unmatched": [track_summary(r) for i, r in enumerate(before) if i not in used_l],
        "after_unmatched": [track_summary(r) for j, r in enumerate(after) if j not in used_r],
        "before_unresolved_ambiguity": sum(i in left and i not in used_l for i in range(len(before))),
        "after_unresolved_ambiguity": sum(j in right and j not in used_r for j in range(len(after))),
    }


def filter_tracks(rows):
    """Internal, in-memory track facts. Coordinates are used only for matching."""
    output = []
    for row in rows:
        fits = json.loads(row["recent_fits"])
        output.append({
            **{k: row[k] for k in ("iid", "number", "lat", "lon", "period_s", "confirmed", "fits", "spread_km")},
            "median_loss_s": row.get("median_loss_s"),
            "retained_fits": [{key: fit[ix] if len(fit) > ix else None for key, ix in (
                ("period_s", 1), ("bursts", 4), ("loss_s", 5), ("halves_km", 6), ("model", 7))} for fit in fits],
            "sync": row.get("sync"),
        })
    return output


def timestamp_paced_chunks(stream, limit, group_ms):
    """Group whole Beast records; return unchanged wire bytes and deadlines.

    Reserved no-clock/MLAT timestamps do not advance the playback schedule.
    Unwrap about the first real timestamp, and keep the high-water mark for
    slightly reordered input. Expects a complete, single-generation capture
    slice comprising normal escaped Mode A/C and Mode S Beast records.
    """
    size = {0x31: 9, 0x32: 14, 0x33: 21}
    mlat = int.from_bytes(b"\xff\x00MLAT", "big")
    wrap = 1 << 48
    step = group_ms * (ingestion.TICKS_PER_S // 1000)
    first = None
    high = start_tick = 0
    group = bytearray()
    while header := stream.read(2):
        if len(header) != 2 or header[0] != 0x1A or header[1] not in size:
            raise ValueError("receiver-tick pacing requires complete Mode A/C/S Beast records")
        raw, body = bytearray(header), bytearray()
        while len(body) < size[header[1]]:
            value = stream.read(1)
            if not value:
                raise ValueError("truncated Beast body")
            raw.extend(value)
            body.extend(value)
            if value == b"\x1a":
                extra = stream.read(1)
                if extra != value:
                    raise ValueError("invalid Beast escape")
                raw.extend(extra)
        stamp = int.from_bytes(body[:6], "big")
        if stamp not in (0, mlat):
            if first is None:
                first = stamp
            high = max(high, (stamp - first + wrap // 2) % wrap - wrap // 2)
        if group and (high - start_tick >= step or len(group) + len(raw) > limit):
            yield bytes(group), start_tick / ingestion.TICKS_PER_S
            group.clear()
            start_tick = high
        group.extend(raw)
    if group:
        yield bytes(group), start_tick / ingestion.TICKS_PER_S
    if first is None:
        raise ValueError("receiver-tick pacing found no real receiver timestamp")


def fresh_arm_environment(root):
    """Prepare a uniquely owned, one-shot directory on the orchestrator side."""
    guard = secrets.token_hex(32)
    with (root / ".replay-token").open("x", encoding="ascii") as file:
        file.write(guard)
    return {"A01_CONFIGURED_ARM": str(root), "A01_CONFIGURED_TOKEN": guard,
            "RADAR_CORE_SOCKET": str(root / "radar-core.sock"), "DB_PATH": str(root / "scratch.db")}


def claim_arm_environment(env):
    """Fail before importing backend or launching Go against a shared path."""
    root_value = env.get("A01_CONFIGURED_ARM", "")
    if not root_value:
        raise ValueError("configured replay requires a fresh private arm directory")
    root = Path(root_value)
    if not root.is_absolute() or root != root.resolve() or not root.name.startswith("a01-arm-"):
        raise ValueError("invalid configured replay scratch path")
    info = root.stat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("arm directory must be owned and private")
    for key, filename in (("RADAR_CORE_SOCKET", "radar-core.sock"), ("DB_PATH", "scratch.db")):
        requested = root / filename
        if env.get(key) != str(requested) or os.path.lexists(requested):
            raise ValueError("arm socket and database must be fresh paths within the arm directory")
    marker, token = root / ".replay-token", env.get("A01_CONFIGURED_TOKEN", "")
    metadata = marker.lstat()
    if (not stat.S_ISREG(metadata.st_mode) or metadata.st_uid != os.getuid()
            or metadata.st_size != 64 or len(token) != 64 or marker.read_text(encoding="ascii") != token):
        raise ValueError("missing configured replay arm marker")
    # Exclusive creation also closes the gap between concurrently validating
    # two attempts on the same directory, before either one imports main.
    fd = os.open(root / ".replay-claimed", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    os.close(fd)
    return root


def existing_sender_stream(client):
    # Reading the live stream identity does not request a new connection.
    with client._conn_lock:
        if client._conn_generation != 1 or not client._connected.is_set() or client._wfile is None:
            raise RuntimeError("initial connection no longer available")
        return client._conn_generation, client._wfile


def require_running_connection(stats, worker):
    if worker.poll() is not None:
        raise RuntimeError("configured replay worker exited")
    if not stats["connected"] or stats["connection_generation"] != 1:
        raise RuntimeError("configured replay lost or replaced its socket")


class ConfiguredSolver:
    def __init__(self, args):
        self.args = args
        self.tasks = []
        self.client = self.process = None
        self.write_hash = hashlib.sha256()
        self.full_by_request = {}
        self.snapshot_mailbox = Queue(maxsize=1)
        self.next_id = 0
        self.seed_count = 0
        self.payload_counts = ReplayPayloadCounts({})

    def paced_chunks(self, stream):
        if self.args.pacing == "receiver-tick":
            yield from timestamp_paced_chunks(stream, self.args.chunk, self.args.group_ms)
        else:
            for chunk in iter(lambda: stream.read(self.args.chunk), b""):
                yield chunk, None

    async def start(self, main):
        self.main = main
        self.client = main._radar_core_client
        if self.client is None:
            raise RuntimeError("isolated RadarCoreClient was not enabled")
        expected_frames = self.args.diagnostics == "on"
        if self.client._frame_ready_output_enabled is not expected_frames:
            raise RuntimeError("isolated client did not apply requested diagnostic radar frame mode")
        if self.args.seed_tracks is not None:
            rows = json.loads(self.args.seed_tracks.read_text())
            ids = [row["id"] for row in rows]
            if any(type(i) is not int or i <= 0 for i in ids) or len(set(ids)) != len(ids):
                raise ValueError("seeded track IDs must be distinct positive integers")
            self.next_id, self.seed_count = max(ids, default=0), len(ids)
            main.radar_tracks.load(rows)

        base_metrics = self.client._record_send_metrics_locked
        def sent(item):
            base_metrics(item)
            events = item[1] if item[0] == "radar_event_batch" else [item] if item[0] == "radar_event" else []
            for event in events:
                _kind, stamp, iid, icao = event[:4]
                ingestion.update_reply_digest(self.write_hash, stamp, iid, icao)
        self.client._record_send_metrics_locked = sent

        def snapshot(row):
            if row.get("snapshot_scope") == "all":
                # Callback runs synchronously after the production receiver
                # accepts the response and records its protocol request ID.
                with self.client._stats_lock:
                    req_id = self.client._snapshot_last_req_id_received
                self.full_by_request[req_id] = row
        self.client._on_snapshot = snapshot

        client_module = sys.modules.get(type(self.client).__module__)
        self.payload_counts = ReplayPayloadCounts(getattr(client_module, "_OUTBOUND_TYPE_LABELS", {}))
        dispatch = self.client._handle_outbound

        def observe_payload(message):
            dispatch(message)
            self.payload_counts.add(message)

        self.client._handle_outbound = observe_payload

        next_item = self.client._next_send_item
        def next_item_with_snapshot():
            # Always execute in the normal sender. The async observer only
            # asks through its mailbox and never opens/writes any connection.
            try:
                request = self.snapshot_mailbox.get_nowait()
            except Empty:
                return next_item()
            try:
                client = self.client
                generation, writer = existing_sender_stream(client)
                issued_at = time.time()
                if not client._send_snapshot_request(writer, generation, "all"):
                    raise RuntimeError("could not issue full snapshot")
                with client._stats_lock:
                    req_id = client._snapshot_req_id  # allocated in this sender above
                request.set_result((req_id, issued_at))
            except Exception as exc:
                request.set_exception(exc)
            return next_item()
        self.client._next_send_item = next_item_with_snapshot

        endpoint = self.args.arm_root / "radar-core.sock"
        if os.path.lexists(endpoint):
            raise RuntimeError("isolated worker endpoint is no longer fresh")
        self.process = subprocess.Popen([str(self.args.binary), "-socket", str(endpoint)],
                                        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                        stderr=subprocess.DEVNULL)
        self.client.start()
        def ready():
            if self.process.poll() is not None:
                raise RuntimeError("isolated Go worker exited before startup snapshot")
            return bool(self.full_by_request)
        try:
            await wait_predicate(ready, self.args.drain_timeout, "no startup full Go snapshot")
        except TimeoutError as exc:
            raise SnapshotTimeout("startup") from exc
        self.tasks = [asyncio.create_task(main._radar_core_position_loop()),
                      asyncio.create_task(self.publish_radar_lists())]

    def assign_ids(self, rows, _dropped):
        ids = []
        for row in rows:
            if row["id"] is None:
                self.next_id += 1
                ids.append(self.next_id)
            else:
                ids.append(row["id"])
        return ids

    async def publish_radar_lists(self):
        # Keep the production 60-second cadence, RadarTracks.save and
        # RadarListUpdates. Deliberately omit the SQL history and disk writes
        # for private fitted-site coordinates; only track IDs are assigned.
        while True:
            await asyncio.sleep(60)
            self.main.radar_tracks.save(self.assign_ids)
            for key, rows in self.main.radar_lists.changed().items():
                self.client.send_config_update(key, rows)

    async def collect(self, directed):
        c = self.client
        def check_tasks():
            for task in self.tasks:
                if task.done():
                    task.result()
                    raise RuntimeError("configured replay background task stopped")
        def drained():
            check_tasks()
            stats = c.stats()
            require_running_connection(stats, self.process)
            accounted = sum(stats[key] for key in ("radar_events_sent_total",
                                                  "radar_events_dropped_total",
                                                  "radar_events_write_failed_total"))
            return stats if stats["radar_events_seen_total"] == directed and accounted == directed else None
        await wait_predicate(drained, self.args.drain_timeout, "sender did not account for the injected events")
        # Real wall time, e.g. to close outstanding bursts and finish one
        # analysis tick. Pending discovery work may still outlast this delay.
        await asyncio.sleep(self.args.settle)
        check_tasks()
        full, req_id = await self.fresh_full_snapshot()
        stats = await wait_predicate(drained, self.args.drain_timeout, "socket changed after final snapshot")
        observed_ingress = full.get("events_in")
        observed_sent = stats.get("radar_events_sent_total")
        if (type(observed_ingress) is not int or type(observed_sent) is not int
                or observed_ingress < 0 or observed_ingress != observed_sent):
            raise RuntimeError("final Go ingress count disagrees with Python sender writes")
        outbound = {name: row["frames_total"] for name, row in stats["outbound_receive"].items()}
        # A missing counter means zero only on versions whose production
        # decoder registers this label. Legacy accounting can be unknown.
        client_module = sys.modules.get(type(c).__module__)
        known = getattr(client_module, "_OUTBOUND_TYPE_LABELS", {}).values()
        settings = effective_settings(self.main, c)
        settings["position_pending_capacity"] = getattr(client_module, "_PENDING_POSITIONS_MAX", None)
        settings["family_search_requested"] = os.getenv("RADAR_CORE_SITE_FIT_FAMILIES") == "1"
        tracks = filter_tracks(self.main.radar_tracks.snapshot())
        return {
            "tracks": tracks, "sender_digest": self.write_hash.hexdigest(),
            "seed_count": self.seed_count,
            "go_outbound_message_counts": outbound,
            "wire_payload_counts": self.payload_counts.snapshot(),
            "worker_work": worker_work(full),
            "wire_observed": {name: outbound.get(name, 0 if name in known else None) for name in WIRE_KINDS},
            "effective_settings": settings,
            "sender_latency": {
                "event_queue_depth_p95": stats.get("event_queue_depth_p95"),
                "event_queue_depth_max": stats.get("event_queue_depth_max"),
                **{key: stats.get(key) if stats["radar_events_sent_total"] else None for key in (
                    "event_enqueue_to_send_age_ms_p50", "event_enqueue_to_send_age_ms_p95",
                    "event_enqueue_to_send_age_ms_max",
                )},
            },
            "client_stats": {k: stats[k] for k in (
                "radar_events_seen_total", "radar_events_sent_total", "radar_events_dropped_total",
                "radar_events_write_failed_total", "position_updates_seen", "position_updates_sent",
                "position_updates_dropped", "position_updates_pending_max", "callback_errors",
                "bursts_received", "radar_frames_received", "connection_generation",
            )},
            "worker_full_snapshot": {
                **{k: full.get(k) for k in ("snapshot_scope", "snapshot_mode", "events_in", "active_iids",
                                           "bursts_fired", "snapshot_cache_hit", "snapshot_stale")},
                "frames_emitted": worker_work(full)["completed_lane_frames"],
                "request_id": req_id,
            },
        }

    async def fresh_full_snapshot(self):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.args.final_snapshot_timeout
        stage = "final_request"
        saw_unfresh = False
        try:
            while loop.time() < deadline:
                issued = Future()
                self.snapshot_mailbox.put_nowait(issued)
                stage = "final_uncached" if saw_unfresh else "final_request"
                req_id, requested_at = await asyncio.wait_for(asyncio.shield(asyncio.wrap_future(issued)),
                                                               max(0, deadline - loop.time()))
                stage = "final_uncached" if saw_unfresh else "final_response"
                row = await wait_predicate(lambda: self.full_by_request.get(req_id),
                                           max(0, deadline - loop.time()), "no exact full snapshot response")
                if snapshot_is_fresh(row, requested_at):
                    return row, req_id
                saw_unfresh = True
                stage = "final_uncached"
                await asyncio.sleep(min(.3, max(0, deadline - loop.time())))
        except TimeoutError as exc:
            raise SnapshotTimeout(stage) from exc
        raise SnapshotTimeout(stage)

    async def close(self):
        for t in self.tasks:
            t.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        try:
            if self.client is not None:
                await asyncio.to_thread(self.client.stop)
        finally:
            if self.process is not None and self.process.poll() is None:
                self.process.terminate()
                try:
                    await asyncio.to_thread(self.process.wait, timeout=5)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    await asyncio.to_thread(self.process.wait)


async def arm(args):
    solver = ConfiguredSolver(args)
    stage = "start_or_ingestion"
    start, cpu_start = time.monotonic(), time.process_time()
    try:
        result = await ingestion.replay(args, solver)
        stage = "sender_drain_or_final_full_snapshot"
        result["solver"] = await solver.collect(sum(result["directed_by_iid"].values()))
        result["solver"]["resources"] = {
            "configured_arm_elapsed_s": time.monotonic() - start,
            "python_cpu_s": time.process_time() - cpu_start,
            "python_process": process_metrics(os.getpid()),
            "go_worker": process_metrics(solver.process.pid),
        }
        return result
    except Exception as exc:
        return {"arm_failure": {"stage": stage, "type": type(exc).__name__}}
    finally:
        await solver.close()


def snapshot_is_fresh(row, requested_at):
    generated = row.get("snapshot_generated_at")
    return (row.get("snapshot_scope") == "all" and row.get("snapshot_cache_hit") is False
            and row.get("snapshot_stale") is False and type(generated) in (int, float)
            and math.isfinite(generated) and generated >= requested_at)


def run_arm_subprocess(command, *, cwd, env, timeout):
    # On timeout terminate the entire isolated arm, including its Go worker.
    # The process group is created solely for this arm.
    with subprocess.Popen(command, cwd=cwd, env=env, text=True, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, start_new_session=True) as child:
        try:
            stdout, _ = child.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            for sig, grace in ((signal.SIGTERM, 5), (signal.SIGKILL, None)):
                try:
                    os.killpg(child.pid, sig)
                except ProcessLookupError:
                    pass
                try:
                    child.communicate(timeout=grace)
                    break
                except subprocess.TimeoutExpired:
                    continue
            raise
        if child.returncode:
            raise subprocess.CalledProcessError(child.returncode, command)
        return json.loads(stdout)


def semantic_comparability(a, b, report, diagnostics):
    work = compare_count_fields(a.get("worker_work", {}), b.get("worker_work", {}), WORK_FIELDS)
    payloads = compare_count_fields(a.get("wire_payload_counts", {}), b.get("wire_payload_counts", {}), PAYLOAD_KINDS)
    versions = [r.get("worker_work", {}).get("version") for r in (a, b)]
    findings = []
    def require(condition, name):
        if not condition:
            findings.append(name)
    require(report["selected_ingestion_parity"] and report["directed_transport_equal"]
            and not report["loss_or_callback_error"], "selected_input_or_transport")
    require(report["effective_settings_comparison"]["all_known_and_equal"], "effective_settings")
    require(report["host_comparison"]["compatible_known_runtime"], "host_runtime")
    require(all(r["effective_settings"].get("frame_ready_enabled") is (diagnostics == "on")
                and r["effective_settings"].get("radar_diagnostics") is (diagnostics == "on")
                for r in (a, b)), "diagnostics_profile")
    require(all(type(v) is int and v == 1 for v in versions), "unsupported_worker_work_schema")
    require(all(row["state"] in ("equal", "not_exercised") for row in work.values()), "worker_work")
    # RADAR_SYNC is periodic; compare its terminal track state, not exact
    # heartbeat scheduling. Same applies to transport batch boundaries.
    required_payloads = set(PAYLOAD_KINDS) - {"sync_events"}
    if diagnostics == "off":
        required_payloads -= {"frame_events", "frame_observations"}
        require(all(payloads[k][side] in (None, 0) for k in ("frame_events", "frame_observations")
                    for side in ("before", "after")), "unexpected_diagnostic_frames")
    require(all(payloads[k]["state"] in ("equal", "not_exercised") for k in required_payloads),
            "wire_payload_cardinality")
    for own, arm_data in (("before", a), ("after", b)):
        values = {k: row[own] for k, row in work.items()}
        actual = arm_data.get("worker_full_snapshot", {}).get("events_in")
        sent = arm_data.get("client_stats", {}).get("radar_events_sent_total")
        require(type(actual) is int and type(sent) is int and actual >= 0
                and values["ingress"] is not None and values["ingress"] == actual == sent,
                own + "_worker_ingress_mismatch")
        require(values["ingress"] is not None and values["accepted"] is not None
                and values["clock_rejected"] is not None
                and values["ingress"] == values["accepted"] + values["clock_rejected"]
                and values["clock_rejected"] == 0
                and values["bursts"] is not None and values["bursts"] == payloads["burst_events"][own]
                and (diagnostics == "off" or values["completed_lane_frames"] == payloads["frame_events"][own]),
                own + "_worker_accounting")
    t = report["track_comparison"]
    require(bool(t["matched"]) and not (t["before_unmatched"] or t["after_unmatched"]
            or t["before_unresolved_ambiguity"] or t["after_unresolved_ambiguity"]), "unmatched_or_unexercised_tracks")
    require(all(not (p["changed_quality_fields"] or p["unknown_quality_fields"]) for p in t["matched"]), "track_quality_state")
    paired_quality = {}
    checks = {
        "completed_lane": (work["completed_lane_frames"], measured_usable_lane),
        "site_fit": (payloads["site_fit_events"], measured_fit_loss),
    }
    for name, (row, measured) in checks.items():
        n = sum(measured(p["before"]) and measured(p["after"]) for p in t["matched"])
        exercised = any(row[k] for k in ("before", "after") if row[k] is not None)
        paired_quality[name] = {"matched_with_evidence": n,
                                "state": "observed" if exercised and n else "unknown" if exercised
                                else "unknown" if None in (row["before"], row["after"]) else "not_exercised"}
        require(not exercised or n > 0, name + "_quality_unobserved")
    require(work["accepted"]["state"] == "equal" and work["bursts"]["state"] == "equal"
            and (work["completed_lane_frames"]["state"] == "equal" or payloads["site_fit_events"]["state"] == "equal"),
            "unexercised_solver_work")
    return {"comparable": not findings, "reasons": findings,
            "worker_schema_versions": versions, "worker_work": work, "payload_events": payloads,
            "diagnostics_profile": diagnostics, "selected_track_quality_evidence": paired_quality,
            "descriptive_payload_fields": ["sync_events"],
            "not_applicable_payload_fields": ["frame_events", "frame_observations"] if diagnostics == "off" else []}


def compare_pair(runs, args):
    a, b = runs
    report = {}
    if (a["capture_sha256"], a["capture_bytes"]) != (b["capture_sha256"], b["capture_bytes"]):
        raise RuntimeError("paired input bytes differ")
    report["selected_ingestion_parity"] = ingestion.semantic(a) == ingestion.semantic(b)
    report["directed_transport_equal"] = all(r["directed_order_sha256"] == r["solver"]["sender_digest"]
                                            for r in (a, b))
    report["loss_or_callback_error"] = any(r["frame_queue_drops"] or r["radar_queue_drops"]
        or any(r["solver"]["client_stats"][key] for key in ("radar_events_dropped_total",
             "radar_events_write_failed_total", "position_updates_dropped", "callback_errors"))
        for r in (a, b))
    tracks = [r["solver"].pop("tracks") for r in (a, b)]
    report["track_comparison"] = compare_tracks(*tracks, args.pair_period_fraction, args.pair_site_km)
    wire = wire_observation(a["solver"]["wire_observed"], b["solver"]["wire_observed"])
    report["wire_exercise"] = wire
    report["effective_settings_comparison"] = compare_settings(
        a["solver"]["effective_settings"], b["solver"]["effective_settings"],
    )
    report["host_comparison"] = compare_host_profiles(*(
        arm.get(point, {}) for arm in (a, b) for point in ("host_before", "host_after")
    ))
    report["same_observed_wire_counts"] = all(
        row["exercise"] != "unknown" and row["before"] == row["after"] for row in wire.values()
    )
    report["missing_required_wire_outputs"] = [
        kind for kind in args.require_wire_output if wire[kind]["exercise"] != "both"
    ]
    report["semantic_comparability"] = semantic_comparability(
        a["solver"], b["solver"], report, getattr(args, "diagnostics", "on"),
    )
    report["same_selected_solver_output_work"] = report["semantic_comparability"]["comparable"]
    report["solver_exercise"] = {
        "both_received_serialized_frame_ready": wire["FRAME_READY"]["exercise"] == "both",
        "both_dispatched_radar_frames": all(r["solver"]["client_stats"]["radar_frames_received"] > 0 for r in (a, b)),
        "both_received_serialized_radar_sync": wire["RADAR_SYNC"]["exercise"] == "both",
        "both_have_sync_snapshots": all(any(t.get("sync") for t in rows) for rows in tracks),
        "both_received_site_fit_messages": wire["SITE_FIT"]["exercise"] == "both",
        "matched_tracks": len(report["track_comparison"]["matched"]),
        "ingress_is_before_clock_consistency_checks": True,
        "position_updates_sent_are_not_acknowledgements": True,
        "independent_accuracy_established": False,
    }
    return report



def suite(args):
    # Fail closed when sandbox/platform cannot create Unix sockets. No protocol
    # or listener fallback silently stands in for this entry point.
    if os.name != "posix" or not hasattr(socket, "AF_UNIX"):
        raise SocketUnavailable("Unix sockets are not supported on this platform")
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM):
            pass
    except OSError as exc:
        raise SocketUnavailable("Unix-socket preflight failed") from exc
    path = Path(__file__).resolve()
    coords = json.loads(args.receiver_file.read_text())
    lat, lon = float(coords["lat"]), float(coords["lon"])
    if not (math.isfinite(lat) and math.isfinite(lon) and abs(lat) <= 90 and abs(lon) <= 180):
        raise ValueError("invalid receiver file")
    before, after = ingestion.identify(args.before), ingestion.identify(args.after)
    if args.mode == "native" and before["native_source_tree"] != after["native_source_tree"]:
        raise ValueError("this paired run requires identical native source trees")
    # Validation never fetches a compiler or modules. Provision the exact
    # local toolchain/cache separately before running either offline arm.
    build_env = {**os.environ, "GOTOOLCHAIN": "local", "GOPROXY": "off", "GOSUMDB": "off"}
    report = {
        "before": before, "after": after, "harness_commit": ingestion.git(path.parent, "rev-parse", "HEAD"),
        "harness_sha256": digest_file(path),
        "ingestion_harness_sha256": digest_file(path.with_name("paired_beast_replay.py")),
        "metrics_harness_sha256": digest_file(path.with_name("radar_replay_metrics.py")),
        "settings": {key: getattr(args, key) for key in ("mode", "rate", "chunk", "batch", "settle",
                                                        "pair_period_fraction", "pair_site_km", "capacity", "radar_capacity", "timeout", "drain_timeout", "final_snapshot_timeout",
                                                        "pacing", "group_ms", "runs", "diagnostics", "require_wire_output")},
        "seeded": args.seed_tracks is not None,
        "max_range_nm": 300, "diagnostic_radar_frames_enabled": args.diagnostics == "on",
        "control_same_tree": before["tree"] == after["tree"],
        "shared_native_binary_sha256": digest_file(args.native_library) if args.native_library else None,
        "go": subprocess.check_output(["go", "version"], text=True, stderr=subprocess.DEVNULL,
                                      env=build_env).strip(),
        "runs": [], "pairs": [], "transport": "production Unix socket",
    }
    with tempfile.TemporaryDirectory(prefix="a01-configured-") as temp:
        temp = Path(temp)
        checkouts = {"before": args.before, "after": args.after}
        binaries = {}
        for name, checkout in checkouts.items():
            binary = temp / name
            subprocess.run(["go", "build", "-mod=readonly", "-buildvcs=false", "-o", str(binary), "./cmd/radar-core"],
                           cwd=checkout / "radar-core", check=True, env=build_env,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            binaries[name] = (binary, digest_file(binary))
        # Freeze the same private seed bytes for both arms without putting
        # their contents or a receiver-evidence hash in the report.
        seed = None
        if args.seed_tracks:
            seed = temp / "seed.json"
            seed.write_bytes(args.seed_tracks.read_bytes())
        for repeat in range(1, args.runs + 1):
            by_side = {}
            for name in arm_order(repeat):
                result = configured_arm_process(args, path, temp, checkouts[name], binaries[name], lat, lon, seed)
                if failure := result.get("arm_failure"):
                    raise RuntimeError(f"repeat {repeat} {name} arm failed ({failure['stage']}: {failure['type']}); no pair certified")
                result.update(side=name, repeat=repeat)
                by_side[name] = result
                report["runs"].append(result)
            pair = compare_pair((by_side["before"], by_side["after"]), args)
            report["pairs"].append({"repeat": repeat, **pair})
    if len({(r["capture_sha256"], r["capture_bytes"]) for r in report["runs"]}) != 1:
        raise RuntimeError("input bytes differed across repeats")
    if args.runs == 1:
        # Retain the original single-pair finding fields for existing readers.
        report.update({k: v for k, v in report["pairs"][0].items() if k != "repeat"})
    report["selected_ingestion_parity"] = all(pair["selected_ingestion_parity"] for pair in report["pairs"])
    report["directed_transport_equal"] = all(pair["directed_transport_equal"] for pair in report["pairs"])
    report["loss_or_callback_error"] = any(pair["loss_or_callback_error"] for pair in report["pairs"])
    report["missing_required_wire_outputs"] = sorted({
        kind for pair in report["pairs"] for kind in pair["missing_required_wire_outputs"]
    })
    report["strict_semantic_parity_requested"] = getattr(args, "require_semantic_parity", False)
    report["semantic_comparability_all_pairs"] = all(pair["semantic_comparability"]["comparable"] for pair in report["pairs"])
    report["performance"] = {
        "summary": perf_summary(report["runs"]),
        "repeat_count": args.runs,
        "same_selected_solver_output_work_all_pairs": all(
            pair["same_selected_solver_output_work"] for pair in report["pairs"]
        ),
        "effective_settings_comparable_all_pairs": all(
            pair["effective_settings_comparison"]["all_known_and_equal"] for pair in report["pairs"]
        ),
        "host_runtime_compatible_all_pairs": all(
            pair["host_comparison"]["compatible_known_runtime"] for pair in report["pairs"]
        ),
        "descriptive_only": True,
    }
    report["unmeasured"] = ["per-fix Go acknowledgement", "independent site truth", "receiver accuracy",
                            "paired sync accuracy", "reconnect", "live deployment"]
    return report


def configured_arm_process(args, path, temp, checkout, worker, lat, lon, seed):
    binary, worker_sha256 = worker
    arm_root = Path(tempfile.mkdtemp(prefix="a01-arm-", dir=temp))
    env = {"PATH": os.environ["PATH"], "HOME": str(arm_root), "PYTHONHASHSEED": "0",
           "PYTHONDONTWRITEBYTECODE": "1", "PYTHON_DOTENV_DISABLED": "true",
           "RADAR_CORE_ENABLED": "1", "RADAR_CORE_MANAGED": "0",
           "RADAR_DIAGNOSTICS": "1" if args.diagnostics == "on" else "0",
           "RADAR_CORE_SITE_FIT_FAMILIES": "1",
           "RECEIVER_LAT": str(lat), "RECEIVER_LON": str(lon),
           **fresh_arm_environment(arm_root)}
    if args.native_library:
        env["LIBDECODE_PATH"] = str(args.native_library)
    command = [sys.executable, str(path), "--arm", "--checkout", str(checkout), "--binary", str(binary),
               "--capture", str(args.capture)]
    for key in ("mode", "rate", "batch", "chunk", "timeout", "settle", "drain_timeout", "final_snapshot_timeout",
                "capacity", "radar_capacity", "pacing", "group_ms", "diagnostics"):
        command += ["--" + key.replace("_", "-"), str(getattr(args, key))]
    if seed:
        command += ["--seed-tracks", str(seed)]
    host_before = host_conditions()
    result = run_arm_subprocess(command, cwd=checkout / "backend", env=env,
                                timeout=args.timeout + args.settle + 3 * args.drain_timeout + args.final_snapshot_timeout + 30)
    stage = result.get("_snapshot_timeout_stage")
    if stage in _SNAPSHOT_TIMEOUT_STAGES:
        raise SnapshotTimeout(stage)
    result.update(worker_sha256=worker_sha256, host_before=host_before, host_after=host_conditions())
    return result


def cli():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("before", "after", "capture", "native-library", "receiver-file", "seed-tracks", "checkout", "binary"):
        p.add_argument("--" + name, type=lambda val: Path(val).resolve())
    p.add_argument("--arm", action="store_true", help=argparse.SUPPRESS)
    p.add_argument("--mode", choices=("native", "python"), default="native")
    p.add_argument("--pacing", choices=("receiver-tick", "bytes"), default="receiver-tick")
    p.add_argument("--group-ms", type=int, default=10)
    p.add_argument("--rate", type=int, default=32000, help="bytes/second for --pacing bytes")
    p.add_argument("--chunk", type=int, default=4096)
    p.add_argument("--batch", type=int, default=128)
    p.add_argument("--capacity", type=int, default=20000)
    p.add_argument("--radar-capacity", type=int, default=5000)
    p.add_argument("--timeout", type=float, default=1200)
    p.add_argument("--drain-timeout", type=float, default=15)
    p.add_argument("--final-snapshot-timeout", type=float, default=45,
                   help="uncached correlated full snapshot deadline, independent of sender drain (default: 45 s)")
    p.add_argument("--settle", type=float, default=12)
    p.add_argument("--runs", type=int, default=1, help="repeat pairs in fresh processes, alternating order")
    p.add_argument("--diagnostics", choices=("on", "off"), default="on",
                   help="production diagnostic radar frame switch, matched in both arms")
    p.add_argument("--require-wire-output", action="append", choices=WIRE_KINDS, default=[],
                   help="require this actual Go wire message in both arms of every pair; repeatable")
    p.add_argument("--require-semantic-parity", action="store_true",
                   help="print the report, then exit 2 unless every pair exercised comparable selected work")
    p.add_argument("--pair-period-fraction", type=float)
    p.add_argument("--pair-site-km", type=float)
    args = p.parse_args()
    if args.arm and args.require_semantic_parity:
        p.error("strict validation applies only to the paired report")
    if args.diagnostics == "off" and "FRAME_READY" in args.require_wire_output:
        p.error("FRAME_READY requires --diagnostics on")
    if not args.capture or min(args.rate, args.batch, args.chunk, args.group_ms, args.capacity, args.radar_capacity, args.runs) <= 0:
        p.error("capture and positive pacing/batch/queue settings required")
    if not all(math.isfinite(i) and i > 0 for i in (args.timeout, args.drain_timeout, args.final_snapshot_timeout)) or not math.isfinite(args.settle) or args.settle < 0:
        p.error("finite timeouts and nonnegative settling delay required")
    if args.arm:
        if not (args.checkout and args.binary):
            p.error("arm is an internal subprocess entry")
        try:
            args.arm_root = claim_arm_environment(os.environ)
        except (OSError, ValueError, UnicodeError):
            p.exit(2, "Refusing a configured replay subprocess without a fresh private arm.\n")
        # Eliminate any ignored dotenv or externally configured replay writer
        # when a caller tries the internal entry manually.
        os.environ["PYTHON_DOTENV_DISABLED"] = "true"
        os.environ.pop("RADAR_CORE_REPLAY_CAPTURE_PATH", None)
        try:
            result = asyncio.run(arm(args))
        except SnapshotTimeout as exc:
            # Only a fixed stage token can cross the private subprocess pipe.
            result = {"_snapshot_timeout_stage": exc.stage}
    else:
        if not (args.before and args.after and args.receiver_file and
                all(v is not None and math.isfinite(v) and v > 0 for v in (args.pair_site_km, args.pair_period_fraction))):
            p.error("both worktrees, receiver file and explicit matching tolerances required")
        if args.mode == "native" and not args.native_library:
            p.error("explicit native library required")
        try:
            result = suite(args)
        except SnapshotTimeout as exc:
            p.exit(2, f"Configured solver {exc}; no pair certified.\n")
        except SocketUnavailable:
            p.exit(2, "Configured solver replay requires Unix-socket permission; no run was certified.\n")
        except subprocess.CalledProcessError as exc:
            p.exit(2, f"Configured solver arm or worker build failed (exit {exc.returncode}); no pair certified.\n")
        except subprocess.TimeoutExpired:
            p.exit(2, "Configured solver arm timed out; its isolated process group was stopped. No pair certified.\n")
        except RuntimeError as exc:
            p.exit(2, f"Configured solver replay: {exc}.\n")
        except (OSError, ValueError, TypeError, KeyError):
            p.exit(2, "Configured solver inputs or local setup were invalid; no pair certified.\n")
    print(json.dumps(result, sort_keys=True, indent=2))
    if (result.get("loss_or_callback_error") or result.get("missing_required_wire_outputs")
            or result.get("directed_transport_equal") is False
            or result.get("selected_ingestion_parity") is False
            or (args.require_semantic_parity and result.get("semantic_comparability_all_pairs") is not True)):
        sys.exit(2)


if __name__ == "__main__":
    cli()

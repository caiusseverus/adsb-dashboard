"""
Status API — whether the dashboard works, its database and its settings.

Endpoints:
  GET /api/status          — fast: settings the pages need; internals with DEBUG_TOOLS
  GET /api/status/health   — receiver, recording, radar and host. Reads no database
  GET /api/status/database — fast: size, growth and number of aircraft
  GET /api/status/storage  — size of each kind of data; reads the whole database file
  GET /api/status/backup   — backup configuration and files
"""

import asyncio
import pathlib
import shutil
import subprocess
import time
from collections.abc import Callable
from fastapi import APIRouter

import aircraft_state
import config as _config
import health
import hires_buffer
import memory_policy
import terrain
from db import COVERAGE_RETENTION_DAYS, RECEIVER_MINUTES_RETENTION_DAYS, stats_db
from radar.fit_comparison import WHOLE_DAYS as RADAR_FIT_DAYS

# Callable registered by main.py at startup to avoid a circular import.
_runtime_stats_fn: Callable[[], dict] | None = None
_health_fn: Callable[[], dict] | None = None


def _runtime_git_sha() -> str | None:
    try:
        return (
            subprocess.check_output(
                ["git", "rev-parse", "--short=8", "HEAD"],
                cwd=pathlib.Path(__file__).resolve().parent.parent,
                text=True,
                stderr=subprocess.DEVNULL,
            )
            .strip()
            or None
        )
    except Exception:
        return None


RUNTIME_GIT_SHA = _runtime_git_sha()


def register_runtime_stats(fn: Callable[[], dict]) -> None:
    """Called once from main.py lifespan to wire in live queue/client metrics."""
    global _runtime_stats_fn
    _runtime_stats_fn = fn


def register_health(fn: Callable[[], dict]) -> None:
    """Called once from main.py lifespan with what /health reports on."""
    global _health_fn
    _health_fn = fn


router = APIRouter(prefix="/api/status")


def _host() -> dict:
    """The machine: disk, memory, and on a Raspberry Pi heat and power. None where not known."""
    memory = memory_policy.get_status()
    try:
        disk = shutil.disk_usage(_config.DB_PATH.parent)
    except OSError:
        disk = None
    return {
        "disk_free_bytes":  disk.free if disk else None,
        "disk_total_bytes": disk.total if disk else None,
        "mem_available_mb": memory["mem_available_mb"],
        "mem_total_mb":     memory["mem_total_mb"],
        "memory_level":     memory["memory_level"],
        "cpu_temp_c":       health.read_pi_temp(),
        "throttle":         health.read_throttle_flags(),
    }


_DB_FAULTS = (
    ("full", "the disk is full"),
    ("locked", "the database is busy"),
    ("readonly", "the database cannot be written to"),
    ("read-only", "the database cannot be written to"),
    ("malformed", "the database is damaged"),
    ("i/o", "the disk gave an error"),
)
_WRITER_LATE_S = 180  # it works every 60 s


def _recording(writer: dict, now: float) -> dict:
    """Whether the minute writer is saving, in the terms of the Status page.

    state: ok, starting, failing (minutes are not saved), partial (minutes are saved, other
    data is not), late (no cycle has ended for some time) or stopped.
    """
    failing = writer.get("failing_steps") or []
    saved = writer.get("last_minute_write_ts")
    active = writer.get("last_cycle_ts") or writer.get("started_ts")
    if not writer.get("running"):
        state = "stopped"
    elif "minute" in failing or "cycle" in failing:
        state = "failing"
    elif active is None or now - active > _WRITER_LATE_S:
        state = "late"
    elif failing:
        state = "partial"
    else:
        state = "ok" if writer.get("last_cycle_ts") else "starting"
    reason = None
    if state in ("failing", "partial") and writer.get("last_error_step") in failing:
        error = (writer.get("last_error") or "").lower()
        reason = next((text for sign, text in _DB_FAULTS if sign in error), "the database gave an error")
    return {"state": state, "reason": reason,
            "saved_s_ago": None if saved is None else round(max(0, now - saved), 1)}


# What the Radar page reads: whether radar is on, and lost events.
_RADAR_CORE_PUBLIC = ("available", "unavailable_reason", "event_losses")


async def _internals(runtime: dict) -> dict:
    """Paths, process details and queue figures, for developers only."""
    host, mem_status, hires_stats = await asyncio.gather(
        asyncio.to_thread(_host),
        asyncio.to_thread(memory_policy.get_status),
        asyncio.to_thread(hires_buffer.stats),
    )
    return {
        "config": {
            "RADAR_SYNC_DEEP_DIAGNOSTICS_ENABLED": _config.RADAR_SYNC_DEEP_DIAGNOSTICS_ENABLED,
            "RADAR_SYNC_RESIDUAL_REPLAY_ENABLED": _config.RADAR_SYNC_RESIDUAL_REPLAY_ENABLED,
            "RADAR_SYNC_EVENT_HISTORY_ENABLED": _config.RADAR_SYNC_EVENT_HISTORY_ENABLED,
            "RADAR_CORE_ENABLED": _config.RADAR_CORE_ENABLED,
            "RADAR_CORE_MANAGED": _config.RADAR_CORE_MANAGED,
            "RADAR_CORE_TRANSPORT_DEEP_METRICS_ENABLED": _config.RADAR_CORE_TRANSPORT_DEEP_METRICS_ENABLED,
            "RADAR_CORE_PROFILE_METRICS_ENABLED": _config.RADAR_CORE_PROFILE_METRICS_ENABLED,
            "native_decoder_error":        aircraft_state._NATIVE_DECODE_ERROR,
            "radar_core_enabled":          _config.RADAR_CORE_ENABLED,
            "radar_core_frame_owner":      "go",
            "radar_core_managed":          _config.RADAR_CORE_MANAGED,
            "radar_core_socket":           _config.RADAR_CORE_SOCKET,
            "radar_core_binary":           _config.RADAR_CORE_BINARY,
        },
        "host":            host,
        "memory_pressure": mem_status,
        "hires_buffer":    hires_stats,
        "ws_clients":      runtime.get("ws_clients", 0),
        # Route enrichment queue: async HTTP lookups for origin/dest airports.
        # Not the live radar delivery path — drops here only affect visit route data.
        "route_enrichment_queue": {
            "size":  runtime.get("route_enrichment_queue_size",  0),
            "drops": runtime.get("route_enrichment_queue_drops", 0),
        },
        # Live WebSocket delivery — use these to judge coalescing/push health.
        "ws_live_delivery": {
            "main_frame_drops":    runtime.get("ws_main_frame_drops",    0),
            "sync_rebuilds":       runtime.get("ws_sync_rebuilds",       0),
            "sync_emissions":      runtime.get("ws_sync_emissions",       0),
            "live_emissions":      runtime.get("ws_live_emissions",       0),
            "client_queue_depths": runtime.get("ws_client_queue_depths", []),
        },
        # Minute writer: failing steps are retried every 60 s; see main._DbWriterHealth.
        "db_writer": runtime.get("db_writer", {}),
        "runtime": {
            "radar_core_pid": runtime.get("radar_core", {}).get("radar_core_pid"),
            "radar_core_running": runtime.get("radar_core", {}).get("radar_core_running"),
            "radar_core_defunct": runtime.get("radar_core", {}).get("radar_core_defunct"),
            "radar_core_exit_code": runtime.get("radar_core", {}).get("radar_core_exit_code"),
            "radar_core_socket_path": runtime.get("radar_core", {}).get("socket_path") or _config.RADAR_CORE_SOCKET,
            "radar_core_connected": runtime.get("radar_core", {}).get("radar_core_connected"),
            "radar_core_last_error": runtime.get("radar_core", {}).get("radar_core_last_error"),
        },
        "radar_core": runtime.get("radar_core", {}),
        "in_memory_state": {
            "aircraft_state": runtime.get("aircraft_state", {}),
            "cast":           runtime.get("cast", {}),
            "track_store":    runtime.get("track_store", {}),
            "radar_state":    runtime.get("radar_state", {}),
        },
    }


@router.get("")
async def get_status() -> dict:
    """Fast — what the pages need. No table scans. The internals are added with DEBUG_TOOLS."""
    notifications = await asyncio.to_thread(stats_db.query_status_notifications)
    localise = await asyncio.to_thread(stats_db.get_localise_enabled)
    runtime = await asyncio.to_thread(_runtime_stats_fn) if _runtime_stats_fn else {}
    radar_core = runtime.get("radar_core", {})
    payload = {
        "config": {
            "runtime_git_sha":            RUNTIME_GIT_SHA,
            "minute_stats_retention_days": _config.MINUTE_STATS_RETENTION_DAYS,
            "daily_aircraft_seen_retention_days": _config.DAILY_AIRCRAFT_SEEN_RETENTION_DAYS,
            "receiver_minutes_retention_days": RECEIVER_MINUTES_RETENTION_DAYS,
            "coverage_retention_days":     COVERAGE_RETENTION_DAYS,
            "event_retention_days":        _config.EVENT_RETENTION_DAYS,
            "radar_fit_retention_days":    RADAR_FIT_DAYS,
            "ghost_filter_msgs":           _config.GHOST_FILTER_MSGS,
            "rare_threshold":              _config.RARE_THRESHOLD,
            "receiver_lat":                _config.RECEIVER_LAT,
            "receiver_lon":                _config.RECEIVER_LON,
            "home_country":                _config.HOME_COUNTRY.strip() or None,
            "debug":                       _config.DEBUG_TOOLS,
            # Where messages come from. None when readsb does the decoding.
            "receiver_source":             None if _config.INGEST_MODE == "readsb" else f"{_config.BEAST_HOST}:{_config.BEAST_PORT}",
            # None when readsb does the decoding.
            "native_decoder":              None if _config.INGEST_MODE == "readsb" else aircraft_state._NATIVE_DECODE,
            "terrain_enabled":             _config.TERRAIN_ENABLED,
            "localise":                    localise,
        },
        "notifications": notifications,
        # Set only while the terrain grid is built, which first downloads its tiles.
        "terrain_progress": terrain.progress,
        "radar_core": {key: radar_core[key] for key in _RADAR_CORE_PUBLIC if key in radar_core},
    }
    if _config.DEBUG_TOOLS:
        internals = await _internals(runtime)
        payload["config"].update(internals.pop("config"))
        payload.update(internals)
    return payload


@router.get("/health")
async def get_status_health() -> dict:
    """Whether each part works. Reads no database, so it answers when the disk is full."""
    live, host = await asyncio.gather(
        asyncio.to_thread(_health_fn) if _health_fn else asyncio.sleep(0, {}),
        asyncio.to_thread(_host),
    )
    now = time.time()
    return {
        "time": now,
        "receiver": live.get("receiver"),
        "recording": _recording(live.get("db_writer", {}), now),
        "radar": live.get("radar"),
        "host": host,
    }


@router.get("/database")
async def get_status_database() -> dict:
    """Fast: size, growth and number of aircraft."""
    return await asyncio.to_thread(stats_db.query_status_database)


@router.get("/storage")
async def get_status_storage() -> dict:
    """Slow: the size of each kind of data."""
    return await asyncio.to_thread(stats_db.query_status_storage)


@router.get("/backup")
async def get_backup_status() -> dict:
    """Return backup info independently of the storage figures."""
    return await asyncio.to_thread(stats_db.query_backup_status)

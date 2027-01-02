import os

# numpy's linear algebra on one thread: its matrices are small here, and spread over all cores each would take many
# times the processor time, away from the decoder. It is read when numpy is first imported.
os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")

import asyncio
import json
import time
import warnings
import math
import traceback
import sys
from collections import Counter, deque
try:
    import orjson as _orjson
    def _json_dumps(obj: dict) -> str:
        return _orjson.dumps(obj).decode("utf-8")
except ImportError:
    _orjson = None  # type: ignore[assignment]
    def _json_dumps(obj: dict) -> str:  # type: ignore[misc]
        return json.dumps(obj)
import logging
import queue
import threading
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

import config
import commb_api
import enrichment
from beast_client import BeastClient
from beast_control import BeastControl
from frame_queue import FrameQueue
from radar_queue import put_events
from receiver_metrics import percentile
from aircraft_state import (
    AircraftState, mlat_delays, msg_timings,
    get_latency_waveforms as _get_latency_waveforms,
    push_timings as _push_timings_store,
    record_push_perf_sample as _record_push_perf_sample,
)
import readsb_ingest
import background_logging
import receiver_location
import settings_api
import settings_store
from mode_ac import api as mode_ac_api
import startup_phase
import updates
import readsb_stats
from collections import deque as _deque
from db import stats_db
from track_store import TrackStore
from utils import country_from_registration, utc_today
from event_recorder import EventRecorder
from foreign_writes import RefuseForeignWrites
from history import router as history_router
from aircraft import router as aircraft_router
from fleet import router as fleet_router
from coverage import router as coverage_router
from wind_api import router as wind_router
from gps_api import router as gps_router
from terrain import router as terrain_router, prewarm_cache as terrain_prewarm
from acas import router as acas_router
from squawks import router as squawks_router
import notifications
import hires_buffer
import memory_cleanup
import wind
import gps_record
import freshness
import gps_watch
import memory_policy
from status import router as status_router, register_health, register_runtime_stats
from debug import router as debug_router
from notify_settings import router as notify_settings_router
import cast
from cast_api import router as cast_router
import health as health_module
from health import router as health_router
import tracks as tracks_module
from tracks import router as tracks_router
import mlat as mlat_module
from mlat import router as mlat_router
import position_quality as position_quality_module
from static_files import PageFiles
from position_quality import router as position_quality_router, PositionQualityChecker, run_position_quality_checker

from benchmark import make_pause_aware_decoder, resume_decoder_for_shutdown
from timing import build_interrogator_lanes, build_timing_page_events, message_field_batch, router as timing_router
from radar.code_models import CodeModels
from radar.activity import CodeActivity
from radar.history import RadarHistory
from radar.search_status import SearchStatus
from radar.tracks import RADARS_KEY, Pin, RadarListUpdates, RadarTracks, code_pin_changes
from radar.tracks import _radar_sync as radar_sync_record  # a RADAR_SYNC as a radar keeps it
from radar.radar_timing import RadarTiming
from radar import api as radar_api
from radar.locate_api import router as locate_router
from radar_core.build import rebuild_if_old
from radar_core.client import RadarCoreClient
from radar_core.losses import event_losses, worker_load
from radar_core.writer_metrics import project_writer_profile
from radar_core.worker import RadarCoreWorker



logging.basicConfig(
    level=logging.DEBUG if config.DEBUG_LOG else logging.WARNING,
    format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
)
log = logging.getLogger(__name__)
log.setLevel(logging.DEBUG if config.DEBUG_LOG else logging.INFO)
logging.getLogger("radar_core.build").setLevel(logging.INFO)  # why a start takes a minute
logging.getLogger("memory_cleanup").setLevel(logging.INFO)    # once a night, everything waits
if not config.DEBUG_LOG:
    logging.getLogger("beast_client").setLevel(logging.INFO)  # a stream that was gone is back
    # The web server's own lines for each request and each page that connects.
    for _name in ("uvicorn.access", "uvicorn.error"):
        logging.getLogger(_name).setLevel(logging.WARNING)
    # Uvicorn's own use of websockets, which nothing here can change: two lines for each page that connects.
    warnings.filterwarnings("ignore", "remove second argument of ws_handler", DeprecationWarning)
if config.RADAR_CORE_DEBUG_LOG:
    logging.getLogger("radar_core").setLevel(logging.DEBUG)

# ---------------------------------------------------------------------------
# Shared state
# ---------------------------------------------------------------------------
state = AircraftState(aircraft_timeout=config.AIRCRAFT_TIMEOUT)  # the saved time follows at the start
track_store = TrackStore()
event_recorder = EventRecorder(state, stats_db)
radar_tracks = RadarTracks()
radar_timing = RadarTiming()  # each radar's own sync history, burst misses and frames, for the radar page
radar_history = RadarHistory()  # the radar change history, from the radar list once a minute
code_activity = CodeActivity()  # replies and aircraft per code, for the codes table
search_status = SearchStatus()  # where the worker's radar search stands on each code
# Until 15 Dec 2026 (stage 4b-4d) OriginUpdates sent each code's beam origin (IID_FIT_ORIGIN) from
# the radar its timing followed, for the code-level refined beam model; each radar now has its own.
radar_lists = RadarListUpdates(radar_tracks)
# Pins belong to radars. Each code keeps a copy of its best pinned radar's pin (confirmed, then most
# fitted), refreshed from the list once the old code pins have been given to their radars (see
# _adopt_code_pins, which reads the copies at every start: they must follow the radars' pins).
_code_pins_ready = False
_code_pins_kept: set[int] = set()  # codes whose old pin no radar could take; left as they were
_code_pins_lock = threading.Lock()  # the page's edits and the radar loop both refresh them


def _refresh_code_pins(edited: int | None = None) -> int:
    """Bring each code's pin into line with the radar list. Returns how many changed.

    ``edited`` is a code one of whose radars was just pinned or unpinned: what the operator says
    now replaces an old pin that no radar could take.
    """
    if not _code_pins_ready:
        return 0
    with _code_pins_lock:
        _code_pins_kept.discard(edited)
        changes = code_pin_changes(code_models.all(), radar_tracks.code_pins({}), _code_pins_kept)
        for iid, pin in changes.items():
            values = pin if pin is not None else (None, None, None)
            # Rare (only when a pin changes), so written here rather than queued. Written first: if
            # that fails, the change is still seen, and made, the next time.
            stats_db.set_radar_iid_pin(iid, *values, None if pin is None else time.time())
            code_models.set_pin(iid, *values)
            log.info("Radar: code %d pin -> %s", iid, "none" if pin is None else f"{pin.note or ''} {pin.lat:.4f},{pin.lon:.4f}")
    return len(changes)


async def _adopt_code_pins() -> None:
    """Once, at start: give each code's old pin to the radar it marks, then derive code pins from radars."""
    global _code_pins_ready, _code_pins_kept
    old = {
        iid: Pin(model.manual_lat, model.manual_lon, model.manual_note)
        for iid, model in code_models.all().items()
        if model.manual_lat is not None and model.manual_lon is not None
    }
    placed, refused = radar_tracks.adopt_code_pins(old)
    for iid, reason in refused.items():
        log.warning("Radar: code %d keeps its own pin (%s)", iid, reason)
    if placed:
        log.info("Radar: %d code pins are now their radars' pins", len(placed))
    await asyncio.to_thread(radar_tracks.save, stats_db.save_radar_tracks)
    _code_pins_kept = set(refused)
    _code_pins_ready = True
    await asyncio.to_thread(_refresh_code_pins)
# Each code's stored row: a copy of its radar's pin. Until
# 15 Dec 2026 (stage 4b-4d) this was radar/sweep.py's RadarState, the code-level sync and model.
code_models = CodeModels()

# radar-core IPC client. Go is the sole production frame/FM owner. External
# FRAME_READY is retained only for diagnostic sweep-frame projections.
_radar_core_client: RadarCoreClient | None = None
_radar_core_worker: RadarCoreWorker | None = None
if config.RADAR_CORE_ENABLED:
    _radar_core_worker = RadarCoreWorker(
        binary_path=config.RADAR_CORE_BINARY,
        socket_path=config.RADAR_CORE_SOCKET,
        managed=config.RADAR_CORE_MANAGED,
        startup_timeout_s=config.RADAR_CORE_STARTUP_TIMEOUT_S,
        debug_logging=(config.DEBUG_LOG or config.RADAR_CORE_DEBUG_LOG),
        env_debug_flag=(config.DEBUG_LOG or config.RADAR_CORE_DEBUG_LOG),
        observation_socket=config.localise_socket(),
        debug_tools=config.DEBUG_TOOLS,
        client_connected=lambda: _radar_core_client is not None and _radar_core_client.is_connected(),
    )
    def _on_burst_fired(event: dict) -> None:
        # Each radar's misses. Until 15 Dec 2026 the burst also went to the code-level sync.
        try:
            radar_timing.on_burst(event)
        except Exception:
            log.debug("Radar timing: burst not kept", exc_info=True)

    def _on_radar_sync(message: dict) -> bool:
        accepted = radar_tracks.on_radar_sync(message)
        if accepted:
            radar_timing.on_radar_sync(int(message["ri"]), radar_sync_record(message))
        return accepted

    def _on_clock_reset() -> None:
        _radar_core_client.reset_timing()
        radar_tracks.reset_timing()
        radar_timing.reset_timing()
        search_status.reset_timing()

    _radar_core_client = RadarCoreClient(
        config.RADAR_CORE_SOCKET,
        clock_generation=state.radar_clock_generation,
        publication_lock=state.radar_publication_lock,
        on_burst_fired=_on_burst_fired,
        # A code's own frames (FRAME_READY without a radar) and its IID_STATE and SNAPSHOT_RESP
        # went to the code-level sync until 15 Dec 2026; they are no longer taken.
        on_radar_frame=(
            radar_timing.on_radar_frame
            if config.RADAR_CORE_FRAME_READY_OUTPUT_ENABLED
            else None
        ),
        on_site_fit=radar_tracks.on_site_fit,
        on_radar_fingerprint=radar_tracks.on_fingerprint,
        on_radar_sync=_on_radar_sync,
        on_search_status=search_status.on_search_status,
        connect_timeout_s=config.RADAR_CORE_CONNECT_TIMEOUT_S,
        reconnect_delay_s=config.RADAR_CORE_RECONNECT_DELAY_S,
        frame_ready_output_enabled=config.RADAR_CORE_FRAME_READY_OUTPUT_ENABLED,
    )
    state.on_radar_clock_reset = _on_clock_reset

    def _go_startup_configs() -> dict:
        receiver = {
            key: value
            for key, value in (("RECEIVER_LAT", config.RECEIVER_LAT), ("RECEIVER_LON", config.RECEIVER_LON))
            if value is not None
        }
        # Until 15 Dec 2026 each code's verified period (IID_VERIFIED_MODEL, IID_BASE_PERIOD_S) and
        # beam origin (IID_FIT_ORIGIN) were sent too, to seed the worker's code-level sync.
        lists = radar_lists.all()
        return receiver | lists | {
            # A worker that kept running may still have others' lists: these are all there are.
            "RADAR_CODES": [int(key.removeprefix(RADARS_KEY)) for key in lists],
            "FIT_AS_SOON_AS_ELIGIBLE": "true" if stats_db.get_radar_fit_as_soon_as_eligible() else "false",
        }

    _radar_core_client.verified_model_configs = _go_startup_configs
    code_models.radar_core_batch_sink = _radar_core_client.send_radar_events

# Each connected WebSocket gets its own bounded send queue.
# _push_updates enqueues the serialised payload and returns immediately;
# a per-client sender coroutine drains the queue asynchronously.
# maxsize=2: one frame in-flight + one queued.  If the client falls behind
# a second full cycle, the new frame is dropped (QueueFull) — the client
# will receive the next cycle's snapshot instead.
_clients: dict[WebSocket, asyncio.Queue] = {}

# Watchlist cache — refreshed from DB every 30s to avoid per-aircraft DB reads
_watchlist_cache: dict[str, float | None] = {}   # icao → max_range_nm

# Route lookup queue: (visit_id, callsign) pairs awaiting adsbdb.com resolution
_route_queue: deque[tuple[int, str]] = deque(maxlen=2000)
_route_queue_drops: int = 0   # count of visits evicted before enrichment
_ROUTE_CATCH_UP_S = 86400     # at start, look up visits this recent that have no route
# Finished visits, as rows for write_visits, that are not in the database yet
_unsaved_visits: list[tuple] = []
_watchlist_cache_ts: float = 0.0
_cast_enabled_cache: bool = False
_cast_enabled_cache_ts: float = 0.0

# Message decode queue — Beast/MLAT runners push raw messages here; a single
# background thread drains the queue calling state.process_message().  This
# keeps all pyModeS decode work off the asyncio event loop so TCP reads and
# WebSocket broadcasts are never starved.
# A feed can pause for a few seconds and then deliver its backlog at once: up to
# 15,000 messages in about a second in recorded traffic.  The queue must hold that.
# It stays bounded (about 7 s of busy traffic): if the decoder falls behind for
# good, drop new arrivals rather than decode stale messages ever later.
_MSG_QUEUE_MAX = 20_000
_msg_queue = FrameQueue(maxsize=_MSG_QUEUE_MAX)
_DECODE_SENTINEL = object()   # placed on queue to signal the decoder thread to exit
_decoder_thread: threading.Thread | None = None
# Cumulative count of Beast/MLAT messages dropped due to full queue
_msg_drops: int = 0
_decoder_shutdown_drops: int = 0
_QUEUE_SHUTDOWN_TIMEOUT_S = 2.0
_receiver_client: BeastClient | None = None
_receiver_connections = 0   # of clients before this one, when the receiver was changed in Settings


def _receiver_runtime() -> dict:
    beast = config.INGEST_MODE != "readsb"
    client = _receiver_client
    timings = list(msg_timings) if beast else []
    stats = readsb_stats.get_latest() if config.READSB_STATS_ENABLED else {}
    # This integer-keyed table is consumed internally by readsb_ingest.
    # The WebSocket already carries DF counts under receiver.df_counts.
    stats.pop("airspy_df_counts", None)
    return {
        "queue_depth": _msg_queue.qsize() if beast else None,
        "queue_capacity": _MSG_QUEUE_MAX if beast else None,
        "drops_total": _msg_drops + _decoder_shutdown_drops if beast else None,
        "shutdown_drops_total": _decoder_shutdown_drops if beast else None,
        "reconnects_total": max(0, client.connections - 1) if client else None,
        # Amortised processing time per frame across the most recent decoder batches.
        "decode_p95_ms": percentile([t * 1000 for t in timings], 95),
        "stats_enabled": config.READSB_STATS_ENABLED,
        "stats": stats,
    }


state.receiver_runtime = _receiver_runtime

# Queue depth sampled once per push cycle (maxlen matches push_timings window)
_queue_depth_samples: _deque[int] = _deque(maxlen=120)
_RADAR_QUEUE_MAX = 5000
_radar_queue: queue.Queue = queue.Queue(maxsize=_RADAR_QUEUE_MAX)
_RADAR_SENTINEL = object()
_radar_thread: threading.Thread | None = None
_radar_drops: int = 0
_radar_offered_by_iid: Counter[int] = Counter()
_radar_losses_by_reason: dict[str, Counter[int]] = {
    reason: Counter() for reason in ("queue_full", "input_closed", "shutdown_discard")
}
_radar_input_lock = threading.Lock()
_radar_input_closed = False
_radar_queue_depth_samples: _deque[int] = _deque(maxlen=120)
# Live delivery observability — counts since process start.
_ws_main_frame_drops: int = 0   # per-client send-queue full (main aircraft WS)
_ws_sync_rebuilds: int = 0      # sync snapshot rebuilds across all /sync sessions
_ws_sync_emissions: int = 0     # sync snapshots actually sent (sequence changed)
_ws_live_emissions: int = 0     # radar-live state payloads sent (change-driven)
_radar_worker_timings: _deque[dict] = _deque(maxlen=400)
_TIMING_WS_BATCH_LIMIT = 5_000
_TIMING_WS_MAX_SENT_EVENTS = int(getattr(config, "TIMING_WS_MAX_SENT_EVENTS", 1000) or 1000)
_AGGREGATE_REBUILD_INTERVAL_S = 0.25
_RADAR_IID_REBUILD_INTERVAL_S = max(1.0, config.RADAR_IID_WS_REBUILD_INTERVAL_S)
_radar_loop_timings: _deque[dict] = _deque(maxlen=240)
_radar_ws_timings: _deque[dict] = _deque(maxlen=400)
_RADAR_CORE_POSITION_INTERVAL_S = 2.0
_RADAR_CORE_POSITION_REFRESH_S = 5.0  # must be < Go's 8s reacquire freshness threshold
_RADAR_CORE_POSITION_MIN_MOVE_DEG = 0.00005  # ~5 m latitude; cheap flood guard.
_RADAR_CORE_POSITION_ALT_DELTA_FT = 100
# lat, lon, altitude, last successful admission (monotonic), source basis, wall revision
_radar_core_position_last_sent: dict[str, tuple] = {}
_radar_core_position_seed_generation = 0
_radar_core_position_sent: int = 0
_radar_core_position_skipped: int = 0
_radar_core_ineligible_origins: dict[str, int] = {}
_radar_core_position_forced_refresh: int = 0
_timing_ws_timings: _deque[dict] = _deque(maxlen=400)
_http_request_timings: _deque[dict] = _deque(maxlen=800)
_http_inflight_requests: int = 0
_stall_watchdog_thread: threading.Thread | None = None
_stall_watchdog_stop = threading.Event()
_BACKGROUND_QUEUE_BACKLOG_SKIP = 100
_RADAR_BATCH_SIZE = 16
_RADAR_BATCH_SIZE_MAX = 128
_RADAR_BATCH_BACKLOG_THRESHOLD = 32

# Shared snapshot cache — _notify_cast_loop and _broadcast_loop run on the same
# asyncio thread, so there is no race.  Both loops reuse a snapshot built within
# the same cycle, avoiding a second get_snapshot() call per second.
_snapshot_cache: dict | None = None
_snapshot_cache_ts: float = 0.0
_snapshot_cache_mode: str = ""
_SNAPSHOT_CACHE_TTL_S: float = 0.5   # half a cycle — enough to cover both loops

# Unattended trail accumulation — housekeeping records track points at this
# interval so connecting clients see recent trails even after a no-client period.
# 10 s = 2× TrackStore.SAMPLE_INTERVAL_S; when clients ARE connected the
# TrackStore rate limiter makes these calls no-ops, so there is no double work.
_TRAIL_HOUSEKEEPING_INTERVAL_S: float = 10.0
_trail_housekeeping_last_ts: float = 0.0
_VISIT_MERGE_INTERVAL_S: float = 86400.0  # once per day
_visit_merge_last_ts: float = 0.0


def _start_stall_watchdog() -> None:
    """Background watchdog: dump Python stacks when loop heartbeat stalls."""
    global _stall_watchdog_thread
    if _stall_watchdog_thread is not None and _stall_watchdog_thread.is_alive():
        return
    _stall_watchdog_stop.clear()

    def _run() -> None:
        last_dump_ts = 0.0
        while not _stall_watchdog_stop.wait(2.0):
            hb = health_module.get_loop_heartbeat_ts()
            now = time.time()
            hb_age_s = (now - hb) if hb > 0 else None
            if hb_age_s is not None and hb_age_s < 6.0:
                continue
            if now - last_dump_ts < 15.0:
                continue
            last_dump_ts = now
            try:
                frames = sys._current_frames()
                hb_label = f"{hb_age_s:.3f}" if hb_age_s is not None else "none"
                lines = [f"\n=== stall_watchdog ts={now:.3f} hb_age_s={hb_label} threads={len(frames)} ===\n"]
                for th in threading.enumerate():
                    frame = frames.get(th.ident) if th.ident is not None else None
                    lines.append(f"\n--- thread name={th.name} ident={th.ident} alive={th.is_alive()} daemon={th.daemon} ---\n")
                    if frame is not None:
                        lines.extend(traceback.format_stack(frame))
                with open("/tmp/backend_stall_stacks.log", "a", encoding="utf-8") as fh:
                    fh.writelines(lines)
            except Exception:
                log.exception("stall_watchdog: failed to dump stacks")

    _stall_watchdog_thread = threading.Thread(target=_run, daemon=True, name="stall-watchdog")
    _stall_watchdog_thread.start()


def _radar_core_runtime_stats(radar_state_stats: dict | None = None) -> dict:
    enabled = bool(config.RADAR_CORE_ENABLED)
    managed_mode = bool(enabled and config.RADAR_CORE_MANAGED)
    deep_transport_metrics = config.DEBUG_TOOLS
    deep_profile_metrics = config.DEBUG_TOOLS

    client_stats = _radar_core_client.stats() if _radar_core_client is not None else {}
    worker_stats = _radar_core_worker.stats() if _radar_core_worker is not None else {}
    worker_pid = worker_stats.get("pid")
    worker_running = bool(worker_stats.get("running", False))
    worker_defunct = bool(worker_stats.get("defunct", False))
    worker_exit_code = worker_stats.get("exit_code")
    latest_health = client_stats.get("latest_health") or {}
    latest_snapshot = client_stats.get("latest_snapshot") or {}
    latest_ingest = latest_snapshot.get("ingest") or {}
    latest_handler_profile = latest_snapshot.get("handler_profile") or {}
    latest_writer_profile = latest_snapshot.get("writer_profile") or {}
    go_frames_emitted = latest_snapshot.get("frames_emitted", latest_health.get("fe"))

    handler_profile = {
        "uptime_s": latest_handler_profile.get("uptime_s", 0.0),
        "timings": dict(latest_handler_profile.get("timings") or {}),
        "counters": dict(latest_handler_profile.get("counters") or {}),
        "rates_per_s": dict(latest_handler_profile.get("rates_per_s") or {}),
    }
    if deep_profile_metrics:
        handler_profile["handler_iids_top"] = list(latest_handler_profile.get("handler_iids_top") or [])
        handler_profile["burst_iids_top"] = list(latest_handler_profile.get("burst_iids_top") or [])

    writer_profile = project_writer_profile(
        latest_writer_profile,
        include_deep_messages=deep_profile_metrics,
    )

    transport_python_event_queue = {
        "radar_events_seen_total": int(client_stats.get("radar_events_seen_total", 0)),
        "radar_events_queued_total": int(client_stats.get("radar_events_queued_total", 0)),
        "radar_events_sent_total": int(client_stats.get("radar_events_sent_total", 0)),
        "radar_events_dropped_total": int(client_stats.get("radar_events_dropped_total", 0)),
        "radar_events_write_failed_total": int(client_stats.get("radar_events_write_failed_total", 0)),
        "radar_event_batches_sent": int(client_stats.get("radar_event_batches_sent", 0)),
        "config_updates_seen_total": int(client_stats.get("config_updates_seen_total", 0)),
        "config_updates_queued_total": int(client_stats.get("config_updates_queued_total", 0)),
        "config_updates_sent_total": int(client_stats.get("config_updates_sent_total", 0)),
        "config_updates_dropped_total": int(client_stats.get("config_updates_dropped_total", 0)),
        "config_updates_write_failed_total": int(client_stats.get("config_updates_write_failed_total", 0)),
        "event_queue_depth_current": int(client_stats.get("event_queue_depth_current", 0)),
        "event_queue_depth_p95": int(client_stats.get("event_queue_depth_p95", 0)),
        "event_queue_depth_max": int(client_stats.get("event_queue_depth_max", 0)),
        "event_enqueue_to_send_age_ms_p95": float(client_stats.get("event_enqueue_to_send_age_ms_p95", 0.0)),
        "event_enqueue_to_send_age_ms_max": float(client_stats.get("event_enqueue_to_send_age_ms_max", 0.0)),
        "event_drop_policy": client_stats.get("event_drop_policy", "drop_newest_on_full"),
        "dropped_sample_count": int(client_stats.get("dropped_sample_count", 0)),
        "dropped_unknown_iid_count": int(client_stats.get("dropped_unknown_iid_count", 0)),
    }
    if deep_transport_metrics:
        transport_python_event_queue.update({
            "event_queue_depth_p50": int(client_stats.get("event_queue_depth_p50", 0)),
            "event_enqueue_to_send_age_ms_p50": float(client_stats.get("event_enqueue_to_send_age_ms_p50", 0.0)),
            "radar_event_batch_size_p50": float(client_stats.get("radar_event_batch_size_p50", 0.0)),
            "radar_event_batch_size_p95": float(client_stats.get("radar_event_batch_size_p95", 0.0)),
            "radar_event_batch_size_max": float(client_stats.get("radar_event_batch_size_max", 0.0)),
            "radar_event_batch_wait_ms_p50": float(client_stats.get("radar_event_batch_wait_ms_p50", 0.0)),
            "radar_event_batch_wait_ms_p95": float(client_stats.get("radar_event_batch_wait_ms_p95", 0.0)),
            "sender_loop_encode_time_us_p50": float(client_stats.get("sender_loop_encode_time_us_p50", 0.0)),
            "sender_loop_encode_time_us_p95": float(client_stats.get("sender_loop_encode_time_us_p95", 0.0)),
            "sender_loop_write_time_us_p50": float(client_stats.get("sender_loop_write_time_us_p50", 0.0)),
            "sender_loop_write_time_us_p95": float(client_stats.get("sender_loop_write_time_us_p95", 0.0)),
            "radar_event_batch_write_time_us_p50": float(client_stats.get("radar_event_batch_write_time_us_p50", 0.0)),
            "radar_event_batch_write_time_us_p95": float(client_stats.get("radar_event_batch_write_time_us_p95", 0.0)),
            "radar_event_batch_write_time_us_max": float(client_stats.get("radar_event_batch_write_time_us_max", 0.0)),
            "sender_loop_write_time_per_event_us_p50": float(client_stats.get("sender_loop_write_time_per_event_us_p50", 0.0)),
            "sender_loop_write_time_per_event_us_p95": float(client_stats.get("sender_loop_write_time_per_event_us_p95", 0.0)),
            "dropped_by_iid": client_stats.get("dropped_by_iid", {}),
            "dropped_by_df_type": client_stats.get("dropped_by_df_type", {}),
            "dropped_recent_iids_top_n": client_stats.get("dropped_recent_iids_top_n", []),
        })

    return {
        "enabled": enabled,
        "frames_enabled": enabled,
        "frame_owner": "go",
        "frame_pipeline_status": (
            "disabled"
            if not enabled else
            "active"
            if bool(client_stats.get("connected", False)) else
            "degraded_disconnected"
        ),
        "backend_managed_autostart": managed_mode,
        "mode": (
            "disabled"
            if not enabled else
            "backend_managed" if managed_mode else
            "external"
        ),
        "socket_path": config.RADAR_CORE_SOCKET,
        "binary_path": config.RADAR_CORE_BINARY,
        "radar_core_pid": worker_pid,
        "radar_core_running": worker_running,
        "radar_core_defunct": worker_defunct,
        "radar_core_exit_code": worker_exit_code,
        "radar_core_connected": bool(client_stats.get("connected", False)),
        "radar_core_last_error": worker_stats.get("last_error"),
        "client_connected": bool(client_stats.get("connected", False)),
        "events_sent_to_worker": int(client_stats.get("events_sent", 0)),
        "position_updates_seen": int(client_stats.get("position_updates_seen", 0)),
        "position_updates_coalesced": int(client_stats.get("position_updates_coalesced", 0)),
        "position_updates_sent_to_worker": int(client_stats.get("position_updates_sent", 0)),
        "position_updates_dropped": int(client_stats.get("position_updates_dropped", 0)),
        "position_updates_pending": int(client_stats.get("position_updates_pending", 0)),
        "position_updates_pending_max": int(client_stats.get("position_updates_pending_max", 0)),
        "position_updates_pending_limit": int(client_stats.get("position_updates_pending_limit", 0)),
        "position_upserts_refused_capacity": int(client_stats.get("position_upserts_refused_capacity", 0)),
        "events_dropped_before_send": int(client_stats.get("events_dropped", 0)),
        "event_losses": _radar_event_loss_snapshot(client_stats),
        "worker_load": worker_load(client_stats),
        "sender_loop_errors": int(client_stats.get("sender_loop_errors", 0)),
        "go_frames_emitted": go_frames_emitted,
        "go_frames_received_by_python": int(client_stats.get("frames_received", 0)),
        "go_radar_frames_received_by_python": int(client_stats.get("radar_frames_received", 0)),
        "radar_timing": radar_timing.stats(),
        "position_updates_queued": _radar_core_position_sent,
        "position_updates_skipped": _radar_core_position_skipped,
        "position_skips_by_origin": dict(_radar_core_ineligible_origins),
        "position_updates_forced_refresh": _radar_core_position_forced_refresh,
        "position_cache_entries": len(_radar_core_position_last_sent),
        "position_interval_s": _RADAR_CORE_POSITION_INTERVAL_S,
        "position_refresh_s": _RADAR_CORE_POSITION_REFRESH_S,
        "handler_profile": handler_profile,
        "writer_profile": writer_profile,
        "snapshot": {
            "requests_total": int(client_stats.get("snapshots_requested", 0)),
            "requests_by_scope": dict(client_stats.get("snapshots_requested_by_scope") or {}),
            "responses_total": int(client_stats.get("snapshots_received", 0)),
            "responses_by_scope": dict(client_stats.get("snapshots_received_by_scope") or {}),
            "pending_count": int(client_stats.get("snapshot_pending_count", 0)),
            "responses_matched": int(client_stats.get("snapshot_responses_matched", 0)),
            "responses_unmatched": int(client_stats.get("snapshot_responses_unmatched", 0)),
            "last_req_id_received": int(client_stats.get("snapshot_last_req_id_received", 0)),
            "rtt_ms": dict(client_stats.get("snapshot_rtt_ms") or {}),
            "latest_scope": client_stats.get("latest_snapshot_scope"),
            "latest_mode": client_stats.get("latest_snapshot_mode"),
            "latest_age_s": client_stats.get("latest_snapshot_age_s"),
            "latest_full_age_s": client_stats.get("latest_full_snapshot_age_s"),
            "lifecycle": {
                "go_status_requests_received": int(latest_health.get("ssrr", 0)),
                "go_status_requests_coalesced": int(latest_health.get("ssrc", 0)),
                "go_status_worker_starts": int(latest_health.get("ssws", 0)),
                "go_status_responses_built": int(latest_health.get("ssrb", 0)),
                "go_status_last_req_received": int(latest_health.get("sslr", 0)),
                "go_status_last_req_built": int(latest_health.get("sslb", 0)),
                "writer_status_enqueued": int(latest_health.get("sswe", 0)),
                "writer_status_started": int(latest_health.get("sswt", 0)),
                "writer_status_written": int(latest_health.get("ssww", 0)),
                "writer_status_skipped": int(latest_health.get("sswk", 0)),
                "writer_status_dropped": int(latest_health.get("sswd", 0)),
                "writer_status_coalesced": int(latest_health.get("sswc", 0)),
                "writer_status_pending": int(latest_health.get("sswp", 0)),
                "writer_status_last_req_enqueued": int(latest_health.get("ssle", 0)),
                "writer_status_last_req_started": int(latest_health.get("ssls", 0)),
                "writer_status_last_req_written": int(latest_health.get("sslw", 0)),
                "writer_normal_depth": int(latest_health.get("wnd", 0)),
                "writer_low_depth": int(latest_health.get("wld", 0)),
                "writer_normal_oldest_age_ms": int(latest_health.get("wna", 0)),
                "writer_low_oldest_age_ms": int(latest_health.get("wla", 0)),
            },
        },
        "transport": {
            "python_event_queue": transport_python_event_queue,
            "go_ingest": latest_ingest,
            "python_outbound_receive": dict(client_stats.get("outbound_receive") or {}),
        },
        "client": client_stats if deep_transport_metrics else {},
        "worker": worker_stats,
        **_radar_availability(enabled, _radar_core_client, worker_stats),
    }


def _radar_availability(enabled: bool, client, worker_stats: dict) -> dict:
    """Whether radar is working, and if not, why, for the radar page."""
    if not enabled:
        return {"available": False, "unavailable_reason": "turned off in the server settings"}
    if client is not None and client.is_connected():
        return {"available": True, "unavailable_reason": None}
    reason = _radar_fault(worker_stats.get("last_error")) or "the radar service is not running"
    retry = worker_stats.get("next_restart_in_s")
    if retry is not None:
        reason = f"{reason}; next restart in {round(retry)} s"
    return {"available": False, "unavailable_reason": reason}


def _radar_fault(error: str | None) -> str | None:
    """The worker's fault in plain words. Its own text has paths and program output, so it is for
    developers only (and the log)."""
    if config.DEBUG_TOOLS or not error:
        return error
    if "binary not found" in error or "not executable" in error:
        return "the radar service is not installed"
    if error.startswith("failed to"):
        return "the radar service could not be started"
    return None


def _health_payload() -> dict:
    """What the Status page checks. Reads no database, so it answers when the disk is full."""
    beast = config.INGEST_MODE != "readsb"
    client = _receiver_client
    radar_client = _radar_core_client
    worker = _radar_core_worker.stats() if _radar_core_worker is not None else {}
    connected = radar_client is not None and radar_client.is_connected()
    return {
        "receiver": {
            "source": f"{config.BEAST_HOST}:{config.BEAST_PORT}" if beast else "readsb",
            "connected": client is not None and client.connected if beast else None,
            "last_message_age_s": state.last_message_age_s(),
        },
        "db_writer": _db_writer_health.as_dict(_db_writer_task is not None and not _db_writer_task.done()),
        "radar": {
            "enabled": bool(config.RADAR_CORE_ENABLED),
            "connected": connected,
            "answered_s_ago": radar_client.stats().get("latest_health_age_s") if connected else None,
            "reason": _radar_fault(worker.get("last_error")),
            "restart_in_s": worker.get("next_restart_in_s"),
        },
    }


def _start_msg_processor() -> threading.Thread:
    """Start the daemon thread that decodes Beast messages from _msg_queue.
    Uses make_pause_aware_decoder so the benchmark can pause it cleanly."""
    _run = make_pause_aware_decoder(
        _msg_queue,
        state,
        _DECODE_SENTINEL,
        radar_batch_sink=_enqueue_radar_events,
    )
    t = threading.Thread(target=_run, daemon=True, name="beast-decoder")
    t.start()
    return t


def _enqueue_radar_event(radar_event: tuple[int, int, str, float | None]) -> None:
    _enqueue_radar_events([radar_event])


def _radar_event_loss_snapshot(client_stats: dict) -> dict:
    with _radar_input_lock:
        summary = event_losses(_msg_drops + _decoder_shutdown_drops, _radar_drops, client_stats)
        summary["decoder_shutdown_messages"] = _decoder_shutdown_drops
        summary["observed_df11_by_iid"] = dict(_radar_offered_by_iid)
        summary["radar_queue_losses_by_reason_iid"] = {
            reason: dict(counts) for reason, counts in _radar_losses_by_reason.items()
        }
        return summary


def _enqueue_radar_events(events: list[tuple[int, int, int | str, float | None]], *, observed_at=None) -> None:
    global _radar_drops
    # Activity describes validated observations, not successful delivery to Go.
    try:
        code_activity.add(events, observed_at=observed_at)
    except Exception:
        log.warning("Could not count observed replies per code", exc_info=True)
    with _radar_input_lock:
        _radar_offered_by_iid.update(event[1] for event in events)
        accepted = 0
        reason = "input_closed" if _radar_input_closed else "queue_full"
        if not _radar_input_closed:
            _, accepted = put_events(_radar_queue, events)
        lost = len(events) - accepted
        if lost:
            _radar_drops += lost
            _radar_losses_by_reason[reason].update(event[1] for event in events[accepted:])


def _discard_radar_on_shutdown(event) -> None:
    global _radar_drops
    if event is _RADAR_SENTINEL:
        return
    with _radar_input_lock:
        _radar_drops += 1
        _radar_losses_by_reason["shutdown_discard"][event[1]] += 1


def _start_radar_processor() -> threading.Thread:
    global _radar_input_closed
    with _radar_input_lock:
        _radar_input_closed = False

    def _target_radar_batch_size(current_qsize: int) -> int:
        if current_qsize < _RADAR_BATCH_BACKLOG_THRESHOLD:
            return _RADAR_BATCH_SIZE
        return min(_RADAR_BATCH_SIZE_MAX, max(_RADAR_BATCH_SIZE, current_qsize + 1))

    def _run() -> None:
        while True:
            t_wait_start = time.perf_counter()
            item = _radar_queue.get()
            queue_wait_s = time.perf_counter() - t_wait_start
            if item is _RADAR_SENTINEL:
                return
            stopping = False
            try:
                batch = [item]
                target_batch_size = _target_radar_batch_size(_radar_queue.qsize())
                t_batch_fill_start = time.perf_counter()
                for _ in range(target_batch_size - 1):
                    try:
                        next_item = _radar_queue.get_nowait()
                        if next_item is _RADAR_SENTINEL:
                            stopping = True
                            break
                        batch.append(next_item)
                    except queue.Empty:
                        break

                batch_fill_s = time.perf_counter() - t_batch_fill_start
                t_process_start = time.perf_counter()
                t_process_cpu_start = time.thread_time()
                try:
                    code_models.on_df11_batch(batch)
                except Exception:
                    log.exception("radar-worker: could not forward %d replies", len(batch))
                process_cpu_s = time.thread_time() - t_process_cpu_start
                process_wall_s = time.perf_counter() - t_process_start
                _radar_worker_timings.append({
                    "ts_s": time.time(),
                    "queue_wait_ms": round(queue_wait_s * 1000, 2),
                    "batch_fill_ms": round(batch_fill_s * 1000, 2),
                    "process_wall_ms": round(process_wall_s * 1000, 2),
                    "process_cpu_ms": round(process_cpu_s * 1000, 2),
                    "process_offcpu_ms": round(max(0.0, process_wall_s - process_cpu_s) * 1000, 2),
                    "batch_size": len(batch),
                    "batch_target": target_batch_size,
                })
            except Exception:
                log.exception("radar-worker: unhandled error")
            if stopping:
                return

    t = threading.Thread(target=_run, daemon=True, name="radar-worker")
    t.start()
    return t


def _get_cycle_snapshot(mode: str = "full") -> dict:
    """Return a snapshot, reusing the cached one if it was built in this cycle.

    Both async loops run on the same event thread so the cache is never written
    concurrently.  The TTL is half a push interval — short enough that stale data
    is never served, long enough to cover both loops landing in the same cycle.
    """
    global _snapshot_cache, _snapshot_cache_ts, _snapshot_cache_mode
    now = time.time()
    if (
        _snapshot_cache is not None
        and _snapshot_cache_mode == mode
        and now - _snapshot_cache_ts < _SNAPSHOT_CACHE_TTL_S
    ):
        return _snapshot_cache
    snap = state.get_snapshot(mode=mode)
    _snapshot_cache = snap
    _snapshot_cache_ts = now
    _snapshot_cache_mode = mode
    return snap


# ---------------------------------------------------------------------------
# Background tasks
# ---------------------------------------------------------------------------

def _enqueue_frames(frames: list[dict], stream: str | None = None) -> None:
    global _msg_drops
    dropped = _msg_queue.put_frames(frames, stream)
    if dropped:
        _msg_drops += dropped
        state.receiver.drops = _msg_drops


async def _beast_runner() -> None:
    global _receiver_client, _receiver_connections
    control = BeastControl(config)
    client = _receiver_client = BeastClient(*control.endpoint, name="receiver", control=control,
                                            on_batch=_enqueue_frames, connections=_receiver_connections,
                                            inbox=_msg_queue)
    try:
        await client.run()
    finally:
        _receiver_connections = client.connections
        _receiver_client = None


async def _mlat_runner(name: str, host: str, port: int) -> None:
    client = BeastClient(host, port, name=f"MLAT {name}", silent_after_s=300,  # often nothing for a minute or two
                         on_batch=lambda frames: _enqueue_frames(frames, name), inbox=_msg_queue)
    log.info("MLAT runner starting: %s (%s:%s)", name, host, port)
    await client.run()


# The connections to the receiver and the MLAT sources, which Settings can change while running.
_feeds: list[asyncio.Task] = []
_feeds_lock = asyncio.Lock()


async def _connect_feeds() -> None:
    """Connect to the receiver and MLAT sources that are set now, in place of those before."""
    async with _feeds_lock:
        for task in _feeds:
            task.cancel()
        await asyncio.gather(*_feeds, return_exceptions=True)
        _feeds.clear()
        # Before the first-run screen is answered there is no receiver to connect to.
        if settings_store.used_at_start("INGEST_MODE") == "readsb" or await asyncio.to_thread(
                settings_store.setup_needed, stats_db):
            return
        _feeds.append(asyncio.create_task(_beast_runner()))
        _feeds.extend(asyncio.create_task(_mlat_runner(*server)) for server in config.MLAT_SERVERS)


_change_tasks: set[asyncio.Task] = set()


def _settings_changed(names: set[str]) -> None:
    """What keeps a copy of a setting, or has to act on it, when Settings changes it."""
    work = []
    if names & {"BEAST_HOST", "BEAST_PORT", "MLAT_SERVERS"}:
        work.append(_connect_feeds())
    elif any(name.startswith("BEAST_") for name in names) and _receiver_client is not None:
        work.append(_receiver_client.control.update(config))
    if "AIRCRAFT_TIMEOUT" in names or "HIRES_MAX_AGE_S" in names:
        _apply_memory_policy(memory_policy.get_status()["memory_level"])
    if "HIRES_MAX_POINTS" in names:
        hires_buffer.set_max_points(config.HIRES_MAX_POINTS)
    if "HOME_COUNTRY" in names:
        work.append(_mark_foreign_military())
    if names & {"TERRAIN_ENABLED", "RECEIVER_PLACE"} and config.RECEIVER_LAT is not None:
        work.append(asyncio.to_thread(terrain_prewarm, config.RECEIVER_LAT, config.RECEIVER_LON))
    for coroutine in work:
        task = asyncio.create_task(coroutine)
        _change_tasks.add(task)
        task.add_done_callback(_change_done)


def _change_done(task: asyncio.Task) -> None:
    _change_tasks.discard(task)
    if not task.cancelled() and task.exception():
        log.error("A changed setting could not be put to use", exc_info=task.exception())


async def _db_update_checker() -> None:
    await asyncio.sleep(10)
    mirror_completed = await asyncio.to_thread(enrichment.db.check_for_updates)
    if mirror_completed:
        # Cold start: the lookup data has just arrived. Look every live aircraft up again.
        state.seed_adsbx_queue(list(state.get_icaos()))
        state.seed_hexdb_queue(list(state.get_icaos()))
        log.info("Enrichment data downloaded — re-enqueued %d aircraft", len(state.get_icaos()))
    while True:
        await asyncio.sleep(86400)
        await asyncio.to_thread(enrichment.db.check_for_updates)


async def _prewarm_heatmap_options() -> None:
    """Read the filter lists once the start has settled, so no page has to wait for them."""
    await asyncio.sleep(60)
    try:
        await asyncio.to_thread(stats_db.heatmap_options)
    except Exception:
        log.exception("Could not read the heatmap filter lists; the first page to ask will")


async def _hexdb_cache_flusher() -> None:
    """Flush the hexdb cache to SD at most every 5 minutes, only when dirty.
    Batches all lookups since the last flush into a single gzip write."""
    while True:
        await asyncio.sleep(300)
        await asyncio.to_thread(enrichment.db.flush_hexdb_cache_if_dirty)


async def _backup_runner() -> None:
    """Nightly backup at local midnight. Uses DB-configured path (falls back to env var)."""
    while True:
        now = datetime.now()
        next_midnight = datetime(now.year, now.month, now.day) + timedelta(days=1)
        await asyncio.sleep((next_midnight - now).total_seconds())
        try:
            await asyncio.to_thread(stats_db.run_backup)
        except Exception:
            log.exception("Nightly backup failed")


async def _adsbx_task() -> None:
    """Drain the ADSBx enrichment queue for newly-seen aircraft.

    Runs every 0.5s, up to 20 ICAOs per cycle. All SQLite lookups for the batch
    run in a single asyncio.to_thread call — one thread per cycle instead of N —
    to minimise GIL contention with the decoder thread.
    """
    await asyncio.sleep(2)  # brief startup delay — let the decoder warm up first
    while True:
        batch = state.pop_adsbx_queue(max_n=20)
        if batch:
            def _lookup_batch(icaos: set) -> dict:
                return {icao: enrichment.db.get_adsbx(icao) for icao in icaos}
            results = await asyncio.to_thread(_lookup_batch, batch)
            for icao, adsbx in results.items():
                state.apply_adsbx(icao, adsbx)
        await asyncio.sleep(0.5)


def _pick_first(*values) -> str | None:
    """Return the first non-empty string value; strips whitespace from str values."""
    for value in values:
        text = (value or "").strip() if isinstance(value, str) else value
        if text:
            return text
    return None


async def _enrich_live_icao(icao: str) -> None:
    """Fetch enrichment for one queued ICAO (adsbx → tar1090 → hexdb) and apply it."""
    cache = {
        "adsbx":   enrichment.db.get_adsbx_cached(icao) is not None,
        "tar1090": enrichment.db.get_tar1090_cached(icao) is not None,
        "hexdb":   enrichment.db.get_hexdb_cached(icao) is not None,
    }
    adsbx   = await asyncio.to_thread(enrichment.db.get_adsbx, icao)
    tar1090 = await asyncio.to_thread(enrichment.db.get_tar1090, icao)

    registration = _pick_first(
        adsbx.get("reg") if adsbx else None,
        tar1090.get("Registration") if tar1090 else None,
    )
    type_code = _pick_first(
        adsbx.get("icaotype") if adsbx else None,
        tar1090.get("ICAOTypeCode") if tar1090 else None,
    )
    operator = _pick_first(
        adsbx.get("ownop") if adsbx else None,
        tar1090.get("RegisteredOwners") if tar1090 else None,
    )
    manufacturer = _pick_first(
        adsbx.get("manufacturer") if adsbx else None,
        tar1090.get("Manufacturer") if tar1090 else None,
    )

    hexdb = None
    if not registration or not type_code or not operator or not manufacturer:
        hexdb = await asyncio.to_thread(enrichment.db.lookup_hexdb, icao)

    if tar1090:
        state.apply_hexdb(icao, tar1090)
    if hexdb:
        state.apply_hexdb(icao, hexdb)

    # Re-resolve with hexdb so offline aircraft registry also gets updated.
    registration  = _pick_first(registration, hexdb.get("Registration") if hexdb else None)
    type_code     = _pick_first(type_code, hexdb.get("ICAOTypeCode") if hexdb else None)
    manufacturer  = _pick_first(manufacturer, hexdb.get("Manufacturer") if hexdb else None)
    type_category = None
    if type_code:
        ti = enrichment.db.get_type_info(type_code)
        if ti:
            type_category = ti.get("desc") or None

    if not operator and hexdb:
        flag_code = (hexdb.get("OperatorFlagCode") or "").strip()
        if flag_code:
            op = enrichment.db.get_operator(flag_code)
            if op:
                operator = op.get("n")
        if not operator:
            operator = (hexdb.get("RegisteredOwners") or "").strip() or None

    pending = not all([registration, type_code, operator, manufacturer])
    resolved_sources = {
        "registration": (
            "adsbx" if adsbx and registration == _pick_first(adsbx.get("reg")) else
            "tar1090" if tar1090 and registration == _pick_first(tar1090.get("Registration")) else
            "hexdb" if hexdb and registration == _pick_first(hexdb.get("Registration")) else "—"
        ),
        "type_code": (
            "adsbx" if adsbx and type_code == _pick_first(adsbx.get("icaotype")) else
            "tar1090" if tar1090 and type_code == _pick_first(tar1090.get("ICAOTypeCode")) else
            "hexdb" if hexdb and type_code == _pick_first(hexdb.get("ICAOTypeCode")) else "—"
        ),
        "operator": (
            "adsbx" if adsbx and operator == _pick_first(adsbx.get("ownop")) else
            "tar1090" if tar1090 and operator == _pick_first(tar1090.get("RegisteredOwners")) else
            "hexdb" if hexdb and operator == _pick_first(hexdb.get("RegisteredOwners")) else
            "hexdb_flag" if hexdb and operator else "—"
        ),
        "manufacturer": (
            "adsbx" if adsbx and manufacturer == _pick_first(adsbx.get("manufacturer")) else
            "tar1090" if tar1090 and manufacturer == _pick_first(tar1090.get("Manufacturer")) else
            "hexdb" if hexdb and manufacturer == _pick_first(hexdb.get("Manufacturer")) else "—"
        ),
        "year":    "adsbx" if adsbx and _pick_first(adsbx.get("year")) else "—",
        "military": "adsbx" if adsbx else "—",
    }
    enrichment.log_enrichment_trace(
        icao, "live:queued",
        cache=cache, adsbx=adsbx, tar1090=tar1090, hexdb=hexdb,
        final={
            "registration": registration, "type_code": type_code,
            "operator": operator, "manufacturer": manufacturer,
            "year": _pick_first(adsbx.get("year") if adsbx else None),
            "military": "Y" if bool(adsbx and adsbx.get("mil")) else "N",
            "type_category": type_category,
        },
        resolved_sources=resolved_sources,
        pending=pending,
    )

    if registration or type_code or operator or manufacturer:
        await asyncio.to_thread(
            stats_db.update_aircraft_enrichment,
            icao, registration, type_code, type_category, operator, manufacturer,
        )


async def _hexdb_task() -> None:
    """Process deferred live enrichment in order: ADSBx, tar1090, then hexdb for gaps."""
    await asyncio.sleep(5)  # brief startup delay
    while True:
        batch = state.pop_hexdb_queue(max_n=10)
        for icao in batch:
            await _enrich_live_icao(icao)
            await asyncio.sleep(1)  # 1 req/sec rate limit
        await asyncio.sleep(5)


_last_wal_checkpoint: float = 0.0
_WAL_CHECKPOINT_INTERVAL = 3600.0  # 1 hour
_open_visits_saved = -math.inf  # when, by the monotonic clock


def _wal_checkpoint_passive() -> None:
    """Run a PASSIVE WAL checkpoint — returns immediately, doesn't block readers."""
    try:
        with stats_db._connect() as conn:
            conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
        log.debug("Periodic WAL checkpoint complete")
    except Exception:
        log.warning("Periodic WAL checkpoint failed", exc_info=True)


def _is_credible(icao: str, msg_count: int, mlat: bool) -> bool:
    """Core ghost-filter logic shared by both Aircraft-object and dict callers."""
    if config.GHOST_FILTER_MSGS <= 0:
        return True
    if msg_count >= config.GHOST_FILTER_MSGS:
        return True
    # MLAT-confirmed aircraft are real (multilaterated by multiple receivers)
    if mlat:
        return True
    if enrichment.db.get_adsbx(icao):
        return True
    if enrichment.db.get_hexdb_cached(icao):
        return True
    if enrichment.db.get_tar1090_cached(icao):
        return True
    return False


def _credible_aircraft(ac) -> bool:
    """Ghost filter for Aircraft dataclass objects (used at visit close time)."""
    return _is_credible(ac.icao, ac.msg_count + ac.uat_msg_count, bool(ac.mlat))


def _ghost_credible(ac: dict) -> bool:
    """Return True if this aircraft (dict snapshot) is likely real and should be persisted."""
    return _is_credible(ac["icao"], ac.get("msg_count", 0) + ac.get("uat_msg_count", 0), bool(ac.get("mlat")))


def _coverage_is_mlat(ac: dict) -> bool:
    """Use the fix provenance, falling back for older snapshots without it."""
    source = ac.get("pos_source")
    return source == "mlat" if source else bool(ac.get("mlat"))


_receiver_written_ts = -1
_readsb_saved: dict[int, dict] = {}  # readsb windows already in the database


def _write_receiver_minutes() -> None:
    """Persist each completed interval, allowing late stats.json polls to fill in noise."""
    global _receiver_written_ts
    windows = readsb_stats.completed_windows()
    rows = state.receiver_minutes(_receiver_written_ts)
    if rows:
        stats_db.write_receiver_metrics(rows)
        _receiver_written_ts = rows[-1]["ts"]
    # The poller and DB loop can wake in either order. Update matching
    # timestamps even if their receiver minute was written on the last cycle.
    for ts, stats in windows.items():
        if ts <= _receiver_written_ts and _readsb_saved.get(ts) != stats:
            if stats_db.write_readsb_stats(ts, stats):
                _readsb_saved[ts] = stats
    for ts in _readsb_saved.keys() - windows.keys():
        del _readsb_saved[ts]


def _coverage_altitude(ac: dict) -> int | None:
    """Allow readsb-validated cached altitude for coverage, without asserting its age."""
    position_age = ac.get("last_pos_age")
    if position_age is None or not 0 <= position_age <= config.POS_FRESH_S:
        return None
    altitude_age = ac.get("last_alt_age")
    if ac.get("altitude_cached_readsb") or (
        altitude_age is not None and 0 <= altitude_age <= config.ALT_FRESH_S
    ):
        return ac.get("altitude")
    return None


class _DbWriterHealth:
    """What the minute writer last did, for /api/status.

    Each step of a cycle fails on its own: the rest of the cycle still runs and the
    failed step is tried again on the next cycle. Completed minutes stay in the
    rolling rate history (and the watermark does not move) until a write commits.
    """

    def __init__(self) -> None:
        self.started_ts: float | None = None
        self.cycles = 0
        self.last_cycle_ts: float | None = None
        self.last_success_ts: dict[str, float] = {}
        self.failures_total = 0
        self.consecutive_failures: dict[str, int] = {}
        self.last_error: str | None = None
        self.last_error_step: str | None = None
        self.last_error_ts: float | None = None

    def ok(self, step: str) -> None:
        self.last_success_ts[step] = time.time()
        self.consecutive_failures[step] = 0

    def failed(self, step: str, exc: BaseException) -> None:
        self.failures_total += 1
        self.consecutive_failures[step] = self.consecutive_failures.get(step, 0) + 1
        self.last_error = f"{type(exc).__name__}: {exc}"
        self.last_error_step = step
        self.last_error_ts = time.time()

    def as_dict(self, running: bool) -> dict:
        return {
            "running": running,
            "started_ts": self.started_ts,
            "cycles": self.cycles,
            "last_cycle_ts": self.last_cycle_ts,
            "last_minute_write_ts": self.last_success_ts.get("minute"),
            "last_success_ts": dict(self.last_success_ts),
            "failures_total": self.failures_total,
            "failing_steps": sorted(k for k, v in self.consecutive_failures.items() if v),
            "consecutive_failures": {k: v for k, v in self.consecutive_failures.items() if v},
            "last_error": self.last_error,
            "last_error_step": self.last_error_step,
            "last_error_ts": self.last_error_ts,
        }


_db_writer_health = _DbWriterHealth()
_db_writer_task: asyncio.Task | None = None


async def _db_step(step: str, fn, *args) -> bool:
    """Run one blocking database step off the loop; log and record a failure."""
    try:
        await _to_its_end(asyncio.to_thread(fn, *args))  # at shutdown, before the final saves begin
    except Exception as exc:
        _db_writer_health.failed(step, exc)
        log.exception("DB writer: %s failed, retrying next cycle", step)
        return False
    _db_writer_health.ok(step)
    return True


async def _save_locate_checks() -> None:
    if _locate_service is None:
        return
    await _db_step("locate_switch", _locate_service.apply)
    await _db_step("locate_watchlist", _locate_service.read_watchlist)
    await _db_step("locate_checks", _locate_service.checks.save, stats_db.save_locate_checks)
    locator = _locate_service.locator
    if locator is not None:
        await _db_step("pulse_sequences", locator.save_sequences, stats_db.save_pulse_sequences)
        await _db_step("radar_pulse_blocks", locator.save_radar_places, stats_db.save_radar_pulse_blocks)
        await _db_step("radar_pair_blocks", locator.save_pair_places, stats_db.save_radar_pair_blocks)


def _snapshot_to_save() -> dict:
    """The live state without ghost aircraft (bogus CRC decodes)."""
    snapshot = state.get_snapshot()
    if config.GHOST_FILTER_MSGS > 0:
        snapshot = {**snapshot, "aircraft": [ac for ac in snapshot.get("aircraft", []) if _ghost_credible(ac)]}
    return snapshot


async def _db_writer_cycle(last_day: str) -> str:
    """One minute's persistence. Returns the day whose rollup is done."""
    global _last_wal_checkpoint, _open_visits_saved
    # Read before the snapshot: once the UTC day has changed, the snapshot is sure to
    # hold the last minute of the day before.
    today = utc_today().isoformat()
    snapshot = await asyncio.to_thread(_snapshot_to_save)
    minute_saved = await _db_step("minute", stats_db.write_minute, snapshot)
    if today != last_day and minute_saved:
        # A day is rolled up only after its last minute is saved, and marked done only
        # once the rollup has committed; until then every cycle tries again.
        if await _db_step("rollup", stats_db.rollup_missed_days):
            await _db_step("prune", stats_db.prune)
            notifications.reset_daily()
            last_day = today
    await _db_step("receiver_minutes", _write_receiver_minutes)
    if time.monotonic() - _open_visits_saved >= config.REGISTRY_FLUSH_SECONDS and await _save_open_visits():
        _open_visits_saved = time.monotonic()
    await _save_freshness()
    if config.COMMB_DIAGNOSTICS:
        await _db_step("commb", stats_db.commb.flush, state.receiver.commb)
    await _db_step("mlat_delays", mlat_delays.save, stats_db.save_mlat_delays)
    await _save_locate_checks()

    # Periodic WAL checkpoint — keeps the WAL file small between restarts.
    # PASSIVE mode doesn't block readers or writers.
    if time.monotonic() - _last_wal_checkpoint >= _WAL_CHECKPOINT_INTERVAL:
        if await _db_step("wal_checkpoint", _wal_checkpoint_passive):
            _last_wal_checkpoint = time.monotonic()

    # Refresh in-memory sighting counts from DB so NEW badge stays accurate
    current_icaos = [ac["icao"] for ac in snapshot.get("aircraft", [])]
    if current_icaos:
        try:
            fresh_counts = await asyncio.to_thread(
                stats_db.query_sighting_counts_for_icaos, current_icaos
            )
        except Exception as exc:
            _db_writer_health.failed("sighting_counts", exc)
            log.exception("DB writer: sighting_counts failed, retrying next cycle")
        else:
            _db_writer_health.ok("sighting_counts")
            state.update_sighting_counts(fresh_counts)

    # Write coverage samples for aircraft that have a position
    if config.RECEIVER_LAT is not None and config.RECEIVER_LON is not None:
        now_ts = int(time.time())
        samples = (
            (now_ts, ac["icao"], ac["bearing_deg"], ac["range_nm"],
             _coverage_altitude(ac),
             ac.get("signal_raw"),
             int(_coverage_is_mlat(ac)))
            for ac in snapshot.get("aircraft", [])
            if (ac.get("bearing_deg") is not None and ac.get("range_nm") is not None
                    and ac.get("last_pos_age") is not None
                    and ac.get("last_pos_age") <= config.POS_FRESH_S)
        )
        await _db_step("coverage", stats_db.write_coverage_tuples, samples)
    return last_day


async def _db_writer() -> None:
    """Write completed minute stats to SQLite every minute; roll up at day boundary.

    Supervised: no database or snapshot failure ends the loop; each is recorded in
    _db_writer_health and the work is retried on the next 60 s cycle.
    """
    last_day = utc_today().isoformat()
    _db_writer_health.started_ts = time.time()
    while True:
        await asyncio.sleep(60)
        try:
            last_day = await _db_writer_cycle(last_day)
        except Exception as exc:
            _db_writer_health.failed("cycle", exc)
            log.exception("DB writer: cycle failed, retrying next cycle")
        _db_writer_health.cycles += 1
        _db_writer_health.last_cycle_ts = time.time()


def _lookup_route(callsign: str) -> tuple[str | None, str | None]:
    """Origin and destination from adsbdb.com, or neither if it cannot say."""
    import urllib.request
    try:
        with urllib.request.urlopen(f"https://api.adsbdb.com/v0/callsign/{callsign}", timeout=15) as resp:
            data = json.loads(resp.read())
        route = data.get("response", {}).get("flightroute") or {}
        return ((route.get("origin") or {}).get("icao_code") or None,
                (route.get("destination") or {}).get("icao_code") or None)
    except Exception:
        return None, None


def _queue_route(visit_id: int, callsign: str) -> None:
    global _route_queue_drops
    if len(_route_queue) == _route_queue.maxlen:
        _route_queue_drops += 1
        log.warning("route enrichment queue full — drop #%d (visit %d %s)",
                    _route_queue_drops, visit_id, callsign)
    _route_queue.append((visit_id, callsign))


async def _route_enricher() -> None:
    """Resolve origin/destination airports for completed visits via adsbdb.com.

    New visits come first. Between them it catches up on the last day's visits that have
    no route, since the queue is lost at a restart. No failure may end this loop.
    """
    backlog: deque[tuple[int, str]] = deque()
    try:
        backlog.extend(await asyncio.to_thread(
            stats_db.visits_without_route, int(time.time()) - _ROUTE_CATCH_UP_S))
    except Exception:
        log.exception("Routes: could not read the visits that still lack one")
    while True:
        if not _route_queue and not backlog:
            await asyncio.sleep(10)
            continue
        visit_id, callsign = (_route_queue or backlog).popleft()
        try:
            origin, dest = await asyncio.to_thread(_lookup_route, callsign)
            if origin or dest:
                await asyncio.to_thread(stats_db.update_visit_route, visit_id, origin, dest)
        except Exception:
            log.exception("Routes: could not save the route of visit %d; trying again later", visit_id)
            _queue_route(visit_id, callsign)
            await asyncio.sleep(10)
        await asyncio.sleep(0.5)  # max 2 req/s — adsbdb is a free service


def _cast_enabled() -> bool:
    """Return True when cast has enough config to trigger on live traffic."""
    global _cast_enabled_cache, _cast_enabled_cache_ts
    now = time.monotonic()
    if now - _cast_enabled_cache_ts < 10.0:
        return _cast_enabled_cache
    try:
        cfg = stats_db.get_cast_config()
        rules = stats_db.get_cast_rules()
        _cast_enabled_cache = bool(
            (cfg.get("device_name") or "").strip()
            and (cfg.get("lan_url") or "").strip()
            and any(bool(rule.get("enabled", 1)) for rule in rules)
        )
    except Exception:
        log.debug("cast: config probe failed", exc_info=True)
        _cast_enabled_cache = False
    _cast_enabled_cache_ts = now
    return _cast_enabled_cache


async def _to_its_end(save) -> None:
    """Await save, also when the caller is cancelled meanwhile: the cancellation then follows its end.
    So whatever a failed write puts back is there for the final save at shutdown."""
    task = asyncio.ensure_future(save)
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        await asyncio.wait({task})
        raise


async def _close_expired_visits(expired: list) -> None:
    """Persist timed-out visits and queue route enrichment when needed.

    The aircraft are already gone from the live state, so visits that cannot be saved are
    kept here and tried again with the next call.
    """
    _unsaved_visits.extend(_visit_rows(expired))
    if _unsaved_visits:
        await _to_its_end(_save_visits())


def _visit_rows(aircraft: list) -> list[tuple]:
    return [(ac.icao, int(ac.first_seen), int(ac.last_seen),
             ac.callsign, ac.squawk, ac.max_altitude, ac.msg_count + ac.uat_msg_count)
            for ac in aircraft if _credible_aircraft(ac)]


async def _save_open_visits() -> bool:
    """Save the visits under way, and finished ones still unsaved, for a start after a power cut."""
    return await _db_step("open_visits", lambda: stats_db.save_open_visits(_unsaved_visits + _visit_rows(state.tracked())))


async def _save_visits() -> None:
    visits = _unsaved_visits.copy()
    _unsaved_visits.clear()
    try:
        visit_ids = await asyncio.to_thread(stats_db.write_visits, visits)
    except Exception:
        _unsaved_visits[:0] = visits
        log.exception("Visits: could not save %d finished visit(s); keeping them to try again", len(visits))
        return
    for visit_id, visit in zip(visit_ids, visits):
        if visit[3]:
            _queue_route(visit_id, visit[3])


def _record_track_point(ac: dict, now: float) -> None:
    """Record a track point if the aircraft has a reliable position that is not an old one."""
    if (
        (ac.get("last_pos_age") or 0) <= config.POS_FRESH_S and
        ac.get("bearing_deg") is not None
        and ac.get("range_nm") is not None
        and ac.get("lat") is not None
        and ac.get("pos_confident")
    ):
        track_store.record(
            icao=ac["icao"],
            bearing_deg=ac["bearing_deg"],
            range_nm=ac["range_nm"],
            altitude_ft=ac.get("altitude"),
            lat=ac["lat"],
            lon=ac["lon"],
            military=bool(ac.get("military")),
            mlat=bool(ac.get("mlat")),
            interesting=bool(ac.get("interesting")),
            acas_ra_active=bool(ac.get("acas_ra_active")),
            mlat_source=ac.get("mlat_source"),
            now=now,
        )


async def _housekeeping_loop() -> None:
    """Keep unattended collection healthy without building broadcast snapshots."""
    global _trail_housekeeping_last_ts, _visit_merge_last_ts
    while True:
        await asyncio.sleep(config.PUSH_INTERVAL_S)
        try:
            expired = state.expire_aircraft()
            await _close_expired_visits(expired)
            # Prune tracks for aircraft that have left the live set.  Must run
            # after expire_aircraft() so the active set reflects post-expiry state.
            track_store.expire(state.get_icaos())

            # Low-frequency unattended trail accumulation.  Keeps recent trail
            # history available for clients that connect after a no-client period.
            # When clients ARE connected, _broadcast_loop records every cycle so
            # TrackStore's per-aircraft rate limiter makes these calls no-ops.
            now_ts = time.time()
            if now_ts - _trail_housekeeping_last_ts >= _TRAIL_HOUSEKEEPING_INTERVAL_S:
                _trail_housekeeping_last_ts = now_ts
                _trail_snap = await asyncio.to_thread(_get_cycle_snapshot, "full")
                for _ac in _trail_snap["aircraft"]:
                    _record_track_point(_ac, now_ts)

            if now_ts - _visit_merge_last_ts >= _VISIT_MERGE_INTERVAL_S:
                _visit_merge_last_ts = now_ts
                merged = await asyncio.to_thread(stats_db.merge_short_visits)
                if merged:
                    log.info("Daily visit merge: consolidated %d split visit(s)", merged)

            # Sample queue depth (Beast mode only — queue unused in readsb/hybrid).
            if config.INGEST_MODE == "beast":
                _current_queue_depth = _msg_queue.qsize()
                _queue_depth_samples.append(_current_queue_depth)
                if config.MEMORY_POLICY_ENABLED:
                    memory_policy.report_queue_depth(_current_queue_depth)
        except Exception:
            log.exception("_housekeeping_loop: unhandled error — continuing")


async def _notify_cast_loop() -> None:
    """Run live notifications/cast without tying them to WebSocket clients."""
    import time
    while True:
        await asyncio.sleep(config.PUSH_INTERVAL_S)
        try:
            _notify_enabled = notifications.any_channel()
            _cast_on = await asyncio.to_thread(_cast_enabled)
            if not _notify_enabled and not _cast_on:
                continue

            # Use the same snapshot mode as _broadcast_loop so the cycle cache is shared.
            if config.SNAPSHOT_MODE_OVERRIDE:
                _notify_snap_mode = config.SNAPSHOT_MODE_OVERRIDE
            elif config.MEMORY_POLICY_ENABLED:
                _notify_snap_mode = memory_policy.get_policy()["snapshot_mode"]
            else:
                _notify_snap_mode = "full"
            snapshot = await asyncio.to_thread(_get_cycle_snapshot, _notify_snap_mode)
            now = time.time()

            # Refresh watchlist cache from DB every 30s
            global _watchlist_cache, _watchlist_cache_ts
            if _notify_enabled and now - _watchlist_cache_ts > 30:
                rows = await asyncio.to_thread(stats_db.get_notify_watchlist)
                _watchlist_cache = {r["icao"]: r["max_range_nm"] for r in rows}
                _watchlist_cache_ts = now

            notify_tasks = []
            # Check per-trigger prefs once per cycle (uses cached prefs, <1µs each).
            # Avoids dispatching any threads for triggers the user has turned off.
            _mil_on  = _notify_enabled and notifications.trigger_enabled("notify_military")
            _int_on  = _notify_enabled and notifications.trigger_enabled("notify_interesting")
            # Collect matching aircraft first; dispatch at most 3 threads per cycle
            # regardless of how many aircraft match, replacing the previous O(N) dispatch.
            _mil_batch: list[dict] = []
            _int_batch: list[dict] = []
            _wl_batch:  list[dict] = []
            for ac in snapshot["aircraft"]:
                if not _notify_enabled:
                    break  # cast-only cycle: no notifications to collect
                icao = ac["icao"]
                if icao in _watchlist_cache and not notifications.already_notified(f"watchlist:{icao}"):
                    _wl_batch.append({
                        "icao": icao, "callsign": ac.get("callsign"),
                        "registration": ac.get("registration"), "operator": ac.get("operator"),
                        "altitude": ac.get("altitude"), "range_nm": ac.get("range_nm"),
                        "max_range_nm": _watchlist_cache[icao],
                    })
                if _mil_on and ac.get("military") and not notifications.already_notified(f"military:{icao}"):
                    _mil_batch.append({
                        "icao": icao, "callsign": ac.get("callsign"),
                        "operator": ac.get("operator"), "country": ac.get("country"),
                        "altitude": ac.get("altitude"), "range_nm": ac.get("range_nm"),
                    })
                if _int_on and ac.get("interesting") and not notifications.already_notified(f"interesting:{icao}"):
                    _int_batch.append({
                        "icao": icao, "callsign": ac.get("callsign"),
                        "type_code": ac.get("type_code"), "operator": ac.get("operator"),
                        "altitude": ac.get("altitude"), "range_nm": ac.get("range_nm"),
                    })
            if _mil_batch:
                notify_tasks.append(asyncio.to_thread(notifications.notify_military_batch, _mil_batch))
            if _int_batch:
                notify_tasks.append(asyncio.to_thread(notifications.notify_interesting_batch, _int_batch))
            if _wl_batch:
                notify_tasks.append(asyncio.to_thread(notifications.notify_watchlist_batch, _wl_batch))

            if notify_tasks:
                await asyncio.gather(*notify_tasks)

            if _cast_on:
                # Cast check — non-blocking; dispatches I/O to thread internally
                try:
                    cast.check(snapshot["aircraft"])
                except Exception:
                    log.exception("cast: unhandled error in check()")
        except Exception:
            log.exception("_notify_cast_loop: unhandled error — continuing")

 
async def _broadcast_loop() -> None:
    """Broadcast a state snapshot to every connected WebSocket client."""
    import time
    while True:
        await asyncio.sleep(config.PUSH_INTERVAL_S)
        if not _clients:
            continue
        try:
            if config.SNAPSHOT_MODE_OVERRIDE:
                _snap_mode = config.SNAPSHOT_MODE_OVERRIDE
            elif config.MEMORY_POLICY_ENABLED:
                _snap_mode = memory_policy.get_policy()["snapshot_mode"]
            else:
                _snap_mode = "full"
            t_snap = time.perf_counter()
            snapshot = await asyncio.to_thread(_get_cycle_snapshot, _snap_mode)
            snapshot_ms = (time.perf_counter() - t_snap) * 1000

            # Record track points (rate-limited to 1/5s per aircraft inside TrackStore)
            # pos_confident = _pos_reliable() in snapshot; requires a global CPR decode
            # or MLAT fix before a point is accepted.
            now = time.time()
            t_loop_start = time.perf_counter()
            for ac in snapshot["aircraft"]:
                _record_track_point(ac, now)
            t_sync_end = time.perf_counter()

            t_ser = time.perf_counter()
            payload = _json_dumps(snapshot)
            serialize_ms = (time.perf_counter() - t_ser) * 1000

            # Enqueue to each client's send queue — non-blocking, O(1) per client.
            # Clients that fall behind (QueueFull) get this frame dropped; they
            # receive the next snapshot instead.  Actual WS sends happen in the
            # per-client sender coroutine started by websocket_endpoint.
            ws_frames_dropped = 0
            for q in list(_clients.values()):
                try:
                    q.put_nowait(payload)
                except asyncio.QueueFull:
                    ws_frames_dropped += 1
            global _ws_main_frame_drops
            _ws_main_frame_drops += ws_frames_dropped

            t_done = time.perf_counter()
            push_sample = {
                "ts_s":              now,
                "sync_ms":           round((t_sync_end - t_loop_start) * 1000, 2),
                "snapshot_ms":       round(snapshot_ms, 2),
                "gather_ms":         0.0,
                "notify_tasks":      0,
                "broadcast_ms":      round((t_done - t_sync_end) * 1000, 2),
                "serialize_ms":      round(serialize_ms, 2),
                "total_ms":          round((t_done - t_loop_start) * 1000, 2),
                "ac_count":          len(snapshot["aircraft"]),
                "payload_bytes":     len(payload),
                "ws_client_count":   len(_clients),
                "ws_clients_dropped": ws_frames_dropped,
                "ws_send_max_ms":    0.0,
            }
            _push_timings_store.append(push_sample)
            _record_push_perf_sample(push_sample)
            _radar_queue_depth_samples.append(_radar_queue.qsize())
        except Exception:
            log.exception("_broadcast_loop: unhandled error in broadcast cycle — continuing")


def _should_forward_radar_core_position(ac: dict, now: float, *, now_mono: float | None = None) -> bool:
    """Use wall time for measurement freshness and elapsed time for refresh."""
    global _radar_core_position_skipped
    if ac.get("lat") is None or ac.get("lon") is None:
        _radar_core_position_skipped += 1
        return False
    origin = ac.get("position_origin") or "unknown"
    if origin != "adsb":
        _radar_core_position_skipped += 1
        _radar_core_ineligible_origins[origin] = _radar_core_ineligible_origins.get(origin, 0) + 1
        # A returning direct fix must reseed even at unchanged coordinates.
        _radar_core_position_last_sent.pop(ac.get("icao"), None)
        return False
    if not ac.get("pos_confident"):
        _radar_core_position_skipped += 1
        return False
    last_pos_ts = ac.get("radar_position_ts", ac.get("last_pos_ts"))
    if not last_pos_ts or now - float(last_pos_ts) > config.POS_FRESH_S:
        _radar_core_position_skipped += 1
        return False

    icao = ac.get("icao")
    if not icao:
        _radar_core_position_skipped += 1
        return False
    lat = float(ac["lat"])
    lon = float(ac["lon"])
    alt = ac.get("altitude")
    alt_ft = int(alt) if alt is not None else None
    previous = _radar_core_position_last_sent.get(icao)
    if previous is None:
        return True
    prev_lat, prev_lon, prev_alt, prev_sent_mono = previous[:4]
    if len(previous) > 4 and previous[4] != _position_basis(ac.get("radar_position") or {}):
        return True
    wall_revision = ac.get("radar_position_wall_revision")
    if wall_revision is not None and (len(previous) < 6 or previous[5] != wall_revision):
        return True  # current Go position still carries the old wall projection
    if now_mono is None:
        now_mono = time.monotonic()
    if now_mono - prev_sent_mono >= _RADAR_CORE_POSITION_REFRESH_S:
        global _radar_core_position_forced_refresh
        _radar_core_position_forced_refresh += 1
        return True
    if abs(lat - prev_lat) >= _RADAR_CORE_POSITION_MIN_MOVE_DEG:
        return True
    if abs(lon - prev_lon) >= _RADAR_CORE_POSITION_MIN_MOVE_DEG:
        return True
    if (alt_ft is None) != (prev_alt is None):
        return True
    if alt_ft is not None and abs(alt_ft - prev_alt) >= _RADAR_CORE_POSITION_ALT_DELTA_FT:
        return True
    _radar_core_position_skipped += 1
    return False


_locate_service = None  # places aircraft without ADS-B while its switch in Settings is on


def _position_basis(meta: dict) -> tuple:
    return tuple(meta.get(k) for k in ("source", "time_basis", "clock", "epoch"))


def _publish_radar_positions(client, positions: list[dict], now: float, *, now_mono: float | None = None) -> None:
    global _radar_core_position_sent, _radar_core_position_seed_generation
    # Use one elapsed-time sample for every decision and admission in this
    # scan. Wall time remains the coordinate measurement/expiry domain.
    if now_mono is None:
        now_mono = time.monotonic()
    seed = client.position_seed_generation
    if seed != _radar_core_position_seed_generation:
        _radar_core_position_last_sent.clear()
        _radar_core_position_seed_generation = seed
    previously_sent = set(_radar_core_position_last_sent)
    available: set[str] = set()
    due = []
    for ac in positions:
        try:
            icao = str(ac["icao"])
            icao_int = int(icao, 16)
            if not 0 < icao_int <= 0xFFFFFF:
                continue
            meta = ac.get("radar_position")
            ts = float(ac.get("radar_position_ts", ac.get("last_pos_ts")) or 0)
            previous = _radar_core_position_last_sent.get(icao)
            should_send = _should_forward_radar_core_position(ac, now, now_mono=now_mono)
            if (meta is None or not ac.get("pos_confident") or not math.isfinite(ts)
                    or not 0 <= now - ts <= config.POS_FRESH_S):
                continue
            lat = float(ac["lat"])
            lon = float(ac["lon"])
            if not (-90 <= lat <= 90 and -180 <= lon <= 180):
                continue
            alt = ac.get("altitude")
            alt_ft = int(alt) if alt is not None else None
            available.add(icao)
            if should_send:
                # Successful monotonic admissions, not measurement times.
                # New/retried aircraft outrank refreshes; oldest eligible first.
                last_admission = previous[3] if previous is not None else -math.inf
                due.append((last_admission, icao, icao_int, lat, lon, alt_ft, ts, meta, ac.get("radar_position_wall_revision")))
        except (KeyError, TypeError, ValueError, OverflowError):
            continue

    # Publish lost authority first, including vanished positions. They should
    # not sit behind a scan full of ordinary refreshes.
    for icao in sorted(previously_sent - available):
        client.withdraw_position(int(icao, 16))
        _radar_core_position_last_sent.pop(icao, None)

    due.sort(key=lambda row: (row[0], row[1]))
    for _, icao, icao_int, lat, lon, alt_ft, ts, meta, wall_rev in due:
        if client.send_position_update(icao_int, lat, lon, alt_ft, ts,
                                       provenance={**meta, "expires_at": ts + config.POS_FRESH_S}):
            _radar_core_position_last_sent[icao] = (lat, lon, alt_ft, now_mono, _position_basis(meta), wall_rev)
            _radar_core_position_sent += 1


async def _radar_core_position_loop() -> None:
    """Forward fresh, source-labelled positions and current withdrawals."""
    while True:
        await asyncio.sleep(_RADAR_CORE_POSITION_INTERVAL_S)
        if _radar_core_client is None:
            continue
        try:
            positions = state.get_positions_snapshot(for_radar=True)
            locator = _locate_service.locator if _locate_service is not None else None
            if locator is not None:  # it keeps a few aircraft from the worker, to check itself on
                try:
                    positions = locator.add_positions(positions)
                except Exception:  # the radars do without the locator
                    log.exception("Aircraft locator could not take positions")
            _publish_radar_positions(_radar_core_client, positions, time.time(), now_mono=time.monotonic())
        except Exception:
            log.exception("_radar_core_position_loop: unhandled error — continuing")


async def _hires_writer() -> None:
    """Record aircraft positions to the in-memory hires buffer every 10 seconds.
    Applies the same ghost filter and value guards as the DB coverage writer."""
    import time as _time
    while True:
        await asyncio.sleep(hires_buffer.HIRES_INTERVAL_S)
        if config.RECEIVER_LAT is None or config.RECEIVER_LON is None:
            continue
        snapshot = await asyncio.to_thread(state.get_snapshot)
        now_ts = int(_time.time())
        samples = [
            (now_ts, ac["icao"],
             ac["bearing_deg"], ac["range_nm"],
             # Same altitude policy as the database coverage writer
             _coverage_altitude(ac),
             ac.get("military", False), ac.get("interesting", False),
             ac.get("type_code"), ac.get("type_category"), ac.get("operator"),
             _coverage_is_mlat(ac))
            for ac in snapshot.get("aircraft", [])
            if (ac.get("bearing_deg") is not None
                and ac.get("range_nm") is not None
                and (ac.get("range_nm") or 0) > 0
                and _ghost_credible(ac))
        ]
        hires_buffer.record(samples)


async def _save_wind() -> None:
    unsaved = wind.recorder.unsaved
    while unsaved and await _db_step("wind", stats_db.save_wind, *unsaved[0]):
        unsaved.popleft()


async def _save_freshness() -> None:
    if config.INGEST_MODE != "readsb":  # of its aircraft only the places are timed: none would ever be complete
        await _db_step("freshness", freshness.sampler.save, stats_db.write_freshness)


async def _freshness_loop() -> None:
    """See every few seconds how old each aircraft's values are (freshness.py)."""
    while True:
        # On the clock's own tens of seconds, so that every minute has the same number of samples.
        await asyncio.sleep(freshness.SAMPLE_S - time.time() % freshness.SAMPLE_S)
        try:
            now, mono = time.time(), time.monotonic()
            freshness.sampler.add(await asyncio.to_thread(state.freshness_values, now, mono), now, mono)
        except Exception:
            log.exception("Freshness: this round failed, going on with the next")


async def _wind_loop() -> None:
    """Collect what the aircraft say about the wind, and save each half hour when it is over (wind.py)."""
    recorder, tried = wind.recorder, 0.0
    while True:
        await asyncio.sleep(wind.SAMPLE_S)
        receiver = config.RECEIVER_LAT, config.RECEIVER_LON
        if None in receiver:
            continue
        try:
            model = recorder.model or await asyncio.to_thread(stats_db.load_wind_model)
            if model is None or model.moved(receiver):
                await asyncio.to_thread(stats_db.clear_wind_model)
                recorder.start(None, receiver)
            elif recorder.model is None:
                recorder.start(model, receiver)
            over = await asyncio.to_thread(recorder.collect, state, time.time())
            if over or time.monotonic() - tried >= 60:
                tried = time.monotonic()
                await _save_wind()
        except Exception:
            log.exception("Wind: this round failed, going on with the next")


async def _save_gps() -> None:
    await _to_its_end(_save_gps_changes())


async def _save_gps_changes() -> None:
    watch = gps_watch.watch
    drops, hours = watch.changed, watch.hours
    if not drops and not hours:
        return
    watch.changed, watch.hours = {}, {}
    if not await _db_step("gps", stats_db.save_gps, [gps_record.row(d) for d in drops.values()],
                          [(ts, *n) for ts, n in hours.items()]):
        watch.changed, watch.hours = drops, hours


async def _gps_loop() -> None:
    """Once a minute, look for aircraft that lost their GPS (gps_watch.py)."""
    resumed, due = False, time.monotonic()
    while True:
        # By the clock, so that slow saves do not add up; after a long hold-up from now on.
        due = max(due + gps_watch.SAMPLE_S, time.monotonic())
        await asyncio.sleep(due - time.monotonic())
        try:
            values = await asyncio.to_thread(state.gps_values)
            now = time.time()
            if not resumed:
                gps_watch.watch.resume(*await asyncio.to_thread(stats_db.load_gps, now), now)
                resumed = True
            gps_watch.watch.step(now, values)
            await _save_gps()
        except Exception:
            log.exception("GPS: this round failed, going on with the next")


def _apply_memory_policy(level: str) -> None:
    policy = memory_policy.get_policy()
    # The limit in Settings holds until memory is short; the shorter of the two then.
    hires_age = config.HIRES_MAX_AGE_S if level == "normal" else min(config.HIRES_MAX_AGE_S, policy["hires_max_age_s"])
    hires_buffer.set_policy(hires_age, policy["hires_interval_s"])
    hires_buffer.prune_now()
    new_timeout = config.AIRCRAFT_TIMEOUT // 2 if policy["halve_timeout"] else config.AIRCRAFT_TIMEOUT
    state.set_timeout(new_timeout)
    log.info(
        "memory_policy applied: level=%s hires_age=%ds hires_interval=%ds "
        "snapshot=%s aircraft_timeout=%ds",
        level, hires_age, policy["hires_interval_s"],
        policy["snapshot_mode"], new_timeout,
    )


async def _memory_guard() -> None:
    """Poll memory pressure every 10 s and apply policy to consumers.

    On level escalation (worsening): immediately shrinks hires_buffer
    retention and forces a prune, halves aircraft timeout if High/Critical.
    On de-escalation (improving): restores defaults after sustained readings
    (handled inside memory_policy.check() via hysteresis counter).
    """
    prev_level = memory_policy.check()
    _apply_memory_policy(prev_level)
    while True:
        await asyncio.sleep(10)
        new_level = memory_policy.check()
        if new_level == prev_level:
            continue
        prev_level = new_level
        _apply_memory_policy(new_level)


# ---------------------------------------------------------------------------
# App lifespan
# ---------------------------------------------------------------------------

async def _seed_startup_state() -> None:
    """Run DB rollups and seed in-memory state from the database at startup."""
    await asyncio.to_thread(enrichment.db.load_or_download)
    # A day that cannot be rolled up is logged and tried again later; it must not stop the start.
    await _db_step("rollup", stats_db.rollup_missed_days)
    await asyncio.to_thread(stats_db.prune)
    await asyncio.to_thread(stats_db.backfill_daily_coverage)
    await asyncio.to_thread(stats_db.backfill_us_mil_years)

    recovered = await asyncio.to_thread(stats_db.recover_open_visits)
    if recovered:
        log.warning("The dashboard was cut off last time: %d visit(s) under way recovered", recovered)
    # Merge visits split by the previous restart before serving any data.
    # Reset the housekeeping timer so the daily task doesn't duplicate this run.
    global _visit_merge_last_ts
    merged = await asyncio.to_thread(stats_db.merge_short_visits)
    _visit_merge_last_ts = time.time()
    if merged:
        log.info("Startup visit merge: consolidated %d split visit(s)", merged)

    # Seed today's unique-aircraft sets from DB so counts survive restarts
    today = utc_today().isoformat()
    today_data = await asyncio.to_thread(stats_db.query_today_icaos, today)
    state.init_today(today_data["all"], today_data["military"])

    # Seed sighting counts so live aircraft correctly reflect DB state.
    # Only load aircraft seen in the last 90 days — avoids pulling the full
    # registry into RAM on mature installs with years of history.
    sighting_counts = await asyncio.to_thread(stats_db.query_sighting_counts_recent, 90)
    state.seed_sighting_counts(sighting_counts)
    log.info("Seeded sighting counts for %d aircraft (last 90 days)", len(sighting_counts))

    # Queue aircraft with missing enrichment fields for hexdb re-lookup
    needs_enrichment = await asyncio.to_thread(stats_db.query_needs_enrichment, 500)
    state.seed_hexdb_queue(needs_enrichment)
    log.info("Queued %d aircraft for re-enrichment", len(needs_enrichment))

    await _mark_foreign_military()
    await asyncio.to_thread(stats_db.fix_emitter_categories, enrichment.db.get_type_info)
    await asyncio.to_thread(stats_db.fix_registration_countries, lambda icao, registration: (
        country_from_registration(registration) or enrichment.db.get_country_by_icao(icao)))


async def _mark_foreign_military() -> None:
    # Correct country/foreign_military for all military aircraft using ICAO block.
    # Repairs entries written before the registration-prefix bug was fixed.
    mil_icaos = await asyncio.to_thread(stats_db.query_military_icaos)
    corrections = {
        icao: enrichment.db.get_country_by_icao(icao)
        for icao in mil_icaos
        if enrichment.db.get_country_by_icao(icao)
    }
    await asyncio.to_thread(stats_db.fix_military_countries, corrections, config.HOME_COUNTRY)


@dataclass(frozen=True, slots=True)
class _QueueStopResult:
    stopped: bool
    discarded: int = 0


@dataclass(frozen=True, slots=True)
class _IngestionStopResult:
    decoder: _QueueStopResult
    radar: _QueueStopResult

    @property
    def quiescent(self) -> bool:
        return self.decoder.stopped and self.radar.stopped


def _discard_queue_backlog(inbox, sentinel, on_discard, *, keep_sentinel: bool) -> int:
    """Atomically discard queued work; retain a stop marker only for a live worker."""
    with inbox.mutex:
        previous_depth = inbox._qsize()
        discarded = []
        for _ in range(previous_depth):
            item = inbox._get()
            if item is not sentinel:
                discarded.append(item)
        if keep_sentinel:
            inbox._put(sentinel)
            inbox.not_empty.notify()
        inbox.unfinished_tasks += int(keep_sentinel) - previous_depth
        if not inbox.unfinished_tasks:
            inbox.all_tasks_done.notify_all()
        inbox.not_full.notify_all()
    if on_discard is not None:
        for item in discarded:
            on_discard(item)
    return len(discarded)


def _stop_queue_worker(thread, inbox, sentinel, timeout=2.0, *, on_discard=None) -> _QueueStopResult:
    """Drain in FIFO order if possible; abort queued work once the deadline expires."""
    if thread is None:
        discarded = _discard_queue_backlog(inbox, sentinel, on_discard, keep_sentinel=False)
        return _QueueStopResult(stopped=True, discarded=discarded)
    deadline = time.monotonic() + timeout
    discarded = 0
    if thread.is_alive():
        try:
            inbox.put(sentinel, timeout=timeout)
        except queue.Full:
            discarded += _discard_queue_backlog(inbox, sentinel, on_discard, keep_sentinel=True)
        thread.join(timeout=max(0.0, deadline - time.monotonic()))
    stopped = not thread.is_alive()
    # A marker fitting in a partially full queue doesn't prove it drained.
    # An unexpectedly dead worker can likewise leave orphaned items.
    discarded += _discard_queue_backlog(inbox, sentinel, on_discard, keep_sentinel=not stopped)
    if discarded:
        log.error("Shutdown: %s discarded %d queued items", thread.name, discarded)
    if not stopped:
        log.error("Shutdown: %s still running at deadline; in-flight work is not accounted as a queue drop",
                  thread.name)
    return _QueueStopResult(stopped=stopped, discarded=discarded)


def _stop_ingestion() -> _IngestionStopResult:
    global _radar_input_closed, _decoder_shutdown_drops
    resume_decoder_for_shutdown()
    decoder = _stop_queue_worker(_decoder_thread, _msg_queue, _DECODE_SENTINEL, _QUEUE_SHUTDOWN_TIMEOUT_S)
    _decoder_shutdown_drops += decoder.discarded
    # A decoder recovering after its deadline must never enqueue behind the sentinel.
    with _radar_input_lock:
        _radar_input_closed = True
    radar = _stop_queue_worker(_radar_thread, _radar_queue, _RADAR_SENTINEL, _QUEUE_SHUTDOWN_TIMEOUT_S,
                               on_discard=_discard_radar_on_shutdown)
    if _radar_core_client is not None:
        _radar_core_client.stop()
    if _radar_core_worker is not None:
        _radar_core_worker.stop()
    return _IngestionStopResult(decoder, radar)


async def _graceful_shutdown(bg_tasks: list) -> None:
    """Cancel producers and persist final state only if ingestion is quiescent."""
    log.info("Shutdown: cancelling background tasks…")
    event_recorder.stop_collecting()
    for t in bg_tasks:
        t.cancel()
    await asyncio.gather(*bg_tasks, return_exceptions=True)
    await _save_gps()

    stopped = await asyncio.to_thread(_stop_ingestion)
    if not stopped.quiescent:
        log.error(
            "Shutdown incomplete (decoder_stopped=%s, radar_stopped=%s, "
            "decoder_queued_discarded=%d, radar_queued_discarded=%d); "
            "skipping final live-state persistence",
            stopped.decoder.stopped, stopped.radar.stopped,
            stopped.decoder.discarded, stopped.radar.discarded,
        )
        # May finish writes from already collected, detached event records.
        # Do not drain or snapshot the live state, even if the worker later
        # recovers during cleanup.
        await event_recorder.shutdown(drain_state=False)
        return

    await event_recorder.shutdown()

    if config.COMMB_DIAGNOSTICS:
        await _db_step("commb", stats_db.commb.flush, state.receiver.commb, True)

    freshness.sampler.close()
    await _save_freshness()

    final_snapshot = None
    try:
        final_snapshot = await asyncio.to_thread(_snapshot_to_save)  # closing the visits empties the live state
    except Exception:
        log.exception("Shutdown: final snapshot failed")

    log.info("Shutdown: closing in-progress visits…")
    try:
        await _close_expired_visits(state.drain_all())
        await _save_open_visits()
    except Exception:
        log.exception("Shutdown: visit close-out failed")

    log.info("Shutdown: flushing state to disk…")
    try:
        if final_snapshot is not None:
            await asyncio.to_thread(stats_db.write_minute, final_snapshot)
        await asyncio.to_thread(_write_receiver_minutes)
        # write_minute() may not flush the registry buffer if the interval hasn't
        # elapsed — force a final flush so no aircraft data is lost on clean shutdown.
        await asyncio.to_thread(stats_db.flush_registry_now)
        await _save_locate_checks()
    except Exception:
        log.exception("Shutdown: final DB write failed")

    try:
        await asyncio.to_thread(wind.recorder.finish)
        await _save_wind()
    except Exception:
        log.exception("Shutdown: final write of the wind failed")

    # Until 15 Dec 2026 every code's model was written here; a code's row is now written when changed.

    try:
        await asyncio.to_thread(radar_tracks.save, stats_db.save_radar_tracks)
    except Exception:
        log.exception("Shutdown: final write of the list of radars failed")

    try:
        enrichment.db.flush_hexdb_cache_if_dirty()
    except Exception:
        log.exception("Shutdown: hexdb cache flush failed")

    # Checkpoint the WAL so next startup opens a clean DB without recovery.
    try:
        with stats_db._connect() as conn:
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        log.info("Shutdown: WAL checkpoint complete")
    except Exception:
        log.exception("Shutdown: WAL checkpoint failed")


def _refresh_radar_places(now: float | None = None) -> None:
    """Take each radar's place from the estimates the last save worked out."""
    _log_pulse_changes(radar_tracks.use_centres(stats_db.radar_estimated_positions(), now))


_PULSE_PLACES_EVERY_S = 600  # a radar's block of pulses takes half an hour or more
_pulse_places_read: tuple[float, tuple | None] | None = None  # when (monotonic), and for which receiver position


def _refresh_pulse_places() -> None:
    """Take where the radars' pulses put them, every ten minutes and when the receiver location changes."""
    global _pulse_places_read

    def entered() -> tuple[float, float] | None:
        placed = config.RECEIVER_LAT is not None and config.RECEIVER_LON is not None
        return (config.RECEIVER_LAT, config.RECEIVER_LON) if placed else None
    receiver = entered()
    now = time.monotonic()
    read, before = _pulse_places_read or (-math.inf, receiver)
    if receiver == before and now - read < _PULSE_PLACES_EVERY_S:
        return
    places = stats_db.radar_pulse_places(receiver) if receiver else {}
    shared = {}
    if receiver and config.RECORD_PAIR_PLACES:
        try:
            shared = stats_db.radar_pair_places(receiver)
        except Exception:                # it must not keep the places by sequence from being read
            log.exception("The places by shared pulses could not be worked out")
            shared = None if receiver == before else {}
    with radar_api.pulse_places_lock:  # Settings must not turn the switch between reading and using it
        in_use = stats_db.get_pulse_places_enabled()
        if entered() != receiver:
            return                       # moved meanwhile: these are for the old position; the next round reads anew
        changes = radar_tracks.use_pulse_places(
            places, in_use, receiver_moved=receiver != before, shared=shared)
    _pulse_places_read = now, receiver
    _log_pulse_changes(changes)


def _log_pulse_changes(changes: list[dict]) -> None:
    for c in changes:
        log.info("Radar: radar %s code %s is placed by its %s now, %.2f km from before",
                 c["radar"], c["iid"], {"sequence": "pulses", "shared": "shared pulses"}.get(c["by"], "fits"), c["km"])


async def _load_radars() -> None:
    """Read the saved radars. If that fails no fits are taken, and the radar loop tries again."""
    try:
        radar_tracks.load(await asyncio.to_thread(stats_db.load_radar_tracks))
    except Exception:
        radar_tracks.hold()
        log.exception("Radar: failed to load the list of radars; trying again in a minute")
        return
    try:
        await asyncio.to_thread(_refresh_radar_places)
    except Exception:
        log.exception("Radar: failed to load the radars' places; using their recent fits until the next save")
    try:
        await asyncio.to_thread(_refresh_pulse_places)
    except Exception:
        log.exception("Radar: failed to place the radars by their pulses; trying again in a minute")
    try:
        await _adopt_code_pins()
    except Exception:
        log.exception("Radar: failed to move code pins to radars; code pins stay as they are")


async def _radar_loop() -> None:
    """Background task: every 60 s save the radar list, send changed radar lists to the worker,
    refresh the codes' pin copies and record the radar history.

    Until 15 Dec 2026 (stage 4b-4d) it also re-estimated each code's rotation model every 30 s,
    wrote every code's model to the DB and sent changed beam origins (IID_FIT_ORIGIN).
    """
    while True:
        await asyncio.sleep(60)
        queue_backlog = _msg_queue.qsize()
        if queue_backlog >= _BACKGROUND_QUEUE_BACKLOG_SKIP:
            _radar_loop_timings.append({
                "ts_s": time.time(),
                "flush_ms": 0.0,
                "msg_queue_depth": queue_backlog,
                "skipped_for_backlog": True,
            })
            continue
        if radar_tracks.held:
            await _load_radars()
            if radar_tracks.held:
                continue
        try:
            merges = radar_tracks.merge_splits(time.time())
            radar_history.merged(merges)
            for m in merges:
                log.info("Radar: radar %s code %s merged into radar %s (%s, %.1f km apart)",
                         m["gone"], m["iid"], m["kept"], m["how"], m["km"])
        except Exception:
            log.exception("Radar: joining split radars failed")
        try:
            changes = radar_tracks.follow_code_changes(time.time())
            radar_history.code_changed(changes)
            for c in changes:
                log.info("Radar: radar %s changed code %s -> %s (took over radar %s, %.1f km apart)",
                         c["radar"], c["from_iid"], c["iid"], c["gone"], c["km"])
        except Exception:
            log.exception("Radar: following code changes failed")
        try:
            for c in radar_tracks.watch_copies(time.time()):
                log.info("Radar: radar %s code %s is a copy of radar %s code %s by its beam (%s of %s samples, %.1f km apart)",
                         c["radar"], c["iid"], c["source"], c["source_iid"], c["agree"], c["samples"], c["km"])
        except Exception:
            log.exception("Radar: looking for copies by beam failed")
        t_flush = time.perf_counter()
        try:
            await asyncio.to_thread(radar_tracks.save, stats_db.save_radar_tracks)
        except Exception:
            log.exception("Radar: saving the list of radars failed")
        try:
            await asyncio.to_thread(_refresh_radar_places, time.time())
        except Exception:
            log.exception("Radar: updating the radars' places failed")
        try:
            await asyncio.to_thread(_refresh_pulse_places)
        except Exception:
            log.exception("Radar: placing the radars by their pulses failed")
        flush_ms = (time.perf_counter() - t_flush) * 1000
        if _radar_core_client is not None:
            try:
                for key, radars in radar_lists.changed().items():
                    _radar_core_client.send_config_update(key, radars)
                    log.info("Radar: radar list %s -> %d radars", key, len((radars or {}).get("radars", [])))
            except Exception:
                log.exception("Radar: sending radar lists failed")
        try:
            await asyncio.to_thread(_refresh_code_pins)
        except Exception:
            log.exception("Radar: refreshing code pins failed")
        try:
            # After the save, so new radars have their ids.
            overview = await asyncio.to_thread(radar_tracks.overview)
            radar_timing.prune({row["id"] for row in overview if row["id"] is not None})
            events = radar_history.observe(overview, time.time())
            await asyncio.to_thread(stats_db.insert_radar_events, events)
            radar_history.saved(len(events))
            for event in events:
                log.info("Radar history: %s radar %s code %s %s", event["kind"], event["radar_id"], event["iid"], event["detail"])
        except Exception:
            log.exception("Radar: recording the radar history failed")
        _radar_loop_timings.append({
            "ts_s": time.time(),
            "flush_ms": round(flush_ms, 2),
            "msg_queue_depth": _msg_queue.qsize(),
            "skipped_for_backlog": False,
        })


async def _backfill_receiver_history() -> None:
    """Build historical receiver summaries in separate day-sized transactions."""
    await asyncio.sleep(1)
    while True:
        try:
            changed = (await asyncio.to_thread(stats_db.backfill_receiver_history_day)
                       or await asyncio.to_thread(stats_db.prepare_coverage_day))
        except Exception:
            log.exception("Receiver history backfill failed")
            changed = False
        await asyncio.sleep(15 if changed else 300)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _db_writer_task
    stop_background_logging = background_logging.start()
    memory_cleanup.hold_off()
    # First, as all that follows uses the settings.
    await asyncio.to_thread(settings_store.load, stats_db)
    _apply_memory_policy("normal")
    hires_buffer.set_max_points(config.HIRES_MAX_POINTS)
    try:
        await asyncio.to_thread(receiver_location.load)
    except Exception:
        log.exception("The saved receiver location could not be read; running without it")
    startup_phase.report("Loading saved data")
    await _seed_startup_state()
    await event_recorder.restore()

    # Load persisted models on startup
    try:
        code_models.load(await asyncio.to_thread(stats_db.load_radar_iids))
    except Exception:
        log.exception("Radar: failed to load persisted IID models")
    try:
        mlat_delays.restore(await asyncio.to_thread(stats_db.load_mlat_delays))
    except Exception:
        log.exception("The MLAT networks' delays could not be read; they are learned again")
    await _load_radars()

    _bg_tasks: list[asyncio.Task] = []
    def _bg(coro):
        t = asyncio.create_task(coro)
        _bg_tasks.append(t)
        return t

    global _locate_service
    from radar.locate_service import LocateService
    _locate_service = app.state.locate_service = radar_api._locate_service = LocateService(
        state, has_worker=_radar_core_client is not None, radars=radar_tracks.radar_lists)
    try:
        await asyncio.to_thread(_locate_service.load)
    except Exception:
        log.exception("Aircraft location did not start")

    # The dashboard runs without radar if the worker will not start: the
    # supervisor keeps trying, the client keeps reconnecting and resends its
    # settings on connecting, and the radar page says why radar is off.
    worker_ready = True
    if _radar_core_worker is not None:
        if config.RADAR_CORE_MANAGED:
            await asyncio.to_thread(rebuild_if_old, config.RADAR_CORE_BINARY)
        worker_ready = _radar_core_worker.start()
        if not worker_ready:
            log.error(
                "radar-core did not start; running without radar and retrying: %s",
                _radar_core_worker.stats().get("last_error") or "unknown startup failure",
            )
        _radar_core_worker.start_supervisor()
    if _radar_core_client is not None:
        _radar_core_client.start()
        if worker_ready and not _radar_core_client.wait_until_connected(config.RADAR_CORE_STARTUP_TIMEOUT_S):
            log.error(
                "radar-core client did not connect to %r within %.1fs; running without radar until it does",
                config.RADAR_CORE_SOCKET, config.RADAR_CORE_STARTUP_TIMEOUT_S,
            )

    global _decoder_thread, _radar_thread
    if config.REPLY_CONFLICT_MONITOR and config.INGEST_MODE != "readsb" and state.receiver.native:
        from live_reply_monitor import LiveReplyMonitor
        monitor = LiveReplyMonitor()
        monitor.start()
        state.reply_monitor = monitor
    if config.INGEST_MODE == "beast":
        # Default: decode raw Beast TCP stream in Python
        _radar_thread = _start_radar_processor()
        _decoder_thread = _start_msg_processor()
        await _connect_feeds()
    elif config.INGEST_MODE == "readsb":
        # Pure readsb mode: no Beast connection, no decode thread
        log.info("Ingest mode: readsb JSON (no Beast TCP)")
        _bg(readsb_ingest.readsb_poller(state))
    elif config.INGEST_MODE == "hybrid":
        # Hybrid: readsb JSON for positions/EHS + Beast TCP for ACAS, DF counts,
        # and per-source MLAT attribution.  Beast CPR position updates are suppressed
        # in aircraft_state so readsb JSON remains authoritative for position.
        log.info("Ingest mode: hybrid (readsb JSON + Beast TCP for ACAS/MLAT)")
        _bg(readsb_ingest.readsb_poller(state))
        _radar_thread = _start_radar_processor()
        _decoder_thread = _start_msg_processor()
        await _connect_feeds()
    else:
        raise ValueError(f"Unknown INGEST_MODE: {config.INGEST_MODE!r} (expected beast/readsb/hybrid)")
    if config.READSB_STATS_ENABLED:
        _bg(readsb_stats.readsb_stats_poller())
    _bg(updates.daily_check())
    _bg(mode_ac_api.supervise())
    _bg(_housekeeping_loop())
    _bg(memory_cleanup.nightly())
    _bg(memory_cleanup.give_back())
    _bg(_notify_cast_loop())
    _bg(_broadcast_loop())
    _db_writer_task = _bg(_db_writer())
    event_recorder.start()
    _bg(_backfill_receiver_history())
    _bg(_db_update_checker())
    _bg(_prewarm_heatmap_options())
    _bg(_hexdb_cache_flusher())
    _bg(_adsbx_task())
    _bg(_hexdb_task())
    _bg(_backup_runner())  # runs nightly; path resolved from DB/env at runtime
    _bg(_hires_writer())
    if config.INGEST_MODE == "beast":
        _bg(_wind_loop())
        _bg(_gps_loop())
        _bg(_freshness_loop())
    if config.MEMORY_POLICY_ENABLED:
        _bg(_memory_guard())
    _bg(_route_enricher())
    if config.RECEIVER_LAT is not None and config.RECEIVER_LON is not None:
        async def _terrain_prewarm():
            await asyncio.to_thread(terrain_prewarm, config.RECEIVER_LAT, config.RECEIVER_LON)
        _bg(_terrain_prewarm())
    _bg(run_position_quality_checker(position_quality_module._checker))
    _bg(health_module.loop_lag_sampler())
    _start_stall_watchdog()
    _bg(_radar_loop())
    if _radar_core_client is not None:
        _bg(_radar_core_position_loop())
    health_module.register_context(_msg_queue, _clients, radar_state=code_models)

    def _runtime_stats_payload() -> dict:
        radar_state_stats = code_models.memory_stats()
        return {
            "ws_clients":        len(_clients),
            "db_writer": _db_writer_health.as_dict(
                _db_writer_task is not None and not _db_writer_task.done()),
            # route_enrichment_queue: async HTTP lookup queue for adsbdb.com route data.
            # This is NOT the live radar/WebSocket delivery path — drops here mean some
            # visit records won't get origin/dest airports, not that live UI is degraded.
            "route_enrichment_queue_size":  len(_route_queue),
            "route_enrichment_queue_drops": _route_queue_drops,
            # Live WebSocket delivery metrics — use these to judge coalescing/delivery health.
            "ws_main_frame_drops":   _ws_main_frame_drops,
            "ws_sync_rebuilds":      _ws_sync_rebuilds,
            "ws_sync_emissions":     _ws_sync_emissions,
            "ws_live_emissions":     _ws_live_emissions,
            "ws_client_queue_depths": [q.qsize() for q in _clients.values()],
            "aircraft_state":    state.get_aux_dict_sizes(),
            "cast":              cast.get_cache_stats(),
            "track_store":       track_store.stats(),
            "radar_state":       radar_state_stats,
            "radar_core":        _radar_core_runtime_stats(radar_state_stats),
        }

    register_runtime_stats(_runtime_stats_payload)
    register_health(_health_payload)
    startup_phase.report("Started")
    log.info("ADS-B Dashboard backend started  (Beast: %s:%s)",
             config.BEAST_HOST, config.BEAST_PORT)

    yield

    # --- Graceful shutdown ---
    _stall_watchdog_stop.set()
    # Cancel background tasks first; the explicit final DB write inside
    # _graceful_shutdown handles persistence — no need for _db_writer to finish.
    try:
        await _graceful_shutdown([*_bg_tasks, *_feeds, *_change_tasks])
    finally:
        if state.reply_monitor is not None:
            await asyncio.to_thread(state.reply_monitor.stop)
            state.reply_monitor = None
        _locate_service.close()
        stop_background_logging()


def _receiver_moved(lat: float, lon: float) -> None:
    if _radar_core_client is not None:
        _radar_core_client.send_config_update("RECEIVER_LAT", lat)
        _radar_core_client.send_config_update("RECEIVER_LON", lon)
    if _locate_service is not None:
        _locate_service.receiver_moved()


def _docs_urls(debug_tools: bool) -> dict:
    """The API docs list every route, so they are served only with the developer tools."""
    return {} if debug_tools else {"docs_url": None, "redoc_url": None, "openapi_url": None}


app = FastAPI(title="ADS-B Dashboard", lifespan=lifespan, **_docs_urls(config.DEBUG_TOOLS))
tracks_module._track_store = track_store
app.include_router(tracks_router)
app.state.receiver_metrics = state.receiver
app.state.aircraft_state = state
app.include_router(history_router)
aircraft_router._state = state  # type: ignore[attr-defined]
app.include_router(aircraft_router)
mlat_module._state = state
app.include_router(mlat_router)
app.include_router(fleet_router)
app.include_router(coverage_router)
app.include_router(wind_router)
app.include_router(commb_api.make_router(stats_db.commb, state.receiver.commb))
app.include_router(gps_router)
app.include_router(terrain_router)
app.include_router(acas_router)
app.include_router(squawks_router)
app.add_api_route("/api/events/health", event_recorder.health, methods=["GET"])
app.add_api_route("/api/events/summary", event_recorder.summary, methods=["GET"])
app.include_router(status_router)
app.include_router(notify_settings_router)
app.include_router(cast_router)
settings_api.on_change = _settings_changed
app.include_router(settings_api.router)
updates.radar_connected = lambda: _radar_core_client is not None and _radar_core_client.is_connected()
app.include_router(updates.router)
receiver_location.on_change = _receiver_moved
app.include_router(receiver_location.router)
position_quality_module._state = state
position_quality_module._checker = PositionQualityChecker(state)
if config.DEBUG_TOOLS:
    app.include_router(debug_router)
    app.include_router(position_quality_router)
    log.warning("Developer tools are on (DEBUG_TOOLS): anyone who can open the dashboard can use them")
app.include_router(health_router)
timing_router._state = state  # type: ignore[attr-defined]
app.include_router(timing_router)
radar_api._state = code_models  # type: ignore[attr-defined]
radar_api._tracks = radar_tracks
radar_api._radar_timing = radar_timing
radar_api._on_pins_changed = _refresh_code_pins
radar_api._code_activity = code_activity
if _radar_core_client is not None:
    radar_api._fit_schedule_notify = _radar_core_client.send_config_update
radar_api._search_status = search_status
radar_api.register_radar_core_stats_provider(
    lambda: _radar_core_runtime_stats()
)
app.include_router(mode_ac_api.router)
app.include_router(radar_api.router)
app.include_router(locate_router)

# There is no login: the dashboard is for a home network, not the internet (see INSTALL.md).
# Changes asked for by other websites are refused.
app.add_middleware(RefuseForeignWrites, allowed=config.CORS_ORIGINS)
app.add_middleware(
    CORSMiddleware,
    allow_origins=config.CORS_ORIGINS,
    allow_methods=["GET", "POST", "PUT", "DELETE"],
    allow_headers=["*"],
    expose_headers=["X-History-Warming"],
)


@app.middleware("http")
async def _request_timing_middleware(request, call_next):
    global _http_inflight_requests
    start = time.perf_counter()
    wall_start = time.time()
    _http_inflight_requests += 1
    req_id = f"{int(wall_start * 1000)}-{_http_inflight_requests}"
    log.debug("http_start id=%s method=%s path=%s inflight=%d", req_id, request.method, request.url.path, _http_inflight_requests)
    status_code = 500
    error = None
    try:
        response = await call_next(request)
        status_code = int(getattr(response, "status_code", 200))
        return response
    except Exception as exc:
        error = exc.__class__.__name__
        raise
    finally:
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        loop_lag_ms = float(getattr(health_module, "_loop_lag_ms", 0.0) or 0.0)
        _http_request_timings.append({
            "ts": wall_start,
            "path": request.url.path,
            "method": request.method,
            "status": status_code,
            "elapsed_ms": round(elapsed_ms, 3),
            "loop_lag_ms": round(loop_lag_ms, 3),
            "inflight_after": _http_inflight_requests - 1,
            "error": error,
        })
        if elapsed_ms >= 500.0 or error is not None:
            log.warning(
                "http_end id=%s method=%s path=%s status=%s elapsed_ms=%.3f inflight_after=%d error=%s",
                req_id,
                request.method,
                request.url.path,
                status_code,
                elapsed_ms,
                _http_inflight_requests - 1,
                error or "none",
            )
        _http_inflight_requests = max(0, _http_inflight_requests - 1)


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

_WS_FIRST_SEND_TIMEOUT_S = max(10.0, config.WS_SEND_TIMEOUT_S)  # the whole list, on a connection just opened


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket) -> None:
    await ws.accept()
    send_queue: asyncio.Queue = asyncio.Queue(maxsize=2)
    _clients[ws] = send_queue
    log.debug("WebSocket client connected  (total: %d)", len(_clients))

    async def _sender() -> None:
        """Drain the per-client send queue; runs independently of _push_updates."""
        while True:
            payload = await send_queue.get()
            if payload is None:
                return
            await asyncio.wait_for(
                ws.send_text(payload), timeout=config.WS_SEND_TIMEOUT_S
            )

    sender_task: asyncio.Task | None = None
    receive_task: asyncio.Task | None = None
    try:
        # Send the current snapshot immediately on connect. Updates queue until it has gone,
        # so none can arrive before it and be undone by it.
        first = await asyncio.to_thread(lambda: _json_dumps(state.get_snapshot()))
        await asyncio.wait_for(ws.send_text(first), timeout=_WS_FIRST_SEND_TIMEOUT_S)
        sender_task = asyncio.create_task(_sender())
        # Receive loop — keeps the connection alive; client messages are ignored
        while True:
            if receive_task is None:
                receive_task = asyncio.create_task(ws.receive_text())
            done, _ = await asyncio.wait(
                {sender_task, receive_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if sender_task in done:
                exc = sender_task.exception()
                if exc is not None:
                    raise exc
                break
            if receive_task in done:
                await receive_task
                receive_task = None
    except WebSocketDisconnect:
        pass
    except Exception as exc:
        log.debug("WebSocket error: %s", exc)
    finally:
        _clients.pop(ws, None)
        if receive_task is not None:
            receive_task.cancel()
            try:
                await receive_task
            except (asyncio.CancelledError, Exception):
                pass
        if sender_task is not None:
            sender_task.cancel()
            try:
                await sender_task
            except (asyncio.CancelledError, Exception):
                pass
        log.debug("WebSocket client disconnected (total: %d)", len(_clients))


_HF_DF_FAMILIES = {
    "ADS-B": frozenset({17}),
    "TIS-B": frozenset({18}),
    "All-Call": frozenset({11}),
    "Comm-B": frozenset({20, 21}),
    "Surveillance": frozenset({4, 5}),
    "ACAS": frozenset({0, 16}),
}


def _bucket_counts(now_us: int, window_us: int, bin_ms: int, events: list[tuple[int, int, int, float | None, int, str, float | None, float | None, int | None]]) -> list[int]:
    bin_us = max(1_000, int(bin_ms * 1000))
    bucket_count = max(1, (window_us + bin_us - 1) // bin_us)
    counts = [0] * bucket_count
    cutoff_us = max(0, now_us - window_us)
    for arrival_us, _df, _msg_len, _signal_dbfs, _source_class, _icao, _bearing_deg, _range_nm, _iid in events:
        idx = (arrival_us - cutoff_us) // bin_us
        if 0 <= idx < bucket_count:
            counts[idx] += 1
    return counts


def _build_df_family_bins(now_us: int, window_us: int, bin_ms: int, events: list[tuple[int, int, int, float | None, int, str, float | None, float | None, int | None]]) -> dict[str, list[int]]:
    bin_us = max(1_000, int(bin_ms * 1000))
    bucket_count = max(1, (window_us + bin_us - 1) // bin_us)
    cutoff_us = max(0, now_us - window_us)
    lanes = {name: [0] * bucket_count for name in _HF_DF_FAMILIES}
    other = [0] * bucket_count
    for arrival_us, df, _msg_len, _signal_dbfs, _source_class, _icao, _bearing_deg, _range_nm, _iid in events:
        idx = (arrival_us - cutoff_us) // bin_us
        if idx < 0 or idx >= bucket_count:
            continue
        family_name = next((name for name, dfs in _HF_DF_FAMILIES.items() if df in dfs), None)
        if family_name is None:
            other[idx] += 1
        else:
            lanes[family_name][idx] += 1
    if any(other):
        lanes["Other"] = other
    return lanes


def _build_highfreq_payload(window_s: float, burst_bin_ms: int, cadence_bin_ms: int, latency_window_s: float) -> dict:
    window_us = max(1_000_000, int(window_s * 1_000_000))
    now_us, events = state.get_recent_timing_window(window_us)
    return {
        "now_us": now_us,
        "window_s": window_s,
        "burst": {
            "bin_ms": burst_bin_ms,
            "counts": _bucket_counts(now_us, window_us, burst_bin_ms, events),
        },
        "cadence": {
            "bin_ms": cadence_bin_ms,
            "families": _build_df_family_bins(now_us, window_us, cadence_bin_ms, events),
        },
        "latency": _get_latency_waveforms(window_s=latency_window_s, bin_ms=250),
    }


@app.websocket("/ws/timing")
async def timing_websocket_endpoint(ws: WebSocket) -> None:
    """Dedicated timing-event stream for the receiver timing plot."""
    await ws.accept()
    try:
        timing_iid_filter = int(ws.query_params["iid"]) if "iid" in ws.query_params else None
    except (TypeError, ValueError):
        timing_iid_filter = None
    timing_df11_only = str(ws.query_params.get("df11_only", "")).lower() in {"1", "true", "yes"}
    message_field = ws.query_params.get("message_field") == "1"
    motion = ws.query_params.get("motion") == "1"
    epoch = ws.query_params.get("epoch") if message_field else None
    since_seq = 0
    if epoch:
        try:
            since_seq = max(0, int(ws.query_params.get("since_seq", "0")))
        except ValueError:
            pass
    last_heartbeat = 0.0
    try:
        while True:
            now = time.time()
            loop_t0 = time.perf_counter()
            if message_field:
                packet = message_field_batch(state, since_seq, epoch, _TIMING_WS_BATCH_LIMIT, motion=motion)
                events_raw = packet["events"]
                epoch, since_seq = packet["epoch"], packet["seq"]
            else:
                events_raw = state.get_timing_events(since_seq, limit=_TIMING_WS_BATCH_LIMIT)
                if events_raw:
                    since_seq = events_raw[-1][0]
                packet = {"now_us": state.get_timing_now_us()}
            raw_event_count = len(events_raw)
            if timing_df11_only or timing_iid_filter is not None:
                events_raw = [
                    event for event in events_raw
                    if (not timing_df11_only or event[2] == 11)
                    and (timing_iid_filter is None or event[9] == timing_iid_filter)
                ]
            if events_raw or now - last_heartbeat >= 1.0:
                eligible = len(events_raw)
                if eligible > _TIMING_WS_MAX_SENT_EVENTS:
                    stride = (eligible + _TIMING_WS_MAX_SENT_EVENTS - 1) // _TIMING_WS_MAX_SENT_EVENTS
                    events_raw = events_raw[::stride]
                    if message_field:
                        packet["sampled_out"] = eligible - len(events_raw)
                packet["events"] = events_raw
                await ws.send_text(_json_dumps(packet))
                last_heartbeat = now
            _timing_ws_timings.append({
                "ts_s": now,
                "elapsed_ms": round((time.perf_counter() - loop_t0) * 1000, 2),
                "event_count": len(events_raw),
                "raw_event_count": raw_event_count,
                "sent_event_count": len(events_raw) if events_raw else 0,
                "sent": bool(events_raw),
            })
            await asyncio.sleep(0.1)
    except WebSocketDisconnect:
        pass
    except Exception as exc:
        log.debug("Timing WebSocket error: %s", exc)


@app.websocket("/ws/highfreq")
async def highfreq_websocket_endpoint(ws: WebSocket) -> None:
    """Shared aggregate feed for high-frequency Timing-page panels."""
    await ws.accept()
    window_s = 5.0
    burst_bin_ms = 20
    cadence_bin_ms = 50
    latency_window_s = 30.0
    last_payload = None
    last_heartbeat = 0.0
    last_rebuild = 0.0
    try:
        while True:
            try:
                msg = await asyncio.wait_for(ws.receive_text(), timeout=0.2)
                try:
                    payload = json.loads(msg)
                    req_window_s = float(payload.get("window_s", window_s))
                    req_burst_bin_ms = int(payload.get("burst_bin_ms", burst_bin_ms))
                    req_cadence_bin_ms = int(payload.get("cadence_bin_ms", cadence_bin_ms))
                    req_latency_window_s = float(payload.get("latency_window_s", latency_window_s))
                    if 2 <= req_window_s <= 10:
                        window_s = req_window_s
                    if req_burst_bin_ms in (10, 20, 50):
                        burst_bin_ms = req_burst_bin_ms
                    if req_cadence_bin_ms in (20, 50):
                        cadence_bin_ms = req_cadence_bin_ms
                    if 10 <= req_latency_window_s <= 60:
                        latency_window_s = req_latency_window_s
                except Exception:
                    pass
            except asyncio.TimeoutError:
                pass

            now = time.time()
            payload = last_payload
            should_rebuild = payload is None or (now - last_rebuild) >= _AGGREGATE_REBUILD_INTERVAL_S
            if should_rebuild:
                payload = _build_highfreq_payload(window_s, burst_bin_ms, cadence_bin_ms, latency_window_s)
                last_rebuild = now
            if payload != last_payload:
                await ws.send_text(_json_dumps(payload))
                last_payload = payload
                last_heartbeat = now
            elif now - last_heartbeat >= 1.0:
                await ws.send_text(_json_dumps(payload))
                last_heartbeat = now
            await asyncio.sleep(0.1)
    except WebSocketDisconnect:
        pass
    except Exception as exc:
        log.debug("High-frequency WebSocket error: %s", exc)


@app.websocket("/ws/timing-page")
async def timing_page_websocket_endpoint(ws: WebSocket) -> None:
    """Multiplexed Timing-page stream carrying recent messages and interrogator lanes."""
    await ws.accept()
    timing_window_s = 5.0
    interrogator_window_s = 10.0
    since_seq = 0
    epoch = None
    last_interrogators = None
    last_heartbeat = 0.0
    last_interrogator_rebuild = 0.0
    try:
        while True:
            try:
                msg = await asyncio.wait_for(ws.receive_text(), timeout=0.2)
                try:
                    payload = json.loads(msg)
                    req_timing_window_s = float(payload.get("timing_window_s", timing_window_s))
                    req_interrogator_window_s = float(payload.get("interrogator_window_s", interrogator_window_s))
                    if 2 <= req_timing_window_s <= 10:
                        if req_timing_window_s > timing_window_s:
                            since_seq = 0
                        timing_window_s = req_timing_window_s
                    if 2 <= req_interrogator_window_s <= 60:
                        if req_interrogator_window_s != interrogator_window_s:
                            last_interrogator_rebuild = 0.0
                        interrogator_window_s = req_interrogator_window_s
                except Exception:
                    pass
            except asyncio.TimeoutError:
                pass

            now = time.time()
            timing_payload = build_timing_page_events(state, timing_window_s, since_seq, epoch)
            epoch_changed = epoch != timing_payload["epoch"]
            epoch = timing_payload["epoch"]
            since_seq = timing_payload["seq"]

            interrogator_payload = last_interrogators
            if epoch_changed or interrogator_payload is None or (now - last_interrogator_rebuild) >= _AGGREGATE_REBUILD_INTERVAL_S:
                interrogator_payload = build_interrogator_lanes(state, interrogator_window_s)
                last_interrogator_rebuild = now

            has_interrogator_change = interrogator_payload != last_interrogators
            if timing_payload["events"] or epoch_changed or has_interrogator_change or now - last_heartbeat >= 1.0:
                await ws.send_text(_json_dumps({
                    "type": "timing_page",
                    "timing": timing_payload,
                    "interrogators": interrogator_payload,
                }))
                last_interrogators = interrogator_payload
                last_heartbeat = now
            await asyncio.sleep(0.1)
    except WebSocketDisconnect:
        pass
    except Exception as exc:
        log.debug("Timing page WebSocket error: %s", exc)








@app.get("/api/settings/beast-control")
async def beast_control_status() -> dict:
    client = _receiver_client
    if settings_store.used_at_start("INGEST_MODE") == "readsb":
        status = "unavailable"
    elif not config.BEAST_CONTROL:
        status = "off"
    elif client is None or client.control.endpoint != (config.BEAST_HOST, config.BEAST_PORT):
        status = "pending"
    else:
        status = client.control.state
    return {"state": status, "generation": client.connections if client else _receiver_connections}


@app.get("/api/stats")
async def get_stats() -> dict:
    """HTTP fallback – returns the same snapshot the WebSocket streams."""
    return state.get_snapshot()


# ---------------------------------------------------------------------------
# Serve the built frontend (production)
# ---------------------------------------------------------------------------
try:
    app.mount("/", PageFiles(directory="../frontend/dist", html=True), name="static")
except RuntimeError:
    pass  # frontend not built yet – dev mode uses the Vite dev server

"""
radar_core/client.py — IPC client for radar-core.

Connects to the radar-core Unix socket and runs two tasks over one bidirectional
connection:
  - Sink: accepts (arrival_us, iid, icao_int, signal_dbfs) tuples from the
    existing Python radar path and sends them as RADAR_EVENT messages.
  - Receiver: reads BURST_FIRED, FRAME_READY, HEALTH, and SNAPSHOT_RESP.

Position updates use a coalescing map keyed by ICAO so that only the latest
position per aircraft is sent.  Pending positions are drained with priority
over radar events to ensure Go's position cache stays fresh even under heavy
event load.  This prevents stale_ref_position holdover that blocks refined
lock eligibility.

Usage (from main.py or tests):

    from radar_core.client import RadarCoreClient
    client = RadarCoreClient("/tmp/radar-core.sock")
    client.start()
    # ... in the radar event path:
    client.send_radar_event(arrival_us, iid, icao_int, signal_dbfs)
    # ... on shutdown:
    client.stop()
"""

from __future__ import annotations

import json
import logging
import queue
import socket
import threading
import time
from collections import Counter, deque
from pathlib import Path
from typing import Optional, Callable

import msgpack

from radar_core import protocol as P

log = logging.getLogger(__name__)

_SEND_QUEUE_MAX = 2000
_RECV_LOG_MAX = 10_000
_SNAPSHOT_INTERVAL_S = 5.0
_FULL_SNAPSHOT_SCOPE = "all"
_STATUS_SNAPSHOT_SCOPE = "status"
_PENDING_POSITIONS_MAX = 10_000
_POSITION_DRAIN_BATCH = 128
_RADAR_EVENT_BATCH_MAX = 64
_RADAR_EVENT_BATCH_WAIT_S = 0.005
_RAW_SHADOW_QUEUE_MAX_BATCHES = 1024
_RAW_SHADOW_BATCH_MAX_FRAMES = 256
_RAW_SHADOW_BATCH_WAIT_S = 0.02
_RAW_SHADOW_PRIMARY_QUEUE_SUPPRESS_DEPTH = 1500
_RAW_SHADOW_PRIMARY_SEND_AGE_SUPPRESS_MS = 5000.0
_RAW_SHADOW_PRIMARY_POLL_TIMEOUT_S = 0.05
_EVENT_DIAGNOSTIC_SAMPLE_MAX = 4096
_DROP_RECENT_SAMPLE_MAX = 2048
_DROP_TOP_N = 8
_SNAPSHOT_PENDING_MAX = 4096

_OUTBOUND_TYPE_LABELS = {
    P.MSG_BURST_FIRED: "BURST_FIRED",
    P.MSG_BURST_FIRED_BATCH: "BURST_FIRED_BATCH",
    P.MSG_FRAME_READY: "FRAME_READY",
    P.MSG_IID_STATE: "IID_STATE",
    P.MSG_SNAPSHOT_RESP: "SNAPSHOT_RESP",
    P.MSG_HEALTH: "HEALTH",
    P.MSG_FM_FRAME_RESULT: "FM_FRAME_RESULT",
    P.MSG_FM_STATE: "FM_STATE",
}


def _percentile_summary(values: list[float]) -> dict[str, float]:
    if not values:
        return {"p50": 0.0, "p95": 0.0, "max": 0.0}
    ordered = sorted(values)
    n = len(ordered)
    return {
        "p50": round(ordered[min(n - 1, int(n * 0.50))], 3),
        "p95": round(ordered[min(n - 1, int(n * 0.95))], 3),
        "max": round(ordered[-1], 3),
    }


def _int_percentile_summary(values: list[int]) -> dict[str, int]:
    if not values:
        return {"p50": 0, "p95": 0, "max": 0}
    ordered = sorted(values)
    n = len(ordered)
    return {
        "p50": int(ordered[min(n - 1, int(n * 0.50))]),
        "p95": int(ordered[min(n - 1, int(n * 0.95))]),
        "max": int(ordered[-1]),
    }


class RadarCoreClient:
    """IPC client for radar-core.

    Thread-safe. All I/O happens in two daemon threads (sender, receiver) that
    share one bidirectional Unix-socket connection.
    The Python radar path calls send_radar_event() without blocking — events
    are queued and sent asynchronously.

    Position updates are coalesced: only the latest position per ICAO is
    retained in a separate dict, and pending positions are sent before radar
    events in the sender loop to ensure freshness.

    on_burst_fired: optional callback(dict) called for each received BURST_FIRED.
    on_frame_ready: optional callback(dict) called for each received FRAME_READY.
      When RADAR_CORE_FRAMES_ENABLED is True this callback injects the frame
      into RadarState's FM mailbox.
    on_fm_frame_result: optional callback(dict) called for each received
      FM_FRAME_RESULT so Python can mirror the authoritative Go accumulation set.
    on_snapshot: optional callback(dict) called for each received SNAPSHOT_RESP
      payload so Python can hydrate/reconcile mirrored Go state after reconnect.
    """

    def __init__(
        self,
        socket_path: str,
        on_burst_fired: Optional[Callable[[dict], None]] = None,
        on_frame_ready: Optional[Callable[[dict], None]] = None,
        on_iid_state: Optional[Callable[[dict], None]] = None,
        on_fm_frame_result: Optional[Callable[[dict], None]] = None,
        on_fm_state: Optional[Callable[[dict], None]] = None,
        on_snapshot: Optional[Callable[[dict], None]] = None,
        connect_timeout_s: float = 5.0,
        reconnect_delay_s: float = 2.0,
        replay_capture_path: Optional[str] = None,
        radar_event_batch_max: int = _RADAR_EVENT_BATCH_MAX,
        radar_event_batch_wait_s: float = _RADAR_EVENT_BATCH_WAIT_S,
        frame_ready_output_enabled: Optional[bool] = None,
        operational_refiner_enabled: Optional[bool] = None,
        raw_shadow_enabled: bool = True,
        raw_shadow_queue_max_batches: int = _RAW_SHADOW_QUEUE_MAX_BATCHES,
        raw_shadow_batch_max_frames: int = _RAW_SHADOW_BATCH_MAX_FRAMES,
        raw_shadow_batch_wait_s: float = _RAW_SHADOW_BATCH_WAIT_S,
        raw_shadow_primary_queue_suppress_depth: int = _RAW_SHADOW_PRIMARY_QUEUE_SUPPRESS_DEPTH,
        raw_shadow_primary_send_age_suppress_ms: float = _RAW_SHADOW_PRIMARY_SEND_AGE_SUPPRESS_MS,
        raw_shadow_max_frames_per_s: int = 0,
    ):
        self._socket_path = socket_path
        self._on_burst_fired = on_burst_fired
        self._on_frame_ready = on_frame_ready
        self._on_iid_state = on_iid_state
        self._on_fm_frame_result = on_fm_frame_result
        self._on_fm_state = on_fm_state
        self._on_snapshot = on_snapshot
        self._connect_timeout_s = connect_timeout_s
        self._reconnect_delay_s = reconnect_delay_s
        self._replay_capture = _ReplayCaptureWriter(replay_capture_path) if replay_capture_path else None
        self._radar_event_batch_max = max(1, int(radar_event_batch_max))
        self._radar_event_batch_wait_s = max(0.0, float(radar_event_batch_wait_s))
        self._frame_ready_output_enabled = (
            None
            if frame_ready_output_enabled is None
            else bool(frame_ready_output_enabled)
        )
        self._operational_refiner_enabled = (
            None
            if operational_refiner_enabled is None
            else bool(operational_refiner_enabled)
        )
        self._raw_shadow_enabled = bool(raw_shadow_enabled)
        self._raw_shadow_queue_max_batches = max(1, int(raw_shadow_queue_max_batches))
        self._raw_shadow_batch_max_frames = max(1, int(raw_shadow_batch_max_frames))
        self._raw_shadow_batch_wait_s = max(0.0, float(raw_shadow_batch_wait_s))
        self._raw_shadow_primary_queue_suppress_depth = max(0, int(raw_shadow_primary_queue_suppress_depth))
        self._raw_shadow_primary_send_age_suppress_ms = max(0.0, float(raw_shadow_primary_send_age_suppress_ms))
        self._raw_shadow_max_frames_per_s = max(0, int(raw_shadow_max_frames_per_s))

        self._send_queue: queue.Queue = queue.Queue(maxsize=_SEND_QUEUE_MAX)
        self._raw_shadow_queue: queue.Queue = queue.Queue(maxsize=self._raw_shadow_queue_max_batches)
        self._stop_event = threading.Event()
        self._connected = threading.Event()

        self._pending_positions: dict[int, tuple[float, float, float, Optional[int], float]] = {}
        self._pending_positions_lock = threading.Lock()

        self._sender_thread: Optional[threading.Thread] = None
        self._receiver_thread: Optional[threading.Thread] = None
        self._conn_lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._sock: Optional[socket.socket] = None
        self._rfile = None
        self._wfile = None
        self._conn_generation = 0

        self._events_sent = 0
        self._radar_events_seen_total = 0
        self._radar_events_queued_total = 0
        self._radar_events_sent_total = 0
        self._radar_event_batches_sent = 0
        self._radar_events_dropped_total = 0
        self._raw_beast_frames_seen_total = 0
        self._raw_beast_frames_queued_total = 0
        self._raw_beast_frames_sent_total = 0
        self._raw_beast_frames_dropped_total = 0
        self._raw_beast_batches_seen_total = 0
        self._raw_beast_batches_queued_total = 0
        self._raw_beast_batches_sent_total = 0
        self._raw_beast_batches_dropped_total = 0
        self._raw_beast_throttled_total = 0
        self._raw_beast_primary_backpressure_suppression_total = 0
        self._config_updates_seen_total = 0
        self._config_updates_queued_total = 0
        self._config_updates_sent_total = 0
        self._config_updates_dropped_total = 0
        self._frame_ready_output_configs_sent_total = 0
        self._operational_refiner_configs_sent_total = 0
        self._position_updates_seen = 0
        self._position_updates_coalesced = 0
        self._position_updates_sent = 0
        self._position_updates_dropped = 0
        self._position_updates_pending_max = 0
        self._events_dropped = 0
        self._event_queue_depth_samples: deque[int] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._event_enqueue_to_send_age_ms_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._radar_event_batch_size_samples: deque[int] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._raw_beast_batch_size_samples: deque[int] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._raw_beast_queue_depth_batches_samples: deque[int] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._raw_beast_queue_depth_frames_samples: deque[int] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._raw_beast_enqueue_to_send_age_ms_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._raw_beast_write_time_us_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._radar_event_batch_wait_ms_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._sender_loop_encode_time_us_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._sender_loop_write_time_us_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._radar_event_batch_write_time_us_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._sender_loop_write_time_per_event_us_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._dropped_by_iid: Counter[int] = Counter()
        self._dropped_by_df_type: Counter[str] = Counter()
        self._raw_beast_drop_reasons: Counter[str] = Counter()
        self._dropped_recent_iids: deque[int] = deque(maxlen=_DROP_RECENT_SAMPLE_MAX)
        self._dropped_sample_count = 0
        self._dropped_unknown_iid_count = 0
        self._raw_shadow_frames_pending = 0
        self._last_primary_send_age_ms = 0.0
        self._raw_shadow_rate_window_start_mono = time.monotonic()
        self._raw_shadow_rate_window_frames = 0
        self._sender_loop_errors = 0
        self._bursts_received = 0
        self._burst_fired_batches_received = 0
        self._burst_fired_batch_events_received = 0
        self._burst_fired_single_received = 0
        self._burst_fired_batch_handler_ms_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._burst_fired_event_effective_handler_ms_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._frames_received = 0
        self._iid_states_received = 0
        self._fm_frame_results_received = 0
        self._fm_states_received = 0
        self._callback_errors = 0
        self._connect_attempts = 0
        self._latest_health: Optional[dict] = None
        self._latest_health_ts: Optional[float] = None
        self._snapshot_req_id = 0
        self._snapshots_requested = 0
        self._snapshots_requested_by_scope: Counter[str] = Counter()
        self._snapshots_received = 0
        self._snapshots_received_by_scope: Counter[str] = Counter()
        self._snapshot_pending: dict[int, tuple[float, str]] = {}
        self._snapshot_responses_matched = 0
        self._snapshot_responses_unmatched = 0
        self._snapshot_status_superseded = 0
        self._snapshot_last_req_id_received = 0
        self._snapshot_rtt_ms_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._outbound_frames_received: Counter[str] = Counter()
        self._outbound_bytes_received: Counter[str] = Counter()
        self._outbound_decode_ms_samples: dict[str, deque[float]] = {}
        self._outbound_handler_ms_samples: dict[str, deque[float]] = {}
        self._outbound_last_received_ts: dict[str, float] = {}
        self._latest_snapshot: Optional[dict] = None
        self._latest_snapshot_ts: Optional[float] = None
        self._latest_snapshot_scope: Optional[str] = None
        self._latest_snapshot_mode: Optional[str] = None
        self._latest_full_snapshot: Optional[dict] = None
        self._latest_full_snapshot_ts: Optional[float] = None
        self._stats_lock = threading.Lock()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def start(self) -> None:
        """Start sender and receiver daemon threads."""
        self._sender_thread = threading.Thread(
            target=self._sender_loop, daemon=True, name="rc-sender"
        )
        self._receiver_thread = threading.Thread(
            target=self._receiver_loop, daemon=True, name="rc-receiver"
        )
        self._sender_thread.start()
        self._receiver_thread.start()
        log.debug("RadarCoreClient: started (socket=%s)", self._socket_path)

    def stop(self) -> None:
        """Signal threads to stop and wait up to 2s for them to exit."""
        self._stop_event.set()
        self._close_connection()
        if self._sender_thread:
            self._sender_thread.join(timeout=2.0)
        if self._receiver_thread:
            self._receiver_thread.join(timeout=2.0)
        if self._replay_capture is not None:
            self._replay_capture.close()

    def send_radar_event(
        self,
        arrival_us: float,
        iid: int,
        icao: int,
        signal_dbfs: Optional[float],
    ) -> None:
        """Queue one RADAR_EVENT for sending. Non-blocking; drops if queue is full."""
        enqueue_mono = time.monotonic()
        with self._stats_lock:
            self._radar_events_seen_total += 1
        try:
            self._send_queue.put_nowait(("radar_event", arrival_us, iid, icao, signal_dbfs, enqueue_mono, "df11"))
            with self._stats_lock:
                self._radar_events_queued_total += 1
                self._sample_event_queue_depth_locked()
        except queue.Full:
            with self._stats_lock:
                self._events_dropped += 1
                self._radar_events_dropped_total += 1
                self._record_drop_attribution_locked(iid=iid, df_type="df11")
                self._sample_event_queue_depth_locked()

    def send_position_update(
        self,
        icao: int,
        lat: float,
        lon: float,
        alt_ft: Optional[int],
        ts: float,
    ) -> None:
        """Coalesce a position update for ICAO. Latest value wins; never blocks.

        The position is stored in a dict keyed by ICAO so that only the most
        recent position per aircraft is sent.  The sender loop drains pending
        positions with priority over radar events.
        """
        with self._stats_lock:
            self._position_updates_seen += 1

        with self._pending_positions_lock:
            old = self._pending_positions.get(icao)
            if old is not None:
                with self._stats_lock:
                    self._position_updates_coalesced += 1
                if len(self._pending_positions) > _PENDING_POSITIONS_MAX:
                    stale_icaos = [
                        k for k, v in self._pending_positions.items()
                        if v[4] < ts - 60.0
                    ]
                    for k in stale_icaos[:max(1, len(stale_icaos) - _PENDING_POSITIONS_MAX + 100)]:
                        del self._pending_positions[k]
                        with self._stats_lock:
                            self._position_updates_dropped += 1
            self._pending_positions[icao] = (lat, lon, alt_ft, ts, time.time())

    def send_config_update(self, key: str, value) -> None:
        """Queue one CONFIG_UPDATE for sending. Non-blocking; drops if full."""
        enqueue_mono = time.monotonic()
        with self._stats_lock:
            self._config_updates_seen_total += 1
        try:
            self._send_queue.put_nowait(("config_update", key, value, enqueue_mono))
            with self._stats_lock:
                self._config_updates_queued_total += 1
                self._sample_event_queue_depth_locked()
        except queue.Full:
            with self._stats_lock:
                self._events_dropped += 1
                self._config_updates_dropped_total += 1
                self._record_drop_attribution_locked(iid=None, df_type="unknown")
                self._sample_event_queue_depth_locked()

    def send_reset_iid(self, iid: int) -> bool:
        """Queue an operator-requested RESET_IID, waiting briefly for capacity."""
        item = ("reset_iid", int(iid), time.monotonic())
        try:
            self._send_queue.put(item, timeout=1.0)
        except queue.Full:
            with self._stats_lock:
                self._events_dropped += 1
                self._record_drop_attribution_locked(iid=iid, df_type="control")
                self._sample_event_queue_depth_locked()
            return False
        with self._stats_lock:
            self._sample_event_queue_depth_locked()
        return True

    def send_raw_beast_frame_batch(self, frames: list[tuple[bytes, int, int]]) -> None:
        """Queue one raw Beast frame batch for Go shadow ingest. Non-blocking."""
        if not frames or not self._raw_shadow_enabled:
            return
        enqueue_mono = time.monotonic()
        frame_count = len(frames)
        with self._stats_lock:
            self._raw_beast_batches_seen_total += 1
            self._raw_beast_frames_seen_total += frame_count
            drop_reason = self._raw_shadow_enqueue_drop_reason_locked(frame_count)
            if drop_reason is not None:
                self._raw_beast_frames_dropped_total += frame_count
                self._raw_beast_batches_dropped_total += 1
                self._raw_beast_drop_reasons[drop_reason] += frame_count
                if drop_reason != "queue_full":
                    self._raw_beast_throttled_total += frame_count
                if drop_reason == "primary_backpressure":
                    self._raw_beast_primary_backpressure_suppression_total += frame_count
                self._record_drop_attribution_locked(iid=None, df_type="raw_beast")
                self._sample_raw_shadow_queue_depth_locked()
                return
        try:
            self._raw_shadow_queue.put_nowait(("raw_beast_frame_batch", list(frames), enqueue_mono))
            with self._stats_lock:
                self._raw_shadow_mark_rate_window_locked(frame_count)
                self._raw_shadow_frames_pending += frame_count
                self._raw_beast_batches_queued_total += 1
                self._raw_beast_frames_queued_total += frame_count
                self._sample_raw_shadow_queue_depth_locked()
        except queue.Full:
            with self._stats_lock:
                self._raw_beast_frames_dropped_total += frame_count
                self._raw_beast_batches_dropped_total += 1
                self._raw_beast_drop_reasons["queue_full"] += frame_count
                self._record_drop_attribution_locked(iid=None, df_type="raw_beast")
                self._sample_raw_shadow_queue_depth_locked()

    def _drain_pending_positions(self, wfile, generation: int) -> int:
        """Drain up to _POSITION_DRAIN_BATCH pending positions and send them.

        Returns the number of positions sent.  Called from the sender loop
        with priority over radar events, using the sender loop's already-open
        connection.
        """
        batch: list[tuple] = []
        with self._pending_positions_lock:
            n = min(len(self._pending_positions), _POSITION_DRAIN_BATCH)
            if n == 0:
                return 0
            items = list(self._pending_positions.items())[:n]
            for icao, (lat, lon, alt_ft, pos_ts, _enqueue_ts) in items:
                batch.append(("position_update", icao, lat, lon, alt_ft, pos_ts))
            for icao, _ in items:
                del self._pending_positions[icao]
            cur_len = len(self._pending_positions)
            if cur_len > self._position_updates_pending_max:
                self._position_updates_pending_max = cur_len

        if not batch:
            return 0

        sent = 0
        for item in batch:
            try:
                payload = self._encode_item(item)
                if payload:
                    with self._send_lock:
                        P.write_frame(wfile, payload)
                    if self._replay_capture is not None:
                        self._replay_capture.record(item)
                    with self._stats_lock:
                        self._position_updates_sent += 1
                    sent += 1
            except (OSError, ValueError):
                with self._stats_lock:
                    remaining = len(batch) - sent - 1
                    self._position_updates_dropped += remaining + 1
                    self._sender_loop_errors += 1
                self._drop_connection(generation)
                return sent
        return sent

    def is_connected(self) -> bool:
        return self._connected.is_set()

    def wait_until_connected(self, timeout_s: float) -> bool:
        return self._connected.wait(timeout=timeout_s)

    def stats(self) -> dict:
        with self._stats_lock:
            with self._pending_positions_lock:
                pending_count = len(self._pending_positions)
            depth_summary = _int_percentile_summary(list(self._event_queue_depth_samples))
            age_summary = _percentile_summary(list(self._event_enqueue_to_send_age_ms_samples))
            batch_size_summary = _int_percentile_summary(list(self._radar_event_batch_size_samples))
            raw_beast_batch_size_summary = _int_percentile_summary(list(self._raw_beast_batch_size_samples))
            raw_queue_depth_batches_summary = _int_percentile_summary(list(self._raw_beast_queue_depth_batches_samples))
            raw_queue_depth_frames_summary = _int_percentile_summary(list(self._raw_beast_queue_depth_frames_samples))
            raw_age_summary = _percentile_summary(list(self._raw_beast_enqueue_to_send_age_ms_samples))
            raw_write_summary = _percentile_summary(list(self._raw_beast_write_time_us_samples))
            batch_wait_summary = _percentile_summary(list(self._radar_event_batch_wait_ms_samples))
            encode_summary = _percentile_summary(list(self._sender_loop_encode_time_us_samples))
            write_summary = _percentile_summary(list(self._sender_loop_write_time_us_samples))
            batch_write_summary = _percentile_summary(list(self._radar_event_batch_write_time_us_samples))
            write_per_event_summary = _percentile_summary(list(self._sender_loop_write_time_per_event_us_samples))
            burst_batch_handler_summary = _percentile_summary(list(self._burst_fired_batch_handler_ms_samples))
            burst_event_effective_handler_summary = _percentile_summary(list(self._burst_fired_event_effective_handler_ms_samples))
            now = time.time()
            outbound_receive = {}
            for label in sorted(self._outbound_frames_received):
                outbound_receive[label] = {
                    "frames_total": self._outbound_frames_received[label],
                    "bytes_total": self._outbound_bytes_received[label],
                    "decode_ms": _percentile_summary(
                        list(self._outbound_decode_ms_samples.get(label, ()))
                    ),
                    "handler_ms": _percentile_summary(
                        list(self._outbound_handler_ms_samples.get(label, ()))
                    ),
                    "last_received_age_s": round(
                        now - self._outbound_last_received_ts[label], 3
                    ),
                }
            snapshot_rtt_summary = _percentile_summary(list(self._snapshot_rtt_ms_samples))
            return {
                "events_sent": self._events_sent,
                "radar_events_seen_total": self._radar_events_seen_total,
                "radar_events_queued_total": self._radar_events_queued_total,
                "radar_events_sent_total": self._radar_events_sent_total,
                "radar_event_batches_sent": self._radar_event_batches_sent,
                "radar_events_dropped_total": self._radar_events_dropped_total,
                "raw_shadow_enabled": self._raw_shadow_enabled,
                "raw_beast_frames_seen_total": self._raw_beast_frames_seen_total,
                "raw_beast_frames_queued_total": self._raw_beast_frames_queued_total,
                "raw_beast_frames_sent_total": self._raw_beast_frames_sent_total,
                "raw_beast_frames_dropped_total": self._raw_beast_frames_dropped_total,
                "raw_beast_batches_seen_total": self._raw_beast_batches_seen_total,
                "raw_beast_batches_queued_total": self._raw_beast_batches_queued_total,
                "raw_beast_batches_sent_total": self._raw_beast_batches_sent_total,
                "raw_beast_batches_dropped_total": self._raw_beast_batches_dropped_total,
                "raw_beast_throttled_total": self._raw_beast_throttled_total,
                "raw_beast_primary_backpressure_suppression_total": self._raw_beast_primary_backpressure_suppression_total,
                "config_updates_seen_total": self._config_updates_seen_total,
                "config_updates_queued_total": self._config_updates_queued_total,
                "config_updates_sent_total": self._config_updates_sent_total,
                "config_updates_dropped_total": self._config_updates_dropped_total,
                "frame_ready_output_configs_sent_total": self._frame_ready_output_configs_sent_total,
                "operational_refiner_configs_sent_total": self._operational_refiner_configs_sent_total,
                "position_updates_seen": self._position_updates_seen,
                "position_updates_coalesced": self._position_updates_coalesced,
                "position_updates_sent": self._position_updates_sent,
                "position_updates_dropped": self._position_updates_dropped,
                "position_updates_pending": pending_count,
                "position_updates_pending_max": self._position_updates_pending_max,
                "events_dropped": self._events_dropped,
                "sender_loop_errors": self._sender_loop_errors,
                "bursts_received": self._bursts_received,
                "burst_fired_batches_received": self._burst_fired_batches_received,
                "burst_fired_batch_events_received": self._burst_fired_batch_events_received,
                "burst_fired_single_received": self._burst_fired_single_received,
                "burst_fired_batch_handler_ms": burst_batch_handler_summary,
                "burst_fired_event_effective_handler_ms": burst_event_effective_handler_summary,
                "frames_received": self._frames_received,
                "iid_states_received": self._iid_states_received,
                "fm_frame_results_received": self._fm_frame_results_received,
                "fm_states_received": self._fm_states_received,
                "callback_errors": self._callback_errors,
                "connect_attempts": self._connect_attempts,
                "connected": self._connected.is_set(),
                "connection_generation": self._conn_generation,
                "latest_health": self._latest_health,
                "latest_health_age_s": (
                    round(time.time() - self._latest_health_ts, 1)
                    if self._latest_health_ts is not None else None
                ),
                "snapshots_requested": self._snapshots_requested,
                "snapshots_requested_by_scope": dict(self._snapshots_requested_by_scope),
                "snapshots_received": self._snapshots_received,
                "snapshots_received_by_scope": dict(self._snapshots_received_by_scope),
                "snapshot_pending_count": len(self._snapshot_pending),
                "snapshot_responses_matched": self._snapshot_responses_matched,
                "snapshot_responses_unmatched": self._snapshot_responses_unmatched,
                "snapshot_status_superseded": self._snapshot_status_superseded,
                "snapshot_last_req_id_received": self._snapshot_last_req_id_received,
                "snapshot_rtt_ms": snapshot_rtt_summary,
                "outbound_receive": outbound_receive,
                "latest_snapshot": self._latest_snapshot,
                "latest_snapshot_age_s": (
                    round(time.time() - self._latest_snapshot_ts, 1)
                    if self._latest_snapshot_ts is not None else None
                ),
                "latest_snapshot_scope": self._latest_snapshot_scope,
                "latest_snapshot_mode": self._latest_snapshot_mode,
                "latest_full_snapshot_age_s": (
                    round(time.time() - self._latest_full_snapshot_ts, 1)
                    if self._latest_full_snapshot_ts is not None else None
                ),
                "send_queue_depth": self._send_queue.qsize(),
                "event_queue_depth_current": self._send_queue.qsize(),
                "event_queue_depth_p50": depth_summary["p50"],
                "event_queue_depth_p95": depth_summary["p95"],
                "event_queue_depth_max": depth_summary["max"],
                "event_enqueue_to_send_age_ms_p50": age_summary["p50"],
                "event_enqueue_to_send_age_ms_p95": age_summary["p95"],
                "event_enqueue_to_send_age_ms_max": age_summary["max"],
                "radar_event_batch_size_p50": batch_size_summary["p50"],
                "radar_event_batch_size_p95": batch_size_summary["p95"],
                "radar_event_batch_size_max": batch_size_summary["max"],
                "raw_beast_batch_size_p50": raw_beast_batch_size_summary["p50"],
                "raw_beast_batch_size_p95": raw_beast_batch_size_summary["p95"],
                "raw_beast_batch_size_max": raw_beast_batch_size_summary["max"],
                "raw_beast_queue_depth_batches_current": self._raw_shadow_queue.qsize(),
                "raw_beast_queue_depth_batches_p50": raw_queue_depth_batches_summary["p50"],
                "raw_beast_queue_depth_batches_p95": raw_queue_depth_batches_summary["p95"],
                "raw_beast_queue_depth_batches_max": raw_queue_depth_batches_summary["max"],
                "raw_beast_queue_depth_frames_current": self._raw_shadow_frames_pending,
                "raw_beast_queue_depth_frames_p50": raw_queue_depth_frames_summary["p50"],
                "raw_beast_queue_depth_frames_p95": raw_queue_depth_frames_summary["p95"],
                "raw_beast_queue_depth_frames_max": raw_queue_depth_frames_summary["max"],
                "raw_beast_enqueue_to_send_age_ms_p50": raw_age_summary["p50"],
                "raw_beast_enqueue_to_send_age_ms_p95": raw_age_summary["p95"],
                "raw_beast_enqueue_to_send_age_ms_max": raw_age_summary["max"],
                "raw_beast_write_time_us_p50": raw_write_summary["p50"],
                "raw_beast_write_time_us_p95": raw_write_summary["p95"],
                "raw_beast_write_time_us_max": raw_write_summary["max"],
                "radar_event_batch_wait_ms_p50": batch_wait_summary["p50"],
                "radar_event_batch_wait_ms_p95": batch_wait_summary["p95"],
                "event_drop_policy": "drop_newest_on_full",
                "sender_loop_encode_time_us_p50": encode_summary["p50"],
                "sender_loop_encode_time_us_p95": encode_summary["p95"],
                "sender_loop_write_time_us_p50": write_summary["p50"],
                "sender_loop_write_time_us_p95": write_summary["p95"],
                "radar_event_batch_write_time_us_p50": batch_write_summary["p50"],
                "radar_event_batch_write_time_us_p95": batch_write_summary["p95"],
                "radar_event_batch_write_time_us_max": batch_write_summary["max"],
                "sender_loop_write_time_per_event_us_p50": write_per_event_summary["p50"],
                "sender_loop_write_time_per_event_us_p95": write_per_event_summary["p95"],
                "dropped_by_iid": dict(sorted(self._dropped_by_iid.items())),
                "dropped_by_df_type": dict(self._dropped_by_df_type),
                "raw_beast_drop_reasons": dict(self._raw_beast_drop_reasons),
                "dropped_recent_iids_top_n": [
                    {"iid": iid, "drops": count}
                    for iid, count in Counter(self._dropped_recent_iids).most_common(_DROP_TOP_N)
                ],
                "dropped_sample_count": self._dropped_sample_count,
                "dropped_unknown_iid_count": self._dropped_unknown_iid_count,
            }

    def latest_snapshot(self) -> dict | None:
        with self._stats_lock:
            if self._latest_snapshot is None:
                return None
            return dict(self._latest_snapshot)

    def latest_full_snapshot(self) -> dict | None:
        with self._stats_lock:
            if self._latest_full_snapshot is None:
                return None
            return dict(self._latest_full_snapshot)

    def latest_track_observations(self, iid: int | None = None) -> list[dict]:
        snapshot = self.latest_full_snapshot() or self.latest_snapshot() or {}
        observations = list(snapshot.get("track_observations") or [])
        if iid is None:
            return observations
        return [entry for entry in observations if int(entry.get("iid", -1)) == iid]

    def latest_evidence_events(self, iid: int | None = None) -> list[dict]:
        snapshot = self.latest_full_snapshot() or self.latest_snapshot() or {}
        events = list(snapshot.get("evidence_events") or [])
        if iid is None:
            return events
        return [entry for entry in events if int(entry.get("iid", -1)) == iid]

    # ------------------------------------------------------------------
    # Internal threads
    # ------------------------------------------------------------------

    def _ensure_connection(self) -> Optional[tuple[int, object, object]]:
        """Return the shared bidirectional connection, connecting if needed."""
        with self._conn_lock:
            if self._sock is not None and self._rfile is not None and self._wfile is not None:
                return self._conn_generation, self._rfile, self._wfile
            if self._stop_event.is_set():
                return None

            connected = self._connect_locked()
            if not connected:
                return None
            return self._conn_generation, self._rfile, self._wfile

    def _connect_locked(self) -> bool:
        """Try to connect to the Unix socket. self._conn_lock must be held."""
        with self._stats_lock:
            self._connect_attempts += 1
        sock = None
        try:
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.settimeout(self._connect_timeout_s)
            sock.connect(self._socket_path)
            sock.settimeout(None)  # blocking I/O after connect
            self._sock = sock
            self._rfile = sock.makefile("rb", buffering=0)
            self._wfile = sock.makefile("wb", buffering=0)
            self._conn_generation += 1
            self._connected.set()
            log.debug("RadarCoreClient: connected to %s", self._socket_path)
            return True
        except OSError as e:
            log.debug("RadarCoreClient: connect failed: %s", e)
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
            return False

    def _drop_connection(self, generation: Optional[int] = None) -> None:
        """Tear down the shared connection if it is still the observed generation."""
        with self._conn_lock:
            if generation is not None and generation != self._conn_generation:
                return
            self._close_connection_locked()

    def _close_connection(self) -> None:
        with self._conn_lock:
            self._close_connection_locked()

    def _close_connection_locked(self) -> None:
        rfile, wfile, sock = self._rfile, self._wfile, self._sock
        self._rfile = None
        self._wfile = None
        self._sock = None
        self._connected.clear()

        for f in (rfile, wfile):
            if f is not None:
                try:
                    f.close()
                except OSError:
                    pass
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    def _sender_loop(self) -> None:
        """Drain the send queue and write framed msgpack to the socket.

        Pending position updates are drained with priority before each event.
        Each loop iteration sends up to _POSITION_DRAIN_BATCH pending positions
        first, then processes one event from the FIFO queue.
        """
        next_snapshot_ts = time.monotonic() + _SNAPSHOT_INTERVAL_S
        snapshot_generation = 0
        pending_item: tuple | None = None
        while not self._stop_event.is_set():
            conn = self._ensure_connection()
            if conn is None:
                time.sleep(self._reconnect_delay_s)
                continue
            generation, _rfile, wfile = conn

            if generation != snapshot_generation:
                if not self._send_connection_configs(wfile, generation):
                    next_snapshot_ts = time.monotonic() + _SNAPSHOT_INTERVAL_S
                    continue
                if not self._send_snapshot_request(wfile, generation, _FULL_SNAPSHOT_SCOPE):
                    next_snapshot_ts = time.monotonic() + _SNAPSHOT_INTERVAL_S
                    continue
                snapshot_generation = generation
                next_snapshot_ts = time.monotonic() + _SNAPSHOT_INTERVAL_S

            now_mono = time.monotonic()
            if now_mono >= next_snapshot_ts:
                if not self._send_snapshot_request(wfile, generation, _STATUS_SNAPSHOT_SCOPE):
                    next_snapshot_ts = time.monotonic() + _SNAPSHOT_INTERVAL_S
                    continue
                next_snapshot_ts = now_mono + _SNAPSHOT_INTERVAL_S

            # Always drain pending positions first — they are latest-value and
            # must reach Go promptly to keep the position cache fresh.
            self._drain_pending_positions(wfile, generation)

            if pending_item is not None:
                item = pending_item
                pending_item = None
            else:
                item = self._next_send_item()
                if item is None:
                    continue

            send_item = item
            if item[0] == "radar_event":
                batch_items, pending_item, batch_wait_ms = self._collect_radar_event_batch(item)
                if len(batch_items) > 1:
                    send_item = ("radar_event_batch", batch_items, batch_wait_ms)
            elif item[0] == "raw_beast_frame_batch":
                raw_frames, batch_wait_ms, oldest_enqueue_mono = self._collect_raw_beast_batch(item)
                send_item = ("raw_beast_frame_batch", raw_frames, oldest_enqueue_mono, batch_wait_ms)

            try:
                t_encode_start = time.perf_counter()
                payload = self._encode_item(send_item)
                encode_us = (time.perf_counter() - t_encode_start) * 1_000_000.0
                if payload:
                    t_write_start = time.perf_counter()
                    with self._send_lock:
                        P.write_frame(wfile, payload)
                    if self._replay_capture is not None:
                        self._replay_capture.record(send_item)
                    write_us = (time.perf_counter() - t_write_start) * 1_000_000.0
                    with self._stats_lock:
                        if send_item[0] == "position_update":
                            self._position_updates_sent += 1
                        else:
                            if send_item[0] in {"radar_event", "radar_event_batch", "config_update"}:
                                self._events_sent += self._send_item_event_count(send_item)
                            self._sender_loop_encode_time_us_samples.append(round(encode_us, 3))
                            self._sender_loop_write_time_us_samples.append(round(write_us, 3))
                            if send_item[0] == "radar_event_batch":
                                batch_size = len(send_item[1])
                                self._radar_event_batches_sent += 1
                                self._radar_event_batch_write_time_us_samples.append(round(write_us, 3))
                                self._sender_loop_write_time_per_event_us_samples.append(round(write_us / float(max(1, batch_size)), 3))
                            elif send_item[0] == "raw_beast_frame_batch":
                                self._raw_beast_batches_sent_total += 1
                                self._raw_beast_write_time_us_samples.append(round(write_us, 3))
                            self._sample_event_queue_depth_locked()
                            self._record_send_metrics_locked(send_item)
            except (OSError, ValueError) as e:
                log.debug("RadarCoreClient: send error: %s", e)
                self._drop_connection(generation)
                next_snapshot_ts = time.monotonic() + _SNAPSHOT_INTERVAL_S

    def _send_connection_configs(
        self,
        wfile,
        generation: int,
        *,
        include_operational: bool = True,
    ) -> bool:
        configs = [
            (
                "FRAME_READY_OUTPUT_ENABLED",
                self._frame_ready_output_enabled,
                "_frame_ready_output_configs_sent_total",
            ),
        ]
        if include_operational:
            configs.append((
                "OPERATIONAL_REFINER_ENABLED",
                self._operational_refiner_enabled,
                "_operational_refiner_configs_sent_total",
            ))
        try:
            for key, enabled, counter_name in configs:
                if enabled is None:
                    continue
                with self._send_lock:
                    P.write_frame(wfile, P.config_update(key, enabled))
                with self._stats_lock:
                    setattr(self, counter_name, getattr(self, counter_name) + 1)
            return True
        except (OSError, ValueError) as exc:
            log.debug(
                "RadarCoreClient: connection config send error: %s",
                exc,
            )
            self._drop_connection(generation)
            return False

    def _send_frame_ready_output_config(self, wfile, generation: int) -> bool:
        """Compatibility wrapper for focused callers; live startup sends all configs."""
        return self._send_connection_configs(
            wfile,
            generation,
            include_operational=False,
        )

    def _send_snapshot_request(self, wfile, generation: int, scope: str) -> bool:
        req_id = 0
        try:
            with self._stats_lock:
                self._snapshot_req_id += 1
                req_id = self._snapshot_req_id
                if len(self._snapshot_pending) >= _SNAPSHOT_PENDING_MAX:
                    oldest_req_id = next(iter(self._snapshot_pending))
                    del self._snapshot_pending[oldest_req_id]
                self._snapshot_pending[req_id] = (time.monotonic(), scope)
            with self._send_lock:
                P.write_frame(wfile, P.snapshot_req(req_id=req_id, scope=scope))
            with self._stats_lock:
                self._snapshots_requested += 1
                self._snapshots_requested_by_scope[scope] += 1
            return True
        except (OSError, ValueError) as e:
            if req_id:
                with self._stats_lock:
                    self._snapshot_pending.pop(req_id, None)
            log.debug("RadarCoreClient: snapshot request send error: %s", e)
            self._drop_connection(generation)
            return False

    def _next_send_item(self) -> tuple | None:
        try:
            return self._send_queue.get(timeout=_RAW_SHADOW_PRIMARY_POLL_TIMEOUT_S)
        except queue.Empty:
            pass
        if self._has_pending_positions():
            return None
        try:
            return self._raw_shadow_queue.get(timeout=max(0.0, 0.5 - _RAW_SHADOW_PRIMARY_POLL_TIMEOUT_S))
        except queue.Empty:
            return None

    def _receiver_loop(self) -> None:
        """Read BURST_FIRED and other outbound messages from radar-core."""
        while not self._stop_event.is_set():
            conn = self._ensure_connection()
            if conn is None:
                time.sleep(self._reconnect_delay_s)
                continue
            generation, rfile, _wfile = conn

            try:
                payload = P.read_frame(rfile)
            except (OSError, EOFError, P.FrameTooLargeError) as e:
                log.warning("RadarCoreClient: receiver framing/disconnect error: %s", e)
                self._drop_connection(generation)
                continue

            try:
                decode_start = time.perf_counter()
                d = P.dispatch(payload)
                decode_ms = (time.perf_counter() - decode_start) * 1000.0
                msg_type = d.get("t")
                label = _OUTBOUND_TYPE_LABELS.get(msg_type, f"TYPE_{msg_type}")
                handle_start = time.perf_counter()
                self._handle_outbound(d)
                handler_ms = (time.perf_counter() - handle_start) * 1000.0
                with self._stats_lock:
                    self._outbound_frames_received[label] += 1
                    self._outbound_bytes_received[label] += len(payload) + 4
                    self._outbound_decode_ms_samples.setdefault(
                        label, deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
                    ).append(round(decode_ms, 6))
                    self._outbound_handler_ms_samples.setdefault(
                        label, deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
                    ).append(round(handler_ms, 6))
                    self._outbound_last_received_ts[label] = time.time()
            except (
                msgpack.exceptions.UnpackException,
                ValueError,
                TypeError,
                KeyError,
            ) as e:
                head = payload[:16].hex()
                tail = payload[-16:].hex() if payload else ""
                log.warning(
                    "RadarCoreClient: invalid framed payload dropped; reconnecting "
                    "(len=%d head=%s tail=%s err=%s)",
                    len(payload),
                    head,
                    tail,
                    e,
                )
                self._drop_connection(generation)

    def _handle_outbound(self, d: dict) -> None:
        msg_type = d.get("t")
        if msg_type == P.MSG_BURST_FIRED:
            self._handle_burst_fired_event(d, from_batch=False)
        elif msg_type == P.MSG_BURST_FIRED_BATCH:
            events = d.get("e") or []
            if not isinstance(events, list):
                raise ValueError("BURST_FIRED_BATCH events field is not a list")
            batch_start = time.perf_counter()
            for event in events:
                if not isinstance(event, dict):
                    raise ValueError("BURST_FIRED_BATCH contains non-dict event")
                event["t"] = P.MSG_BURST_FIRED
                self._handle_burst_fired_event(event, from_batch=True)
            batch_ms = (time.perf_counter() - batch_start) * 1000.0
            event_count = len(events)
            with self._stats_lock:
                self._burst_fired_batches_received += 1
                self._burst_fired_batch_events_received += event_count
                self._burst_fired_batch_handler_ms_samples.append(round(batch_ms, 6))
                if event_count > 0:
                    self._burst_fired_event_effective_handler_ms_samples.append(
                        round(batch_ms / event_count, 6)
                    )
        elif msg_type == P.MSG_HEALTH:
            with self._stats_lock:
                self._latest_health = dict(d)
                self._latest_health_ts = time.time()
            log.debug(
                "RadarCoreClient: health uptime=%.0fs events_in=%d bursts_fired=%d",
                d.get("up", 0), d.get("ei", 0), d.get("bf", 0),
            )
        elif msg_type == P.MSG_IID_STATE:
            with self._stats_lock:
                self._iid_states_received += 1
            operational = d.get("op") if isinstance(d.get("op"), dict) else {}
            # Shadow-mode comparison logging for Stage 2/3 parity verification.
            log.debug(
                "RadarCoreClient: IID_STATE iid=%s status=%s period_s=%s "
                "usable=%s revision=%s",
                d.get("i", operational.get("i", "?")),
                d.get("st", operational.get("st", "?")),
                d.get("p", operational.get("op")),
                operational.get("u", d.get("su", False)),
                d.get("rv", operational.get("rv", 0)),
            )
            if self._on_iid_state:
                try:
                    self._on_iid_state(d)
                except Exception:
                    with self._stats_lock:
                        self._callback_errors += 1
                    log.debug("RadarCoreClient: IID_STATE callback failed", exc_info=True)
        elif msg_type == P.MSG_FRAME_READY:
            with self._stats_lock:
                self._frames_received += 1
            obs = d.get("obs") or []
            log.debug(
                "RadarCoreClient: FRAME_READY iid=%d frame=%d period_s=%.4f "
                "ref=0x%06X n_obs=%d quality=%s",
                d.get("i", "?"), d.get("fi", 0), d.get("p", 0.0),
                d.get("rc", 0), len(obs), d.get("q", "?"),
            )
            if self._on_frame_ready:
                try:
                    self._on_frame_ready(d)
                except Exception:
                    with self._stats_lock:
                        self._callback_errors += 1
                    log.debug("RadarCoreClient: FRAME_READY callback failed", exc_info=True)
        elif msg_type == P.MSG_SNAPSHOT_RESP:
            req_id = int(d.get("r") or 0)
            snapshot_payload = dict(d.get("pl") or {})
            snapshot_scope = str(snapshot_payload.get("snapshot_scope") or _FULL_SNAPSHOT_SCOPE)
            snapshot_mode = snapshot_payload.get("snapshot_mode")
            snapshot_ts = time.time()
            with self._stats_lock:
                self._latest_snapshot = snapshot_payload
                self._latest_snapshot_ts = snapshot_ts
                self._latest_snapshot_scope = snapshot_scope
                self._latest_snapshot_mode = str(snapshot_mode) if snapshot_mode is not None else None
                self._snapshots_received += 1
                self._snapshots_received_by_scope[snapshot_scope] += 1
                self._snapshot_last_req_id_received = req_id
                pending = self._snapshot_pending.pop(req_id, None)
                if snapshot_scope == _STATUS_SNAPSHOT_SCOPE:
                    superseded_ids = [
                        pending_req_id
                        for pending_req_id, (_, pending_scope) in self._snapshot_pending.items()
                        if pending_scope == _STATUS_SNAPSHOT_SCOPE and pending_req_id < req_id
                    ]
                    for pending_req_id in superseded_ids:
                        self._snapshot_pending.pop(pending_req_id, None)
                    self._snapshot_status_superseded += len(superseded_ids)
                if pending is None:
                    self._snapshot_responses_unmatched += 1
                else:
                    self._snapshot_responses_matched += 1
                    self._snapshot_rtt_ms_samples.append(
                        round((time.monotonic() - pending[0]) * 1000.0, 3)
                    )
                if snapshot_scope == _FULL_SNAPSHOT_SCOPE or snapshot_scope.startswith("iid:"):
                    self._latest_full_snapshot = snapshot_payload
                    self._latest_full_snapshot_ts = snapshot_ts
            if self._on_snapshot:
                try:
                    self._on_snapshot(snapshot_payload)
                except Exception:
                    with self._stats_lock:
                        self._callback_errors += 1
                    log.debug("RadarCoreClient: SNAPSHOT_RESP callback failed", exc_info=True)
        elif msg_type == P.MSG_FM_FRAME_RESULT:
            with self._stats_lock:
                self._fm_frame_results_received += 1
            if self._on_fm_frame_result:
                try:
                    self._on_fm_frame_result(d)
                except Exception:
                    with self._stats_lock:
                        self._callback_errors += 1
                    log.debug("RadarCoreClient: FM_FRAME_RESULT callback failed", exc_info=True)
        elif msg_type == P.MSG_FM_STATE:
            with self._stats_lock:
                self._fm_states_received += 1
            if self._on_fm_state:
                try:
                    self._on_fm_state(d)
                except Exception:
                    with self._stats_lock:
                        self._callback_errors += 1
                    log.debug("RadarCoreClient: FM_STATE callback failed", exc_info=True)
        # Other types silently ignored in shadow mode.

    def _handle_burst_fired_event(self, d: dict, *, from_batch: bool) -> None:
        with self._stats_lock:
            self._bursts_received += 1
            if not from_batch:
                self._burst_fired_single_received += 1
        if self._on_burst_fired:
            try:
                self._on_burst_fired(d)
            except Exception:
                with self._stats_lock:
                    self._callback_errors += 1
                log.debug("RadarCoreClient: BURST_FIRED callback failed", exc_info=True)

    @staticmethod
    def _encode_item(item: tuple) -> Optional[bytes]:
        kind = item[0]
        if kind == "radar_event":
            _, arrival_us, iid, icao, signal_dbfs, _enqueue_mono, _df_type = item
            return P.radar_event(arrival_us, iid, icao, signal_dbfs)
        elif kind == "radar_event_batch":
            _, batch_items, _batch_wait_ms = item
            events = [
                (arrival_us, iid, icao, signal_dbfs)
                for _kind, arrival_us, iid, icao, signal_dbfs, _enqueue_mono, _df_type in batch_items
            ]
            return P.radar_event_batch(events, batch_created_ts=time.time())
        elif kind == "raw_beast_frame_batch":
            if len(item) == 4:
                _, frames, _enqueue_mono, _batch_wait_ms = item
            else:
                _, frames, _enqueue_mono = item
            return P.raw_beast_frame_batch(frames, batch_created_ts=time.time())
        elif kind == "position_update":
            _, icao, lat, lon, alt_ft, ts = item
            return P.position_update(icao, lat, lon, alt_ft, ts)
        elif kind == "config_update":
            _, key, value, _enqueue_mono = item
            return P.config_update(key, value)
        elif kind == "reset_iid":
            _, iid, _enqueue_mono = item
            return P.reset_iid(iid)
        return None

    def _sample_event_queue_depth_locked(self) -> None:
        self._event_queue_depth_samples.append(self._send_queue.qsize())

    def _sample_raw_shadow_queue_depth_locked(self) -> None:
        self._raw_beast_queue_depth_batches_samples.append(self._raw_shadow_queue.qsize())
        self._raw_beast_queue_depth_frames_samples.append(self._raw_shadow_frames_pending)

    def _record_drop_attribution_locked(self, iid: int | None, df_type: str) -> None:
        self._dropped_sample_count += 1
        self._dropped_by_df_type[df_type] += 1
        if isinstance(iid, int) and iid > 0:
            self._dropped_by_iid[iid] += 1
            self._dropped_recent_iids.append(iid)
        else:
            self._dropped_unknown_iid_count += 1

    def _record_send_metrics_locked(self, item: tuple) -> None:
        kind = item[0]
        if kind == "radar_event":
            enqueue_mono = float(item[5])
            age_ms = max(0.0, (time.monotonic() - enqueue_mono) * 1000.0)
            self._event_enqueue_to_send_age_ms_samples.append(round(age_ms, 3))
            self._last_primary_send_age_ms = age_ms
            self._radar_events_sent_total += 1
        elif kind == "radar_event_batch":
            batch_items = item[1]
            batch_wait_ms = float(item[2])
            self._radar_event_batch_size_samples.append(len(batch_items))
            self._radar_event_batch_wait_ms_samples.append(round(batch_wait_ms, 3))
            now_mono = time.monotonic()
            max_age_ms = 0.0
            for radar_item in batch_items:
                enqueue_mono = float(radar_item[5])
                age_ms = max(0.0, (now_mono - enqueue_mono) * 1000.0)
                self._event_enqueue_to_send_age_ms_samples.append(round(age_ms, 3))
                if age_ms > max_age_ms:
                    max_age_ms = age_ms
            self._last_primary_send_age_ms = max_age_ms
            self._radar_events_sent_total += len(batch_items)
        elif kind == "config_update":
            enqueue_mono = float(item[3])
            age_ms = max(0.0, (time.monotonic() - enqueue_mono) * 1000.0)
            self._event_enqueue_to_send_age_ms_samples.append(round(age_ms, 3))
            self._last_primary_send_age_ms = age_ms
            self._config_updates_sent_total += 1
        elif kind == "reset_iid":
            enqueue_mono = float(item[2])
            age_ms = max(0.0, (time.monotonic() - enqueue_mono) * 1000.0)
            self._event_enqueue_to_send_age_ms_samples.append(round(age_ms, 3))
            self._last_primary_send_age_ms = age_ms
        elif kind == "raw_beast_frame_batch":
            frames = item[1]
            enqueue_mono = float(item[2])
            age_ms = max(0.0, (time.monotonic() - enqueue_mono) * 1000.0)
            self._raw_beast_enqueue_to_send_age_ms_samples.append(round(age_ms, 3))
            self._raw_beast_batch_size_samples.append(len(frames))
            self._raw_beast_frames_sent_total += len(frames)
            self._raw_shadow_frames_pending = max(0, self._raw_shadow_frames_pending - len(frames))
            self._sample_raw_shadow_queue_depth_locked()

    def _collect_raw_beast_batch(self, first_item: tuple) -> tuple[list[tuple[bytes, int, int]], float, float]:
        batch_frames = list(first_item[1])
        oldest_enqueue_mono = float(first_item[2])
        start_mono = time.monotonic()
        deadline = start_mono + self._raw_shadow_batch_wait_s

        while len(batch_frames) < self._raw_shadow_batch_max_frames:
            if time.monotonic() >= deadline:
                break
            if self._send_queue.qsize() > 0 or self._has_pending_positions():
                break
            try:
                next_item = self._raw_shadow_queue.get_nowait()
            except queue.Empty:
                break
            next_frames = next_item[1]
            next_enqueue_mono = float(next_item[2])
            take = min(self._raw_shadow_batch_max_frames - len(batch_frames), len(next_frames))
            batch_frames.extend(next_frames[:take])
            oldest_enqueue_mono = min(oldest_enqueue_mono, next_enqueue_mono)
            if take < len(next_frames):
                remainder = next_frames[take:]
                try:
                    self._raw_shadow_queue.put_nowait(("raw_beast_frame_batch", remainder, next_enqueue_mono))
                except queue.Full:
                    with self._stats_lock:
                        dropped = len(remainder)
                        self._raw_shadow_frames_pending = max(0, self._raw_shadow_frames_pending - dropped)
                        self._raw_beast_frames_dropped_total += dropped
                        self._raw_beast_batches_dropped_total += 1
                        self._raw_beast_drop_reasons["requeue_full"] += dropped
                        self._record_drop_attribution_locked(iid=None, df_type="raw_beast")
                        self._sample_raw_shadow_queue_depth_locked()
                break
        wait_ms = max(0.0, (time.monotonic() - start_mono) * 1000.0)
        return batch_frames, round(wait_ms, 3), oldest_enqueue_mono

    def _raw_shadow_enqueue_drop_reason_locked(self, frame_count: int) -> str | None:
        if not self._raw_shadow_enabled:
            return "disabled"
        if self._raw_shadow_primary_queue_suppress_depth > 0 and self._send_queue.qsize() >= self._raw_shadow_primary_queue_suppress_depth:
            return "primary_backpressure"
        if (
            self._raw_shadow_primary_send_age_suppress_ms > 0.0
            and self._last_primary_send_age_ms >= self._raw_shadow_primary_send_age_suppress_ms
        ):
            return "primary_backpressure"
        if self._raw_shadow_max_frames_per_s > 0:
            now_mono = time.monotonic()
            if now_mono - self._raw_shadow_rate_window_start_mono >= 1.0:
                self._raw_shadow_rate_window_start_mono = now_mono
                self._raw_shadow_rate_window_frames = 0
            if self._raw_shadow_rate_window_frames + frame_count > self._raw_shadow_max_frames_per_s:
                return "rate_limited"
        return None

    def _raw_shadow_mark_rate_window_locked(self, frame_count: int) -> None:
        if self._raw_shadow_max_frames_per_s <= 0:
            return
        now_mono = time.monotonic()
        if now_mono - self._raw_shadow_rate_window_start_mono >= 1.0:
            self._raw_shadow_rate_window_start_mono = now_mono
            self._raw_shadow_rate_window_frames = 0
        self._raw_shadow_rate_window_frames += frame_count

    def _collect_radar_event_batch(self, first_item: tuple) -> tuple[list[tuple], tuple | None, float]:
        batch_items = [first_item]
        pending_item: tuple | None = None
        start_mono = time.monotonic()
        deadline = start_mono + self._radar_event_batch_wait_s

        while len(batch_items) < self._radar_event_batch_max:
            if time.monotonic() >= deadline:
                break
            if self._has_pending_positions():
                break
            try:
                next_item = self._send_queue.get_nowait()
            except queue.Empty:
                break
            if next_item[0] != "radar_event":
                pending_item = next_item
                break
            batch_items.append(next_item)
        wait_ms = max(0.0, (time.monotonic() - start_mono) * 1000.0)
        return batch_items, pending_item, round(wait_ms, 3)

    def _has_pending_positions(self) -> bool:
        with self._pending_positions_lock:
            return bool(self._pending_positions)

    @staticmethod
    def _send_item_event_count(item: tuple) -> int:
        if item[0] == "radar_event_batch":
            return len(item[1])
        if item[0] == "raw_beast_frame_batch":
            return len(item[1])
        if item[0] in {"radar_event", "config_update", "reset_iid"}:
            return 1
        return 0


class _ReplayCaptureWriter:
    def __init__(self, path: str):
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._fp = self._path.open("a", encoding="utf-8")
        self._lock = threading.Lock()
        self._header_written = False

    def close(self) -> None:
        with self._lock:
            if self._fp is not None:
                self._fp.close()
                self._fp = None

    def record(self, item: tuple) -> None:
        record = self._record_for_item(item)
        if record is None:
            return
        with self._lock:
            if self._fp is None:
                return
            if not self._header_written:
                self._fp.write(json.dumps({
                    "version": 1,
                    "description": "Radar-core protocol replay capture",
                    "start_unix_s": time.time(),
                    "steps": [],
                }) + "\n")
                self._header_written = True
            self._fp.write(json.dumps(record, separators=(",", ":")) + "\n")
            self._fp.flush()

    @staticmethod
    def _record_for_item(item: tuple) -> dict | None:
        kind = item[0]
        now = time.time()
        if kind == "position_update":
            _, icao, lat, lon, alt_ft, ts = item
            return {
                "kind": "position_update",
                "at_unix_s": now,
                "icao": int(icao),
                "lat": float(lat),
                "lon": float(lon),
                "alt_ft": alt_ft,
                "ts": float(ts),
                "capture_source": "python_sender",
            }
        if kind == "config_update":
            _, key, value, _enqueue_mono = item
            return {
                "kind": "config_update",
                "at_unix_s": now,
                "key": key,
                "value": value,
                "capture_source": "python_sender",
            }
        if kind == "reset_iid":
            _, iid, _enqueue_mono = item
            return {
                "kind": "reset_iid",
                "at_unix_s": now,
                "iid": int(iid),
                "capture_source": "python_sender",
            }
        if kind == "radar_event":
            _, arrival_us, iid, icao, signal_dbfs, _enqueue_mono, _df_type = item
            return {
                "kind": "radar_event",
                "at_unix_s": now,
                "iid": int(iid),
                "icao": int(icao),
                "arrival_us": float(arrival_us),
                "signal_dbfs": signal_dbfs,
                "capture_source": "python_sender",
            }
        if kind == "radar_event_batch":
            _, batch_items, batch_wait_ms = item
            return {
                "kind": "radar_event_batch",
                "at_unix_s": now,
                "batch_wait_ms": float(batch_wait_ms),
                "events": [
                    {
                        "iid": int(iid),
                        "icao": int(icao),
                        "arrival_us": float(arrival_us),
                        "signal_dbfs": signal_dbfs,
                    }
                    for _kind, arrival_us, iid, icao, signal_dbfs, _enqueue_mono, _df_type in batch_items
                ],
                "capture_source": "python_sender",
            }
        return None

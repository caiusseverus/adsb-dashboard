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

Settings wait in their own map, latest value per key, and go out before
anything else (until 15 Dec 2026 RESET_IID waited there too).  They are kept until written, so neither a full event
queue nor a lost connection can drop them.  Radar events are only useful while
fresh: those held through a disconnect are discarded and counted.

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
from collections import Counter, OrderedDict, deque
from collections.abc import Sequence
from pathlib import Path
from typing import Optional, Callable

import msgpack

from radar_queue import put_events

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
_SEND_QUEUE_POLL_TIMEOUT_S = 0.05
_EVENT_DIAGNOSTIC_SAMPLE_MAX = 4096
_DROP_RECENT_SAMPLE_MAX = 2048
_DROP_TOP_N = 8
_SNAPSHOT_PENDING_MAX = 4096

_RECEIVE_BUFFER_BYTES = 256 * 1024

_OUTBOUND_TYPE_LABELS = {
    P.MSG_BURST_FIRED: "BURST_FIRED",
    P.MSG_BURST_FIRED_BATCH: "BURST_FIRED_BATCH",
    P.MSG_FRAME_READY: "FRAME_READY",
    P.MSG_SNAPSHOT_RESP: "SNAPSHOT_RESP",
    P.MSG_HEALTH: "HEALTH",
    P.MSG_SITE_FIT: "SITE_FIT",
    P.MSG_RADAR_FINGERPRINT: "RADAR_FINGERPRINT",
    P.MSG_RADAR_SYNC: "RADAR_SYNC",
    P.MSG_SEARCH_STATUS: "SEARCH_STATUS",
}


def _percentile_summary(values: Sequence[float]) -> dict[str, float]:
    if not values:
        return {"p50": 0.0, "p95": 0.0, "max": 0.0}
    ordered = sorted(values)
    n = len(ordered)
    return {
        "p50": round(ordered[min(n - 1, int(n * 0.50))], 3),
        "p95": round(ordered[min(n - 1, int(n * 0.95))], 3),
        "max": round(ordered[-1], 3),
    }


def _int_percentile_summary(values: Sequence[int]) -> dict[str, int]:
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
    on_frame_ready: optional callback(dict) called for each received FRAME_READY from a code's own
      state.
    on_radar_frame: optional callback(dict) called for each FRAME_READY from a radar's lane (it
      carries the radar's id, ``ri``). Never passed to on_frame_ready, so that a code's frames and
      its radars' are not mixed; dropped, and counted, if not set.
      This is a diagnostic projection; Go retains production frame/FM ownership.
    on_snapshot: optional callback(dict) called for each received SNAPSHOT_RESP
      payload so Python can hydrate/reconcile mirrored Go state after reconnect.
    on_site_fit: optional callback(dict) called for each received SITE_FIT.
    on_radar_fingerprint: optional callback(dict) called for each received RADAR_FINGERPRINT.
    on_radar_sync: optional callback(dict) called for each received RADAR_SYNC.
    on_search_status: optional callback(dict) called for each received SEARCH_STATUS.
    """

    verified_model_configs: Optional[Callable[[], dict[str, object]]] = None

    def __init__(
        self,
        socket_path: str,
        on_burst_fired: Optional[Callable[[dict], None]] = None,
        on_frame_ready: Optional[Callable[[dict], None]] = None,
        on_radar_frame: Optional[Callable[[dict], None]] = None,
        on_snapshot: Optional[Callable[[dict], None]] = None,
        on_site_fit: Optional[Callable[[dict], None]] = None,
        on_radar_fingerprint: Optional[Callable[[dict], None]] = None,
        on_radar_sync: Optional[Callable[[dict], None]] = None,
        on_search_status: Optional[Callable[[dict], None]] = None,
        connect_timeout_s: float = 5.0,
        reconnect_delay_s: float = 2.0,
        replay_capture_path: Optional[str] = None,
        radar_event_batch_max: int = _RADAR_EVENT_BATCH_MAX,
        radar_event_batch_wait_s: float = _RADAR_EVENT_BATCH_WAIT_S,
        frame_ready_output_enabled: Optional[bool] = None,
        operational_refiner_enabled: Optional[bool] = None,
        clock_generation: Optional[Callable[[], tuple[str, int]]] = None,
        publication_lock=None,
    ):
        self._socket_path = socket_path
        self._on_burst_fired = on_burst_fired
        self._on_frame_ready = on_frame_ready
        self._on_radar_frame = on_radar_frame
        self._on_snapshot = on_snapshot
        self._on_site_fit = on_site_fit
        self._on_radar_fingerprint = on_radar_fingerprint
        self._on_radar_sync = on_radar_sync
        self._on_search_status = on_search_status
        self._clock_generation = clock_generation
        if clock_generation is not None and publication_lock is None:
            raise ValueError("clock_generation needs the decoder's publication_lock")
        self._publication_lock = publication_lock
        self._tagged_worker = False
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
        self._send_queue: queue.Queue = queue.Queue(maxsize=_SEND_QUEUE_MAX)
        self._stop_event = threading.Event()
        self._connected = threading.Event()

        self._pending_positions: OrderedDict[int, tuple] = OrderedDict()
        self._position_revision = 0
        self._position_reset_revision = 0
        self._position_seed_generation = 0
        self._pending_positions_lock = threading.Lock()
        # Settings and resets waiting to be written, in sending order.
        self._pending_control: dict[str, tuple] = {}
        self._pending_control_lock = threading.Lock()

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
        self._radar_events_write_failed_total = 0
        self._config_updates_seen_total = 0
        self._config_updates_queued_total = 0
        self._config_updates_sent_total = 0
        self._config_updates_dropped_total = 0
        self._config_updates_write_failed_total = 0
        self._frame_ready_output_configs_sent_total = 0
        self._operational_refiner_configs_sent_total = 0
        self._position_updates_seen = 0
        self._position_updates_coalesced = 0
        self._position_updates_sent = 0
        self._position_updates_dropped = 0
        self._position_updates_pending_max = 0
        self._position_upserts_refused_capacity = 0
        self._events_dropped = 0
        self._event_queue_depth_samples: deque[int] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._event_enqueue_to_send_age_ms_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._radar_event_batch_size_samples: deque[int] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._radar_event_batch_wait_ms_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._sender_loop_encode_time_us_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._sender_loop_write_time_us_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._radar_event_batch_write_time_us_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._sender_loop_write_time_per_event_us_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._dropped_by_iid: Counter[int] = Counter()
        self._dropped_by_df_type: Counter[str] = Counter()
        self._dropped_recent_iids: deque[int] = deque(maxlen=_DROP_RECENT_SAMPLE_MAX)
        self._dropped_sample_count = 0
        self._dropped_unknown_iid_count = 0
        self._sender_loop_errors = 0
        self._bursts_received = 0
        self._burst_fired_batches_received = 0
        self._burst_fired_batch_events_received = 0
        self._burst_fired_single_received = 0
        self._burst_fired_batch_handler_ms_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._burst_fired_event_effective_handler_ms_samples: deque[float] = deque(maxlen=_EVENT_DIAGNOSTIC_SAMPLE_MAX)
        self._frames_received = 0
        self._radar_frames_received = 0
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

    def _outstanding_events(self) -> int:
        # Includes events already removed from the queue for a socket write.
        with self._stats_lock:
            return (self._radar_events_seen_total - self._radar_events_sent_total
                    - self._radar_events_dropped_total - self._radar_events_write_failed_total)

    def stop(self) -> None:
        """Allow connected writes to finish before closing the socket."""
        deadline = time.monotonic() + 2.0
        while self.is_connected() and self._outstanding_events() > 0:
            if time.monotonic() >= deadline:
                break
            time.sleep(0.01)
        with self._stats_lock:
            self._stop_event.set()
        self._close_connection()
        if self._sender_thread:
            self._sender_thread.join(timeout=2.0)
        if self._receiver_thread:
            self._receiver_thread.join(timeout=2.0)
        self._discard_stale_events()
        if outstanding := self._outstanding_events():
            log.warning("Shutdown: %d radar events still unaccounted for", outstanding)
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
        self.send_radar_events([(arrival_us, iid, icao, signal_dbfs)])

    def send_radar_events(self, events: list[P.WorkerReply]) -> None:
        """Admit a worker batch without waiting for socket writes or free slots."""
        if not events:
            return
        stamp = time.monotonic()
        items = [("radar_event", *event[:4], stamp, "df11", *event[4:]) for event in events]
        with self._stats_lock:
            if self._stop_event.is_set():
                depth, accepted = self._send_queue.qsize(), 0
            else:
                depth, accepted = put_events(self._send_queue, items)
            dropped = len(items) - accepted
            self._radar_events_seen_total += len(items)
            self._radar_events_queued_total += accepted
            self._events_dropped += dropped
            self._radar_events_dropped_total += dropped
            self._event_queue_depth_samples.extend(range(depth + 1, depth + accepted + 1))
            if dropped:
                self._event_queue_depth_samples.extend([depth + accepted] * dropped)
                for item in items[accepted:]:
                    self._record_drop_attribution_locked(iid=item[2], df_type="df11")

    def send_position_update(
        self,
        icao: int,
        lat: float,
        lon: float,
        alt_ft: Optional[int],
        ts: float,
        *,
        provenance: dict | None = None,
    ) -> bool:
        """Coalesce latest position; return False if a new upsert would overflow."""
        return self._queue_position(icao, lat, lon, alt_ft, ts, provenance)

    def withdraw_position(self, icao: int) -> None:
        """Forget current position authority on the worker, not historical fixes."""
        self._queue_position(icao, None, None, None, 0.0, {})

    @property
    def position_seed_generation(self) -> int:
        with self._pending_positions_lock:
            return self._position_seed_generation

    def _reset_position_seed(self) -> None:
        """On a fresh socket the receiver starts with no current positions.
        Discard disconnected backlog; the publisher reseeds from live state.
        """
        with self._pending_positions_lock:
            pending = self._pending_positions
            stale = [icao for icao, item in pending.items() if len(item) > 5]
            for icao in stale:
                del pending[icao]
            with self._stats_lock:
                self._position_updates_dropped += len(stale)
            self._position_reset_revision = 0
            self._position_seed_generation += 1

    def _queue_position(self, icao, lat, lon, alt_ft, ts, provenance) -> bool:
        with self._pending_positions_lock:
            coalesced = icao in self._pending_positions
            dropped = 0
            if not coalesced and len(self._pending_positions) >= _PENDING_POSITIONS_MAX:
                if provenance is None:
                    self._pending_positions.popitem(last=False)
                    dropped = 1  # Legacy callers depend on existing bounded eviction.
                elif lat is not None:
                    # New upserts wait for drained slots; continuous overload
                    # must not trigger an endless whole-cache reset/reseed.
                    with self._stats_lock:
                        self._position_updates_seen += 1
                        self._position_updates_dropped += 1
                        self._position_upserts_refused_capacity += 1
                    return False
                else:
                    # Never silently drop a withdrawal. Clear the worker's
                    # current cache before sending survivors, then reseed.
                    dropped = len(self._pending_positions)
                    self._pending_positions.clear()
                    self._position_revision += 1
                    self._position_reset_revision = self._position_revision
                    self._position_seed_generation += 1

            item = (lat, lon, alt_ft, ts, time.time())
            if provenance is not None:
                self._position_revision += 1
                item += ({**provenance, "v": 1, "r": self._position_revision},)
            self._pending_positions[icao] = item
            if provenance is not None:
                self._pending_positions.move_to_end(icao)
            with self._stats_lock:
                self._position_updates_seen += 1
                self._position_updates_coalesced += int(coalesced)
                self._position_updates_dropped += dropped
                self._position_updates_pending_max = max(
                    self._position_updates_pending_max, len(self._pending_positions)
                )

        return True

    def send_config_update(self, key: str, value) -> None:
        """Queue one CONFIG_UPDATE. Latest value per key wins; never blocks."""
        with self._pending_control_lock:
            # Re-insert at the end, so a period learned after a reset follows it.
            self._pending_control.pop(key, None)
            self._pending_control[key] = ("config_update", key, value, time.monotonic())
        with self._stats_lock:
            self._config_updates_seen_total += 1
            self._config_updates_queued_total += 1

    # Until 15 Dec 2026 (stage 4b-4e) send_reset_iid queued RESET_IID, which
    # cleared a code's own sync in the worker. Nothing called it any more.

    def _drain_pending_control(self, wfile, generation: int) -> bool:
        """Send waiting settings and resets in order. False if the connection broke."""
        with self._pending_control_lock:
            waiting = list(self._pending_control.items())
        for key, item in waiting:
            try:
                payload = self._encode_item(item)
            except Exception:
                # It would fail again for ever and hold up everything behind it.
                log.exception("RadarCoreClient: discarded %s, it cannot be encoded", key)
                self._forget_control(key, item)
                with self._stats_lock:
                    self._sender_loop_errors += 1
                    self._events_dropped += 1
                    if item[0] == "config_update":
                        self._config_updates_dropped_total += 1
                continue
            try:
                with self._send_lock:
                    P.write_frame(wfile, payload)
            except (OSError, ValueError) as e:
                log.debug("RadarCoreClient: %s not sent, will retry: %s", key, e)
                with self._stats_lock:
                    if item[0] == "config_update":
                        self._config_updates_write_failed_total += 1
                self._drop_connection(generation)
                return False
            self._forget_control(key, item)
            if self._replay_capture is not None:
                self._replay_capture.record(item)
            with self._stats_lock:
                if item[0] == "config_update":
                    self._events_sent += 1
                self._record_send_metrics_locked(item)
        return True

    def _forget_control(self, key: str, item: tuple) -> None:
        with self._pending_control_lock:
            # A newer value may have replaced it while it was being sent.
            if self._pending_control.get(key) is item:
                del self._pending_control[key]

    def _discard_stale_events(self) -> None:
        """Discard the backlog at a bounded cutover, not concurrent new admissions."""
        discarded = []
        for _ in range(self._send_queue.qsize()):
            try:
                discarded.append(self._send_queue.get_nowait())
            except queue.Empty:
                break
        self._account_stale_events(discarded)

    def _account_stale_events(self, discarded: list[tuple]) -> None:
        if not discarded:
            return
        log.info("RadarCoreClient: discarded %d radar events held while disconnected", len(discarded))
        with self._stats_lock:
            self._events_dropped += len(discarded)
            self._radar_events_dropped_total += len(discarded)
            for item in discarded:
                self._record_drop_attribution_locked(iid=item[2], df_type=item[6])

    def _drain_pending_positions(self, wfile, generation: int) -> int | None:
        """Drain up to _POSITION_DRAIN_BATCH pending positions and send them.

        Returns the number sent, or None if the connection failed.  Called from the sender loop
        with priority over radar events, using the sender loop's already-open
        connection.
        """
        batch: list[tuple] = []
        with self._pending_positions_lock:
            reset = self._position_reset_revision
            self._position_reset_revision = 0
            for _ in range(min(len(self._pending_positions), _POSITION_DRAIN_BATCH)):
                icao, (lat, lon, alt_ft, pos_ts, _, *meta) = self._pending_positions.popitem(last=False)
                batch.append(("position_update", icao, lat, lon, alt_ft, pos_ts, *meta))

        if reset:
            try:
                with self._send_lock:
                    P.write_frame(wfile, P.config_update("POSITION_RESET_V1", reset))
                if self._replay_capture is not None:
                    self._replay_capture.record(("config_update", "POSITION_RESET_V1", reset, time.monotonic()))
            except (OSError, ValueError):
                with self._stats_lock:
                    self._position_updates_dropped += len(batch)
                self._drop_connection(generation)
                return None

        if not batch:
            return 0

        # Keep the same sequence of independently framed commands. One
        # bounded write avoids up to 256 socket calls before the next DF11 batch.
        try:
            framed = [(item, P.frame_bytes(self._encode_item(item))) for item in batch]
            with self._send_lock:
                # Commit to the write only after encoding. A newer command
                # or reset can supersede any tagged entry up to this point.
                with self._pending_positions_lock:
                    ready = [
                        (item, frame) for item, frame in framed
                        if len(item) == 6 or (
                            not self._position_reset_revision and item[1] not in self._pending_positions
                        )
                    ]
                P.write_all(wfile, b"".join(frame for _, frame in ready))
        except Exception as e:
            if not isinstance(e, (OSError, ValueError)):
                log.exception("RadarCoreClient: could not send positions")
            with self._stats_lock:
                self._position_updates_dropped += len(batch)
                self._sender_loop_errors += 1
            self._drop_connection(generation)
            return None

        with self._stats_lock:
            self._position_updates_sent += len(ready)
            self._position_updates_dropped += len(batch) - len(ready)
        if self._replay_capture is not None:
            for item, _ in ready:
                self._replay_capture.record(item)
        return len(ready)

    def is_connected(self) -> bool:
        return self._connected.is_set()

    def wait_until_connected(self, timeout_s: float) -> bool:
        return self._connected.wait(timeout=timeout_s)

    def stats(self) -> dict:
        # Never take this lock inside the stats lock: send_position_update takes
        # them in the opposite order.
        with self._pending_positions_lock:
            pending_count = len(self._pending_positions)
        with self._stats_lock:
            # Admission, socket handlers and status share this lock. Copy the
            # sample windows here, but never sort or aggregate them under it.
            depth_samples = tuple(self._event_queue_depth_samples)
            age_samples = tuple(self._event_enqueue_to_send_age_ms_samples)
            batch_size_samples = tuple(self._radar_event_batch_size_samples)
            batch_wait_samples = tuple(self._radar_event_batch_wait_ms_samples)
            encode_samples = tuple(self._sender_loop_encode_time_us_samples)
            write_samples = tuple(self._sender_loop_write_time_us_samples)
            batch_write_samples = tuple(self._radar_event_batch_write_time_us_samples)
            write_per_event_samples = tuple(self._sender_loop_write_time_per_event_us_samples)
            burst_batch_handler_samples = tuple(self._burst_fired_batch_handler_ms_samples)
            burst_event_effective_handler_samples = tuple(self._burst_fired_event_effective_handler_ms_samples)
            snapshot_rtt_samples = tuple(self._snapshot_rtt_ms_samples)
            recent_iids = tuple(self._dropped_recent_iids)
            dropped_by_iid = tuple(self._dropped_by_iid.items())
            outbound = tuple(
                (label, frames, self._outbound_bytes_received[label],
                 tuple(self._outbound_decode_ms_samples.get(label, ())),
                 tuple(self._outbound_handler_ms_samples.get(label, ())),
                 self._outbound_last_received_ts[label])
                for label, frames in self._outbound_frames_received.items()
            )
            now = time.time()
            queue_depth = self._send_queue.qsize()
            snapshot = {
                "events_sent": self._events_sent,
                "radar_events_seen_total": self._radar_events_seen_total,
                "radar_events_queued_total": self._radar_events_queued_total,
                "radar_events_sent_total": self._radar_events_sent_total,
                "radar_event_batches_sent": self._radar_event_batches_sent,
                "radar_events_dropped_total": self._radar_events_dropped_total,
                "radar_events_write_failed_total": self._radar_events_write_failed_total,
                "config_updates_seen_total": self._config_updates_seen_total,
                "config_updates_queued_total": self._config_updates_queued_total,
                "config_updates_sent_total": self._config_updates_sent_total,
                "config_updates_dropped_total": self._config_updates_dropped_total,
                "config_updates_write_failed_total": self._config_updates_write_failed_total,
                "frame_ready_output_configs_sent_total": self._frame_ready_output_configs_sent_total,
                "operational_refiner_configs_sent_total": self._operational_refiner_configs_sent_total,
                "position_updates_seen": self._position_updates_seen,
                "position_updates_coalesced": self._position_updates_coalesced,
                "position_updates_sent": self._position_updates_sent,
                "position_updates_dropped": self._position_updates_dropped,
                "position_updates_pending": pending_count,
                "position_updates_pending_max": self._position_updates_pending_max,
                "position_updates_pending_limit": _PENDING_POSITIONS_MAX,
                "position_upserts_refused_capacity": self._position_upserts_refused_capacity,
                "events_dropped": self._events_dropped,
                "sender_loop_errors": self._sender_loop_errors,
                "bursts_received": self._bursts_received,
                "burst_fired_batches_received": self._burst_fired_batches_received,
                "burst_fired_batch_events_received": self._burst_fired_batch_events_received,
                "burst_fired_single_received": self._burst_fired_single_received,
                "frames_received": self._frames_received,
                "radar_frames_received": self._radar_frames_received,
                "callback_errors": self._callback_errors,
                "connect_attempts": self._connect_attempts,
                "connected": self._connected.is_set(),
                "connection_generation": self._conn_generation,
                "latest_health": self._latest_health,
                "latest_health_age_s": (
                    round(now - self._latest_health_ts, 1)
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
                "latest_snapshot": self._latest_snapshot,
                "latest_snapshot_age_s": (
                    round(now - self._latest_snapshot_ts, 1)
                    if self._latest_snapshot_ts is not None else None
                ),
                "latest_snapshot_scope": self._latest_snapshot_scope,
                "latest_snapshot_mode": self._latest_snapshot_mode,
                "latest_full_snapshot_age_s": (
                    round(now - self._latest_full_snapshot_ts, 1)
                    if self._latest_full_snapshot_ts is not None else None
                ),
                "send_queue_depth": queue_depth,
                "event_queue_depth_current": queue_depth,
                "event_drop_policy": "drop_newest_on_full",
                "dropped_by_df_type": dict(self._dropped_by_df_type),
                "dropped_sample_count": self._dropped_sample_count,
                "dropped_unknown_iid_count": self._dropped_unknown_iid_count,
            }

        depth_summary = _int_percentile_summary(depth_samples)
        age_summary = _percentile_summary(age_samples)
        batch_size_summary = _int_percentile_summary(batch_size_samples)
        batch_wait_summary = _percentile_summary(batch_wait_samples)
        encode_summary = _percentile_summary(encode_samples)
        write_summary = _percentile_summary(write_samples)
        batch_write_summary = _percentile_summary(batch_write_samples)
        write_per_event_summary = _percentile_summary(write_per_event_samples)
        burst_batch_handler_summary = _percentile_summary(burst_batch_handler_samples)
        burst_event_effective_handler_summary = _percentile_summary(burst_event_effective_handler_samples)
        snapshot_rtt_summary = _percentile_summary(snapshot_rtt_samples)
        outbound_receive = {
            label: {
                "frames_total": frames,
                "bytes_total": bytes_total,
                "decode_ms": _percentile_summary(decode),
                "handler_ms": _percentile_summary(handler),
                "last_received_age_s": round(now - last_received, 3),
            }
            for label, frames, bytes_total, decode, handler, last_received in sorted(outbound)
        }
        snapshot.update({
            "burst_fired_batch_handler_ms": burst_batch_handler_summary,
            "burst_fired_event_effective_handler_ms": burst_event_effective_handler_summary,
            "snapshot_rtt_ms": snapshot_rtt_summary,
            "outbound_receive": outbound_receive,
            "event_queue_depth_p50": depth_summary["p50"],
            "event_queue_depth_p95": depth_summary["p95"],
            "event_queue_depth_max": depth_summary["max"],
            "event_enqueue_to_send_age_ms_p50": age_summary["p50"],
            "event_enqueue_to_send_age_ms_p95": age_summary["p95"],
            "event_enqueue_to_send_age_ms_max": age_summary["max"],
            "radar_event_batch_size_p50": batch_size_summary["p50"],
            "radar_event_batch_size_p95": batch_size_summary["p95"],
            "radar_event_batch_size_max": batch_size_summary["max"],
            "radar_event_batch_wait_ms_p50": batch_wait_summary["p50"],
            "radar_event_batch_wait_ms_p95": batch_wait_summary["p95"],
            "sender_loop_encode_time_us_p50": encode_summary["p50"],
            "sender_loop_encode_time_us_p95": encode_summary["p95"],
            "sender_loop_write_time_us_p50": write_summary["p50"],
            "sender_loop_write_time_us_p95": write_summary["p95"],
            "radar_event_batch_write_time_us_p50": batch_write_summary["p50"],
            "radar_event_batch_write_time_us_p95": batch_write_summary["p95"],
            "radar_event_batch_write_time_us_max": batch_write_summary["max"],
            "sender_loop_write_time_per_event_us_p50": write_per_event_summary["p50"],
            "sender_loop_write_time_per_event_us_p95": write_per_event_summary["p95"],
            "dropped_by_iid": dict(sorted(dropped_by_iid)),
            "dropped_recent_iids_top_n": [
                {"iid": iid, "drops": count}
                for iid, count in Counter(recent_iids).most_common(_DROP_TOP_N)
            ],
        })
        return snapshot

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
        """The sender owns connecting; the reader never replaces its socket."""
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
            # Buffered: every unbuffered read gives up the interpreter lock, and on a
            # busy Pi waiting to get it back twice per message leaves the reader behind.
            self._rfile = sock.makefile("rb", buffering=_RECEIVE_BUFFER_BYTES)
            self._wfile = sock.makefile("wb", buffering=0)
            if self._conn_generation:
                self._discard_reconnect_backlog()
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

    def _discard_reconnect_backlog(self) -> None:
        # Called by the sole connector before publishing the new connection.
        self._discard_stale_events()
        self._reset_position_seed()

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

        # Shut down first: closing a buffered file waits for a read in progress.
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        for f in (rfile, wfile):
            if f is not None:
                try:
                    f.close()
                except OSError:
                    pass
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

    def _sender_loop(self) -> None:
        """Keep the sender running: no error may end this thread."""
        while not self._stop_event.is_set():
            try:
                self._run_sender()
            except Exception:
                log.exception("RadarCoreClient: sender error; reconnecting")
                with self._stats_lock:
                    self._sender_loop_errors += 1
                self._drop_connection()
                self._stop_event.wait(self._reconnect_delay_s)

    def _run_sender(self) -> None:
        """Write framed msgpack to the socket until stopped.

        Each iteration sends waiting settings and resets, then up to
        _POSITION_DRAIN_BATCH pending positions, then one batch of radar events.
        """
        next_snapshot_ts = time.monotonic() + _SNAPSHOT_INTERVAL_S
        snapshot_generation = 0
        while not self._stop_event.is_set():
            conn = self._ensure_connection()
            if conn is None:
                time.sleep(self._reconnect_delay_s)
                continue
            generation, _rfile, wfile = conn

            if not self._drain_pending_control(wfile, generation):
                next_snapshot_ts = time.monotonic() + _SNAPSHOT_INTERVAL_S
                continue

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
            if self._drain_pending_positions(wfile, generation) is None:
                continue

            send_item = self._next_send_item()
            if send_item is None:
                continue
            batch_items, batch_wait_ms = self._collect_radar_event_batch(send_item)
            if not self._connected.is_set():
                # The reader saw EOF while the sender waited for a batch. It
                # cannot reconnect independently, so none belongs on this socket.
                self._account_stale_events(batch_items)
                continue
            if len(batch_items) > 1:
                send_item = ("radar_event_batch", batch_items, batch_wait_ms)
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
                        self._events_sent += len(batch_items)
                        self._sender_loop_encode_time_us_samples.append(round(encode_us, 3))
                        self._sender_loop_write_time_us_samples.append(round(write_us, 3))
                        if send_item[0] == "radar_event_batch":
                            batch_size = len(batch_items)
                            self._radar_event_batches_sent += 1
                            self._radar_event_batch_write_time_us_samples.append(round(write_us, 3))
                            self._sender_loop_write_time_per_event_us_samples.append(round(write_us / float(max(1, batch_size)), 3))
                        self._sample_event_queue_depth_locked()
                        self._record_send_metrics_locked(send_item)
            except Exception as e:
                expected = isinstance(e, (OSError, ValueError))
                log.log(logging.DEBUG if expected else logging.ERROR,
                        "RadarCoreClient: send error: %s", e, exc_info=not expected)
                # The events have left the queue and are not retried, so they are lost.
                with self._stats_lock:
                    self._radar_events_write_failed_total += len(batch_items)
                    if not expected:
                        self._sender_loop_errors += 1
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
            if include_operational and self.verified_model_configs is not None:
                for key, model in self.verified_model_configs().items():
                    with self._send_lock:
                        P.write_frame(wfile, P.config_update(key, model))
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
            return self._send_queue.get(timeout=_SEND_QUEUE_POLL_TIMEOUT_S)
        except queue.Empty:
            return None

    def _receiver_loop(self) -> None:
        """Read BURST_FIRED and other outbound messages from radar-core."""
        while not self._stop_event.is_set():
            self._connected.wait(self._reconnect_delay_s)
            with self._conn_lock:
                generation, rfile = self._conn_generation, self._rfile
            if rfile is None:
                continue

            try:
                payload = P.read_frame(rfile)
            # ValueError: the sender closed the file between two reads.
            except (OSError, EOFError, ValueError, P.FrameTooLargeError) as e:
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

    def reset_timing(self) -> None:
        """Called by the decoder under the shared publication lock."""
        with self._stats_lock:
            self._latest_snapshot = self._latest_snapshot_ts = None
            self._latest_snapshot_scope = self._latest_snapshot_mode = None
            self._latest_full_snapshot = self._latest_full_snapshot_ts = None

    def _current_result(self, d: dict) -> bool:
        """Called under the publication lock. After seeing an epoch-aware
        worker, fail closed on untagged output, even after socket reconnects.
        Downgrading to a legacy worker requires restarting this client too.
        """
        if self._clock_generation is None:
            return True
        tag = d.get("cg")
        if tag is None:
            return not self._tagged_worker
        self._tagged_worker = True
        return isinstance(tag, dict) and (tag.get("src"), tag.get("epoch")) == self._clock_generation()

    def _handle_outbound(self, d: dict) -> None:
        # The critical section covers the actual in-memory store mutations,
        # never socket reads, database writes or an aircraft-state lookup.
        if self._publication_lock is None or d.get("t") == P.MSG_HEALTH:
            self._dispatch_outbound(d)
        else:
            with self._publication_lock:
                self._dispatch_outbound(d)

    def _dispatch_outbound(self, d: dict) -> None:
        msg_type = d.get("t")
        if msg_type in (P.MSG_FRAME_READY, P.MSG_SITE_FIT, P.MSG_RADAR_FINGERPRINT,
                        P.MSG_RADAR_SYNC, P.MSG_SEARCH_STATUS) and not self._current_result(d):
            return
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
        # Until 15 Dec 2026 (stage 4b-4e) IID_STATE, each code's own sync, was
        # counted and handed to on_iid_state here; the worker no longer sends it.
        elif msg_type == P.MSG_FRAME_READY and d.get("ri"):
            # A radar lane's frame (stage 4b-1 of retiring the code-level sync).
            with self._stats_lock:
                self._radar_frames_received += 1
            if self._on_radar_frame:
                try:
                    self._on_radar_frame(d)
                except Exception:
                    with self._stats_lock:
                        self._callback_errors += 1
                    log.debug("RadarCoreClient: radar FRAME_READY callback failed", exc_info=True)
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
            if snapshot_payload.get("snapshot_scope") != "error" and not self._current_result(snapshot_payload):
                with self._stats_lock:
                    self._snapshot_pending.pop(req_id, None)
                return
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
        elif msg_type == P.MSG_SITE_FIT:
            if self._on_site_fit:
                try:
                    self._on_site_fit(d)
                except Exception:
                    with self._stats_lock:
                        self._callback_errors += 1
                    log.warning("RadarCoreClient: SITE_FIT callback failed", exc_info=True)
        elif msg_type == P.MSG_RADAR_FINGERPRINT:
            if self._on_radar_fingerprint:
                try:
                    self._on_radar_fingerprint(d)
                except Exception:
                    with self._stats_lock:
                        self._callback_errors += 1
                    log.warning("RadarCoreClient: RADAR_FINGERPRINT callback failed", exc_info=True)
        elif msg_type == P.MSG_RADAR_SYNC:
            if self._on_radar_sync:
                try:
                    self._on_radar_sync(d)
                except Exception:
                    with self._stats_lock:
                        self._callback_errors += 1
                    log.warning("RadarCoreClient: RADAR_SYNC callback failed", exc_info=True)
        elif msg_type == P.MSG_SEARCH_STATUS:
            if self._on_search_status:
                try:
                    self._on_search_status(d)
                except Exception:
                    with self._stats_lock:
                        self._callback_errors += 1
                    log.warning("RadarCoreClient: SEARCH_STATUS callback failed", exc_info=True)
        # Other types silently ignored in shadow mode.

    def _handle_burst_fired_event(self, d: dict, *, from_batch: bool) -> None:
        if not self._current_result(d):
            return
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
            return P.radar_event(*item[1:5], *item[7:])
        elif kind == "radar_event_batch":
            _, batch_items, _batch_wait_ms = item
            events = [(*event[1:5], *event[7:]) for event in batch_items]
            return P.radar_event_batch(events, batch_created_ts=time.time())
        elif kind == "position_update":
            _, icao, lat, lon, alt_ft, ts, *meta = item
            if lat is None:
                # A separate operation cannot be misdecoded as (0,0) by an
                # older worker, which ignores this settings key and uses TTL.
                return P.config_update("POSITION_WITHDRAW_V1", {"c": icao, "r": meta[0]["r"]})
            return P.position_update(icao, lat, lon, alt_ft, ts, *meta)
        elif kind == "config_update":
            _, key, value, _enqueue_mono = item
            return P.config_update(key, value)
        return None

    def _sample_event_queue_depth_locked(self) -> None:
        self._event_queue_depth_samples.append(self._send_queue.qsize())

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
            self._radar_events_sent_total += 1
        elif kind == "radar_event_batch":
            batch_items = item[1]
            batch_wait_ms = float(item[2])
            self._radar_event_batch_size_samples.append(len(batch_items))
            self._radar_event_batch_wait_ms_samples.append(round(batch_wait_ms, 3))
            now_mono = time.monotonic()
            for radar_item in batch_items:
                enqueue_mono = float(radar_item[5])
                age_ms = max(0.0, (now_mono - enqueue_mono) * 1000.0)
                self._event_enqueue_to_send_age_ms_samples.append(round(age_ms, 3))
            self._radar_events_sent_total += len(batch_items)
        elif kind == "config_update":
            enqueue_mono = float(item[3])
            age_ms = max(0.0, (time.monotonic() - enqueue_mono) * 1000.0)
            self._event_enqueue_to_send_age_ms_samples.append(round(age_ms, 3))
            self._config_updates_sent_total += 1

    def _collect_radar_event_batch(self, first_item: tuple) -> tuple[list[tuple], float]:
        batch_items = [first_item]
        start_mono = time.monotonic()
        deadline = start_mono + self._radar_event_batch_wait_s

        while len(batch_items) < self._radar_event_batch_max:
            if time.monotonic() >= deadline:
                break
            if self._has_pending_positions():
                break
            try:
                batch_items.append(self._send_queue.get_nowait())
            except queue.Empty:
                break
        wait_ms = max(0.0, (time.monotonic() - start_mono) * 1000.0)
        return batch_items, round(wait_ms, 3)

    def _has_pending_positions(self) -> bool:
        with self._pending_positions_lock:
            return bool(self._pending_positions or self._position_reset_revision)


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
            _, icao, lat, lon, alt_ft, ts, *meta = item
            if lat is None:
                return {
                    "kind": "config_update", "at_unix_s": now,
                    "key": "POSITION_WITHDRAW_V1", "value": {"c": icao, "r": meta[0]["r"]},
                    "capture_source": "python_sender",
                }
            return {
                "kind": "position_update",
                "at_unix_s": now,
                "icao": int(icao),
                "lat": float(lat),
                "lon": float(lon),
                "alt_ft": alt_ft,
                "ts": float(ts),
                **({"provenance": meta[0]} if meta else {}),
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
        if kind == "radar_event":
            _, arrival_us, iid, icao, signal_dbfs, _enqueue_mono, _df_type, *clock = item
            return {
                "kind": "radar_event",
                "at_unix_s": now,
                "iid": int(iid),
                "icao": int(icao),
                "arrival_us": float(arrival_us),
                "signal_dbfs": signal_dbfs,
                **({"clock": clock[0]} if clock else {}),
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
                        **({"clock": clock[0]} if clock else {}),
                    }
                    for _kind, arrival_us, iid, icao, signal_dbfs, _enqueue_mono, _df_type, *clock in batch_items
                ],
                "capture_source": "python_sender",
            }
        return None

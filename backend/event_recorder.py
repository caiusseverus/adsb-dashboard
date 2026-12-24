"""Single consumer for event changes. Keep unacknowledged writes across retries."""

import asyncio
import logging
import math
import threading
import time
from collections import deque

from fastapi import Query

import config
from beast_clock import TICKS_PER_S
import notifications
from db import fault_reason

log = logging.getLogger(__name__)
# Allow a busy decoder to finish its current batch without letting a stalled
# decoder strand the periodic sampler in the executor or block the event loop.
_STATE_READ_TIMEOUT_S = 0.1


class EventRecorder:
    def __init__(self, state, db):
        self.state = state
        self.db = db
        self.tracks = {}
        self._track_measurements = {}
        self.track_lock = threading.Lock()
        self.pending = {}
        self.windows = {}
        self.cursor = {}
        self.task = None
        self.alerts = set()
        self.write_failures = 0
        self.last_error = self.last_write_ts = None

    async def restore(self):
        rows = await asyncio.to_thread(self.db.open_events)
        ended = await asyncio.to_thread(self.db.ended_emergencies)
        self.state.restore_events(rows + ended, time.time())
        self.windows.update({row["event_key"]: row for row in rows})

    def start(self):
        self.stop = asyncio.Event()
        self.sampler = asyncio.create_task(self._sample_loop(), name="event-track-sampler")
        self.task = asyncio.create_task(self._run(), name="event-recorder")

    async def _sample_loop(self):
        # Keep sampling even when a database flush is slow or no browser is open.
        while not self.stop.is_set():
            started = time.monotonic()
            try:
                await asyncio.to_thread(self._sample_positions, lock_timeout=_STATE_READ_TIMEOUT_S)
            except Exception:
                log.exception("Event position sampling failed")
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=max(0, started + 1 - time.monotonic()))
            except TimeoutError:
                pass

    @staticmethod
    def _track_timestamp(ac, track, previous):
        """Capture each fix once and preserve same-epoch receiver intervals.

        Event/CSV tracks need a stable, strictly ordered UTC axis (also used
        as a DB key). Anchor each compatible receiver timeline to its first
        displayed estimate; later clock-fit revisions must not collapse or
        reverse already sampled fixes. The live snapshot keeps raw estimates.
        Without a shared clock, use advancing wall estimates.
        """
        ts = ac["last_pos_ts"]
        seq = ac.get("position_sequence")
        epoch = ac.get("position_receiver_epoch")
        ticks = ac.get("position_receiver_ticks")
        current = (ts, seq, epoch, ticks)
        if not track:
            return ts, current
        prev_ts, prev_seq, prev_epoch, prev_ticks = previous or (track[-1][0], None, None, None)
        if (seq is not None and seq == prev_seq and epoch == prev_epoch and ticks == prev_ticks
                and (ticks is not None or ts == prev_ts)):
            return None, previous
        if ticks is not None and prev_ticks is not None and epoch == prev_epoch:
            elapsed = (ticks - prev_ticks) / TICKS_PER_S
            if elapsed <= 0:
                return None, previous
            prev_export = track[-1][0]
            # When the elapsed tick interval is smaller than one UTC float
            # step, give the DB key the smallest possible ordered increment.
            return max(prev_export + elapsed, math.nextafter(prev_export, math.inf)), current
        if ts <= prev_ts:
            return None, previous
        return max(ts, track[-1][0] + (ts - prev_ts)), current

    def _sample_positions(self, *, lock_timeout: float | None = None):
        if self.task is not None and self.stop.is_set():
            return
        positions = (self.state.get_positions_snapshot() if lock_timeout is None
                     else self.state.get_positions_snapshot(lock_timeout=lock_timeout))
        # Five minutes allows a late threat identification to recover pre-RA fixes.
        cutoff = time.time() - 300
        with self.track_lock:
            for ac in positions:
                ts = ac["last_pos_ts"]
                if not ac["pos_confident"] or not ts or ts < cutoff:
                    continue
                icao = ac["icao"]
                track = self.tracks.setdefault(icao, deque(maxlen=301))
                export_ts, measurement = self._track_timestamp(ac, track, self._track_measurements.get(icao))
                if export_ts is not None:
                    track.append((export_ts, ac["lat"], ac["lon"], ac["altitude"]))
                    self._track_measurements[icao] = measurement
            for icao, track in list(self.tracks.items()):
                while track and track[0][0] < cutoff:
                    track.popleft()
                if not track:
                    del self.tracks[icao]
                    self._track_measurements.pop(icao, None)

    async def _run(self):
        while not self.stop.is_set():
            # The decoder may hold its lock while stalled. Periodic event
            # work must never stop the event loop from entering shutdown.
            await self.flush(periodic=True)
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=2)
            except TimeoutError:
                pass

    def stop_collecting(self):
        if self.task is not None:
            self.stop.set()

    async def shutdown(self, *, drain_state: bool = True):
        # Allow in-flight SQLite work to finish before any final drain.
        self.stop_collecting()
        if self.task is not None:
            await asyncio.gather(self.task, self.sampler)
        for attempt in range(3):
            if await self.flush(drain_state=drain_state):
                break
            await asyncio.sleep(0.2 * (attempt + 1))
        else:
            log.error("Event recorder shutdown with %d unsaved events", len(self.pending))
        if self.alerts:
            await asyncio.gather(*self.alerts)

    async def health(self) -> dict:
        return {
            **self.state.event_diagnostics(),
            "ingest_mode": config.INGEST_MODE,
            "running": self.task is not None and not self.task.done(),
            "pending_writes": len(self.pending),
            "write_failures": self.write_failures,
            "last_error": self.last_error,
            "last_write_ts": self.last_write_ts,
            "retention_days": config.EVENT_RETENTION_DAYS,
        }

    async def summary(self, days: int = Query(30, ge=1, le=365)) -> dict:
        return await asyncio.to_thread(self.db.query_event_summary, days)

    def _periodic_event_drain(self, now):
        if self.stop.is_set():
            return []
        return self.state.drain_event_updates(now, lock_timeout=_STATE_READ_TIMEOUT_S)

    async def flush(self, *, drain_state: bool = True, periodic: bool = False) -> bool:
        now = time.time()
        try:
            if not drain_state:
                updates = ()
            elif periodic:
                updates = await asyncio.to_thread(self._periodic_event_drain, now)
            else:
                updates = self.state.drain_event_updates(now)
            for row in updates:
                key = row["event_key"]
                if self.pending.get(key, {}).get("notify"):
                    row["notify"] = True
                self.pending[key] = row
            if self.pending:
                batch = list(self.pending.values())
                await asyncio.to_thread(self.db.upsert_events, batch)
                self.windows.update(self.pending)
                self.pending.clear()
                self.last_write_ts = time.time()
                for row in batch:
                    if row.get("notify"):
                        # Photo, email and push services can take seconds to respond.
                        alert = asyncio.create_task(asyncio.to_thread(self._notify, row))
                        self.alerts.add(alert)
                        alert.add_done_callback(self.alerts.discard)
            if self.windows:
                await asyncio.to_thread(self._save_tracks, now)
            self.last_error = None
            return True
        except Exception as exc:
            self.write_failures += 1
            self.last_error = fault_reason(exc)
            log.exception("Event recorder will retry")
            return False

    @staticmethod
    def _notify(row):
        try:
            if row["kind"] == "squawk":
                notifications.notify_emergency_squawk(
                    row["icao"], row["squawk"], row.get("callsign"), row.get("altitude"),
                    row.get("operator"), event_key=row["event_key"])
            else:
                notifications.notify_acas(
                    row["icao"], row["ra_description"], bool(row["ra_corrective"]),
                    row.get("registration"), row.get("operator"), row.get("altitude"),
                    row.get("range_nm"), event_key=row["event_key"])
        except Exception:
            log.exception("Event saved but notification failed")

    def _save_tracks(self, now):
        """Keep two minutes either side, using the existing rolling position history."""
        for key, row in list(self.windows.items()):
            end = (row.get("code_change_ts") or row["ts_last"]) + 120
            aircraft = {row["icao"]}
            if row.get("threat_icao"):
                aircraft.add(row["threat_icao"])
            with self.track_lock:
                tracks = {icao: tuple(self.tracks.get(icao, ())) for icao in aircraft}
            points = []
            for icao, samples in tracks.items():
                since = self.cursor.get((key, icao), 0)
                points.extend((key, icao, ts, lat, lon, altitude)
                              for ts, lat, lon, altitude in samples
                              if since < ts and row["ts"] - 120 <= ts <= end)
            if points:
                self.db.write_event_tracks(points)
                for _, icao, ts, *_ in points:
                    self.cursor[key, icao] = ts
            if now > end:
                del self.windows[key]
                for icao in aircraft:
                    self.cursor.pop((key, icao), None)

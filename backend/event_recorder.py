"""Single consumer for event changes. Keep unacknowledged writes across retries."""

import asyncio
import logging
import threading
import time
from collections import deque

from fastapi import Query

import config
import notifications

log = logging.getLogger(__name__)


class EventRecorder:
    def __init__(self, state, db):
        self.state = state
        self.db = db
        self.tracks = {}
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
        self.state.restore_events(rows, time.time())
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
                await asyncio.to_thread(self._sample_positions)
            except Exception:
                log.exception("Event position sampling failed")
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=max(0, started + 1 - time.monotonic()))
            except TimeoutError:
                pass

    def _sample_positions(self):
        positions = self.state.get_positions_snapshot()
        # Five minutes allows a late threat identification to recover pre-RA fixes.
        cutoff = time.time() - 300
        with self.track_lock:
            for ac in positions:
                ts = ac["last_pos_ts"]
                if not ac["pos_confident"] or not ts or ts < cutoff:
                    continue
                track = self.tracks.setdefault(ac["icao"], deque(maxlen=301))
                # Preserve fix time. Repeated snapshots are not new observations.
                if not track or ts > track[-1][0]:
                    track.append((ts, ac["lat"], ac["lon"], ac["altitude"]))
            for icao, track in list(self.tracks.items()):
                while track and track[0][0] < cutoff:
                    track.popleft()
                if not track:
                    del self.tracks[icao]

    async def _run(self):
        while not self.stop.is_set():
            await self.flush()
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=2)
            except TimeoutError:
                pass

    async def shutdown(self):
        # Allow in-flight SQLite work to finish before the final drain.
        if self.task:
            self.stop.set()
            await asyncio.gather(self.task, self.sampler)
        for attempt in range(3):
            if await self.flush():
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

    async def flush(self) -> bool:
        now = time.time()
        try:
            for row in self.state.drain_event_updates(now):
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
            self.last_error = f"{type(exc).__name__} while saving events. Retrying."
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

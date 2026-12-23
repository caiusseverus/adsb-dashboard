"""What the backend still keeps of each code (interrogator id): its stored ``radar_iids`` row.

Until 15 Dec 2026 (stage 4b-4d of retiring the code-level sync) ``radar/sweep.py``'s RadarState
kept a full model per code: the worker's IID_STATE and snapshots, the code's frames and burst
timeline, its period re-estimated every 30 s, its fitted place and beam origin, and the verified
period it sent back to seed the worker. Each radar now syncs on its own lane in the worker, so all
of that went. What is left of a code is:

- the operator's unresolvable mark, shown in the codes list (Actions modal: mark / clear);
- a copy of its radar's pin, which ``_adopt_code_pins`` in main.py reads at start to give old code
  pins to their radars, so it is kept in line with the radars' pins;
- passing the DF11 replies decoded by AircraftState on to the worker.

The rows are written column by column (see ``StatsDB.set_radar_iid_unresolvable`` and
``set_radar_iid_pin``); every other column keeps what was stored before.
"""
from __future__ import annotations

import logging
import threading
import time
from typing import Callable, Optional

from beast_clock import TICKS_PER_US, RadarReply, WorkerReply

from .models import RadarIID

log = logging.getLogger(__name__)

# (arrival_us, iid, icao, dBFS) -> the worker's event queue; set by main.py.
EventSink = Callable[[float, int, int, Optional[float]], None]


class CodeModels:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._models: dict[int, RadarIID] = {}
        self.radar_core_event_sink: EventSink | None = None
        self.radar_core_batch_sink: Callable[[list[WorkerReply]], None] | None = None
        self._sink_failures = 0

    # -- stored rows --------------------------------------------------------------------------

    def load(self, rows: list[dict]) -> None:
        """Take the stored rows at start (only the columns still read)."""
        with self._lock:
            for row in rows:
                iid = int(row["iid"])
                self._models[iid] = RadarIID(
                    iid=iid,
                    resolution_mode=row.get("resolution_mode") or "auto",
                    manual_lat=row.get("manual_lat"),
                    manual_lon=row.get("manual_lon"),
                    manual_note=row.get("manual_note"),
                    manual_updated_ts=row.get("manual_updated_ts"),
                    unresolvable_reason=row.get("unresolvable_reason"),
                    unresolvable_updated_ts=row.get("unresolvable_updated_ts"),
                )
        log.info("CodeModels: loaded %d stored codes", len(rows))

    def all(self) -> dict[int, RadarIID]:
        with self._lock:
            return dict(self._models)

    def get(self, iid: int) -> RadarIID | None:
        with self._lock:
            return self._models.get(iid)

    def _model_locked(self, iid: int) -> RadarIID:
        model = self._models.get(iid)
        if model is None:
            model = RadarIID(iid=iid)
            self._models[iid] = model
        return model

    def mark_unresolvable(self, iid: int, reason: str, updated_ts: float) -> RadarIID:
        with self._lock:
            model = self._model_locked(iid)
            model.resolution_mode = "locked_unresolvable"
            model.unresolvable_reason = reason
            model.unresolvable_updated_ts = updated_ts
            return model

    def clear_unresolvable(self, iid: int) -> tuple[bool, RadarIID | None]:
        with self._lock:
            model = self._models.get(iid)
            if model is None:
                return False, None
            model.resolution_mode = "auto"
            model.unresolvable_reason = None
            model.unresolvable_updated_ts = None
            return True, model

    def set_pin(self, iid: int, lat: float | None, lon: float | None, note: str | None) -> RadarIID:
        """Set (or, with lat None, clear) the code's copy of its radar's pin."""
        with self._lock:
            model = self._model_locked(iid)
            model.manual_lat = lat
            model.manual_lon = None if lat is None else lon
            model.manual_note = None if lat is None else note
            model.manual_updated_ts = None if lat is None else time.time()
            return model

    def memory_stats(self) -> dict:
        with self._lock:
            return {"models": len(self._models), "worker_sink_failures": self._sink_failures}

    # -- DF11 replies -------------------------------------------------------------------------

    def on_df11_batch(self, events: list[RadarReply]) -> None:
        """Pass DF11 events decoded by AircraftState, (ticks, iid, icao, dBFS[, clock]), to the worker.

        ``ticks`` is BeastClock time and not the receiver's own counter, so it runs on through a
        counter wrap or a receiver restart. iid 0 (no interrogator code) is not passed on.
        """
        sink = self.radar_core_event_sink
        batch_sink = self.radar_core_batch_sink
        if not events or (sink is None and batch_sink is None):
            return
        try:
            replies: list[WorkerReply] = []
            for event in events:
                ticks, iid, addr, dbfs = event[:4]
                if iid:
                    reply = (ticks / TICKS_PER_US, iid, int(addr, 16) if isinstance(addr, str) else addr, dbfs)
                    replies.append((*reply, event[4]) if len(event) == 5 else reply)
            if batch_sink is not None:
                if replies:
                    batch_sink(replies)
            else:
                for reply in replies:
                    sink(*reply[:4])  # legacy single-event callback
        except Exception:
            self._sink_failures += 1
            if self._sink_failures == 1 or self._sink_failures % 1000 == 0:  # not once per batch
                log.warning("CodeModels: could not pass DF11 events to the radar worker (%d times)",
                            self._sink_failures, exc_info=True)

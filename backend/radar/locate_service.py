"""Aircraft location as a whole: its switch, its input from the radar worker and its solver."""
from __future__ import annotations

import logging
import re
import threading

import config
from db import stats_db

from .locate_record import WaitingChecks
from .observation_transport import ObservationReceiver
from .pair_place import PairBlocks
from .pulse_place import PlaceBlocks

log = logging.getLogger(__name__)


class LocateService:
    """Runs while the switch in Settings is on. Off, there is no input socket, so the worker sends nothing."""

    def __init__(self, aircraft, *, has_worker: bool, radars=None):
        """radars: gives the list of radars by code (RadarTracks.radar_lists)."""
        self.locator = None
        self.checks = WaitingChecks()   # kept here, so that what a stopped locator found is still saved
        self.enabled = False
        self._watched: frozenset[int] = frozenset()
        self._aircraft = aircraft
        self._has_worker = has_worker
        self._radars = radars
        self._input = None
        self._failed = False
        self._lock = threading.Lock()

    def load(self) -> None:
        self.enabled = stats_db.get_localise_enabled()
        self.apply()
        self.read_watchlist()

    def read_watchlist(self) -> None:
        """Called again each minute. The aircraft on it are placed before others."""
        listed = [row["icao"] or "" for row in stats_db.get_notify_watchlist()]
        watched = frozenset(int(icao, 16) for icao in listed if re.fullmatch("[0-9A-Fa-f]{6}", icao))
        with self._lock:  # or a locator starting now could keep the list from before
            self._watched = watched
            if self.locator is not None:
                self.locator.watched = watched

    def set_enabled(self, enabled: bool) -> None:
        with self._lock:  # all of it, or two requests at once could leave it running with Off saved
            stats_db.set_localise_enabled(enabled)
            self.enabled = enabled
            self._apply()

    def apply(self) -> None:
        """Start or stop as the switch says. Called again each minute: the receiver location can come late,
        and the input can fail."""
        with self._lock:
            self._apply()

    def _apply(self) -> None:
        if self.locator is not None and not self._input.stats()["running"]:
            log.error("Aircraft location lost its input; starting again")
            self._stop()
        if not self.enabled:
            self._stop()
        elif self.locator is None and self._has_worker and _receiver() is not None:
            self._start()

    def receiver_moved(self) -> None:
        """Start again from the new place: the solver works around the receiver it was started with."""
        with self._lock:
            self._stop()
            self._apply()

    def close(self) -> None:
        with self._lock:
            self.enabled = False
            self._stop()

    def _start(self) -> None:
        from .aircraft_locator import AircraftLocator
        locator = AircraftLocator(self._aircraft, _receiver(), self.checks)
        locator.watched = self._watched
        try:
            locator.core.pulses.load(stats_db.pulse_sequences())
        except Exception:
            log.exception("Saved pulse sequences could not be read; learning them again")
        if config.RECORD_RADAR_PLACES:
            locator.core.radar_places = PlaceBlocks(_receiver())
        if config.RECORD_PAIR_PLACES and self._radars:
            locator.core.pair_places = PairBlocks(_receiver(), self._radars)
        source = ObservationReceiver(config.localise_socket(), self._aircraft, store=locator.core.store)
        source.start()
        self._failed = not source.stats()["running"]
        if self._failed:
            return
        locator.start()
        self._input, self.locator = source, locator
        log.info("Aircraft location is on")

    def _stop(self) -> None:
        source, locator = self._input, self.locator
        self._input = self.locator = None
        self._failed = False
        if locator is not None:
            source.stop()
            locator.stop()
            log.info("Aircraft location is off")

    def reason(self) -> str | None:
        """Why nothing is being located; None while it runs."""
        if not self.enabled:
            return "off"
        if not self._has_worker:
            return "no_radar_worker"
        if _receiver() is None:
            return "no_receiver_position"
        return "failed" if self._failed else None if self.locator else "starting"


def _receiver() -> tuple[float, float] | None:
    if config.RECEIVER_LAT is None or config.RECEIVER_LON is None:
        return None
    return config.RECEIVER_LAT, config.RECEIVER_LON

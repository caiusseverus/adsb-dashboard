"""Position quality checker comparing internal state with readsb aircraft.json."""

from __future__ import annotations

import asyncio
import json
import logging
import time
import urllib.request
from collections import deque
from pathlib import Path
from threading import Lock
from typing import Any

from fastapi import APIRouter, HTTPException

import config
from utils_geo import haversine_nm as _haversine_nm

router = APIRouter(prefix="/api/position-quality")
log = logging.getLogger(__name__)

_state = None
_checker = None

# The comparison is only for the page, so it runs while the page asks for it and for as long
# afterwards as its history reaches back.
_ACTIVE_S = 300


class PositionQualityChecker:
    def __init__(self, state: Any):
        self.state = state
        self._lock = Lock()
        self._rows: dict[str, dict] = {}
        self._history: dict[str, deque] = {}
        self._last_update: float | None = None
        self._error: str | None = None  # why readsb could not be read
        self._requested: float | None = None  # monotonic time of the last page request

    def _read_readsb_json(self) -> dict[str, Any] | None:
        """The aircraft readsb reports, or None with the reason in _error."""
        payload: bytes | None = None
        src = None
        local_path = Path(config.READSB_AIRCRAFT_JSON_PATH)
        if local_path.exists():
            try:
                payload = local_path.read_bytes()
                src = str(local_path)
            except Exception:
                payload = None

        if payload is None:
            try:
                with urllib.request.urlopen(config.READSB_AIRCRAFT_JSON_URL, timeout=1.5) as resp:
                    payload = resp.read()
                    src = config.READSB_AIRCRAFT_JSON_URL
            except Exception as exc:
                self._error = f"{config.READSB_AIRCRAFT_JSON_URL}: {getattr(exc, 'reason', None) or exc}"
                return None

        try:
            data = json.loads(payload)
            data["_source"] = src
        except Exception:
            self._error = f"{src}: not aircraft data"
            return None
        self._error = None
        return data

    def _index_readsb(self, payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
        by_icao: dict[str, dict[str, Any]] = {}
        for item in payload.get("aircraft", []):
            icao = (item.get("hex") or "").upper()
            lat = item.get("lat")
            lon = item.get("lon")
            if not icao or lat is None or lon is None:
                continue
            by_icao[icao] = item
        return by_icao

    @staticmethod
    def _build_comparison_row(
        ac: dict, readsb: dict, readsb_source: str | None, now: float
    ) -> dict | None:
        """Compute horizontal/altitude error between internal and readsb positions.

        Returns a comparison row dict, or None if either source lacks coordinates.
        """
        ilat, ilon = ac.get("lat"), ac.get("lon")
        rlat, rlon = readsb.get("lat"), readsb.get("lon")
        if ilat is None or ilon is None or rlat is None or rlon is None:
            return None

        horiz_err_m = round(_haversine_nm(ilat, ilon, rlat, rlon) * 1852, 1)
        ialt = ac.get("altitude")
        ralt = readsb.get("alt_baro")
        if ralt == "ground":
            ralt = 0
        if ralt is None:
            ralt = readsb.get("alt_geom")
        alt_delta_ft = None
        if isinstance(ialt, (int, float)) and isinstance(ralt, (int, float)):
            alt_delta_ft = int(round(ialt - ralt))

        return {
            "icao":     (ac.get("icao") or "").upper(),
            "callsign": (ac.get("callsign") or readsb.get("flight") or "").strip(),
            "internal": {"lat": ilat, "lon": ilon, "altitude": ialt, "source": "internal"},
            "readsb":   {"lat": rlat, "lon": rlon, "altitude": ralt,
                         "seen": readsb.get("seen"), "source": readsb_source},
            "horizontal_error_m": horiz_err_m,
            "altitude_delta_ft":  alt_delta_ft,
            "updated_at": now,
        }

    def request(self) -> None:
        self._requested = time.monotonic()

    def active(self) -> bool:
        return self._requested is not None and time.monotonic() - self._requested < _ACTIVE_S

    def clear(self) -> None:
        """Forget the last comparison, so a page opened later never shows it as current."""
        with self._lock:
            self._rows, self._history, self._last_update, self._error = {}, {}, None, None

    def tick(self) -> None:
        readsb_payload = self._read_readsb_json()
        if readsb_payload is None:
            with self._lock:
                self._rows = {}   # old positions are not a comparison
            return
        readsb_by_icao = self._index_readsb(readsb_payload)
        readsb_source = readsb_payload.get("_source")
        snapshot = self.state.get_snapshot()
        now = time.time()

        next_rows: dict[str, dict] = {}
        next_history_seen: set[str] = set()
        for ac in snapshot.get("aircraft", []):
            icao = (ac.get("icao") or "").upper()
            if not icao:
                continue
            readsb = readsb_by_icao.get(icao)
            if not readsb:
                continue

            row = self._build_comparison_row(ac, readsb, readsb_source, now)
            if row is None:
                continue

            next_rows[icao] = row
            hist = self._history.setdefault(icao, deque(maxlen=300))
            hist.append({
                "ts": now,
                "internal_altitude": ac.get("altitude"),
                "readsb_altitude":   row["readsb"]["altitude"],
                "internal_lat": ac.get("lat"), "internal_lon": ac.get("lon"),
                "readsb_lat":   readsb.get("lat"), "readsb_lon": readsb.get("lon"),
                "horizontal_error_m": row["horizontal_error_m"],
                "altitude_delta_ft":  row["altitude_delta_ft"],
            })
            next_history_seen.add(icao)

        with self._lock:
            self._rows = next_rows
            self._last_update = now
            stale = [icao for icao in self._history if icao not in next_history_seen]
            for icao in stale:
                if self._history[icao] and (now - self._history[icao][-1]["ts"]) > 600:
                    del self._history[icao]

    def list_rows(self) -> dict[str, Any]:
        with self._lock:
            rows = list(self._rows.values())
            updated_at = self._last_update
        rows.sort(key=lambda r: r.get("horizontal_error_m", 0), reverse=True)
        return {"updated_at": updated_at, "aircraft": rows, "error": self._error}

    def detail(self, icao: str) -> dict[str, Any]:
        icao = icao.upper()
        with self._lock:
            row = self._rows.get(icao)
            hist = list(self._history.get(icao, []))
        if row is None:
            raise KeyError(icao)

        valid_err = [p["horizontal_error_m"] for p in hist if p.get("horizontal_error_m") is not None]
        valid_alt = [abs(p["altitude_delta_ft"]) for p in hist if p.get("altitude_delta_ft") is not None]
        summary = {
            "samples": len(hist),
            "avg_horizontal_error_m": round(sum(valid_err) / len(valid_err), 1) if valid_err else None,
            "max_horizontal_error_m": round(max(valid_err), 1) if valid_err else None,
            "avg_abs_altitude_delta_ft": round(sum(valid_alt) / len(valid_alt), 1) if valid_alt else None,
            "max_abs_altitude_delta_ft": max(valid_alt) if valid_alt else None,
        }
        return {"current": row, "history": hist, "summary": summary}


async def run_position_quality_checker(checker: PositionQualityChecker) -> None:
    running = False
    while True:
        if checker.active():
            running = True
            await asyncio.to_thread(checker.tick)
        elif running:
            running = False
            checker.clear()
        await asyncio.sleep(1)


@router.get("")
async def list_position_quality() -> dict[str, Any]:
    if _checker is None:
        return {"updated_at": None, "aircraft": []}
    _checker.request()
    return await asyncio.to_thread(_checker.list_rows)


@router.get("/{icao}")
async def position_quality_detail(icao: str) -> dict[str, Any]:
    if _checker is None:
        raise HTTPException(status_code=503, detail="position quality checker unavailable")
    _checker.request()
    try:
        return await asyncio.to_thread(_checker.detail, icao)
    except KeyError:
        raise HTTPException(status_code=404, detail="aircraft not found") from None

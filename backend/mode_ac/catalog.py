"""Small, single-writer site catalogue. Pins never enter the fit or association."""
import json
import logging
import math
import os
import threading
import time
from pathlib import Path

_LOCK = threading.Lock()
MAX_SITES = 64
MAX_HISTORY = 12
_SINGLE_TTL_S = 30 * 86400
_SPACING = "spacing-v1"
_LOG = logging.getLogger(__name__)


def _distance(a, b):
    dy = math.radians(a["lat"] - b["lat"])
    dx = math.radians(a["lon"] - b["lon"])
    h = (math.sin(dy / 2)**2 + math.cos(math.radians(a["lat"]))
         * math.cos(math.radians(b["lat"])) * math.sin(dx / 2)**2)
    return 12742 * math.asin(math.sqrt(min(h, 1)))


def _number(value):
    return (type(value) is float and math.isfinite(value)
            or type(value) is int and value.bit_length() <= 63)


def _valid_fit(row):
    return (isinstance(row, dict)
            and all(_number(row.get(k)) for k in ("lat", "lon", "period_s", "last_seen", "aircraft"))
            and isinstance(row.get("method"), str)
            and _number(row.get("spacing_last_seen", 0))
            and abs(row["lat"]) <= 90 and abs(row["lon"]) <= 180 and row["period_s"] > 0)


def validate_catalog(data):
    """Check the structure used by the dashboard, fitter and backup restore."""
    if (not isinstance(data, dict) or type(data.get("next")) is not int or data["next"] < 1
            or not isinstance(data.get("tracks"), list) or len(data["tracks"]) > MAX_SITES):
        raise ValueError("invalid catalogue header")
    seen = set()
    for site in data["tracks"]:
        if not _valid_fit(site):
            raise ValueError("invalid site")
        key = site.get("id")
        if (not isinstance(key, str) or not key.startswith("ac-") or not key[3:].isdecimal()
                or not 0 < int(key[3:]) < data["next"] or key in seen):
            raise ValueError("invalid site identifier")
        seen.add(key)
        history = site.get("history")
        if (not isinstance(history, list) or not 1 <= len(history) <= MAX_HISTORY
                or not all(_valid_fit(row) and not {"id", "pin_lat", "pin_lon", "pin_note", "history"}.intersection(row)
                           for row in history)):
            raise ValueError("invalid fit history")
        if "pin_lat" not in site or "pin_lon" not in site:
            raise ValueError("missing pin fields")
        lat, lon = site["pin_lat"], site["pin_lon"]
        if (lat is not None or lon is not None) and not (
                _number(lat) and abs(lat) <= 90 and _number(lon) and abs(lon) <= 180):
            raise ValueError("invalid pin")
        if site.get("pin_note") is not None and not isinstance(site["pin_note"], str):
            raise ValueError("invalid pin note")
    # Reject non-finite numbers in optional evidence before FastAPI encodes it.
    json.dumps(data, allow_nan=False)


def _matches(site, fit):
    delta = abs(site["period_s"] - fit["period_s"]) / fit["period_s"]
    if delta >= .005:
        return False
    km = _distance(site, fit)
    # Short noisy fits can drift a little beyond 0.2% (Évreux, Vélizy).
    # Keep the old gate outside their observed spatial separations.
    return km < 2 or (km < 4 and delta < .00225) or (km < 8 and delta < .002)


def _repair_legacy(tracks):
    """Rejoin a split track once, leaving ambiguous or simultaneous neighbours alone."""
    for site in tracks.copy():
        if site not in tracks or site["pin_lat"] is not None or len(site["history"]) != 1:
            continue
        near = [s for s in tracks if s is not site and _matches(s, site)]
        if len(near) != 1:
            continue
        other = near[0]
        if other["pin_lat"] is None and len(other["history"]) == 1 and tracks.index(site) < tracks.index(other):
            continue
        if (other.get("receiver") != site.get("receiver") or other.get("method") != site.get("method")
                or any(abs(row["last_seen"] - site["last_seen"]) < 1800 for row in other["history"])):
            continue
        history = sorted(other["history"] + site["history"], key=lambda r: -r["last_seen"])
        other.update(history[0])
        other["history"] = history[:MAX_HISTORY]
        tracks.remove(site)


def _sync_directory(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class Catalog:
    def __init__(self, directory: Path):
        self.path = directory / "mode-ac-sites.json"

    def _read(self):
        try:
            data = json.loads(self.path.read_bytes())
            validate_catalog(data)
            return data
        except FileNotFoundError:
            pass
        except (ValueError, RecursionError, OverflowError) as exc:
            damaged = self.path.with_name(f"{self.path.name}.corrupt-{time.time_ns()}")
            os.replace(self.path, damaged)
            _sync_directory(self.path.parent)
            _LOG.warning("Damaged Mode A/C catalogue saved at %s (%s). Check backup for pins.", damaged, exc)
        return {"next": 1, "tracks": [], "version": 2}

    def _write(self, data):
        tmp = self.path.with_suffix(".tmp")
        try:
            with tmp.open("w") as stream:
                json.dump(data, stream, allow_nan=False)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(tmp, self.path)
            _sync_directory(self.path.parent)
        finally:
            tmp.unlink(missing_ok=True)

    def tracks(self):
        with _LOCK:
            return self._read()["tracks"]

    def pin(self, key, lat=None, lon=None, note=None):
        with _LOCK:
            data = self._read()
            for site in data["tracks"]:
                if site["id"] == key:
                    site.update(pin_lat=lat, pin_lon=lon, pin_note=note)
                    self._write(data)
                    return site
            raise KeyError(key)

    def merge(self, fits, receiver, window=None):
        if not fits:
            return
        with _LOCK:
            data = self._read()
            tracks = data["tracks"]
            if "version" not in data:
                _repair_legacy(tracks)
                data["version"] = 2
            # Age against observations, so an offline receiver cannot age out
            # the map. A single detection needs confirmation within 30 days.
            cutoff = max(f["last_seen"] for f in fits) - _SINGLE_TTL_S
            tracks[:] = [s for s in tracks if s["pin_lat"] is not None or len(s["history"]) > 1
                         or max(s["last_seen"], s.get("spacing_last_seen", 0)) >= cutoff]
            # Match each existing candidate at most once per window. A close
            # neighbour on a different rotation remains a separate candidate.
            updated = []
            unmatched = tracks.copy()
            for fit in sorted(fits, key=lambda f: -f["aircraft"]):
                spacing = fit.get("method") == _SPACING
                sample = dict(fit, receiver=receiver, method=_SPACING if spacing else "pulse5-v1")
                possible = [s for s in unmatched if _matches(s, fit)]
                if possible:
                    site = min(possible, key=lambda s: _distance(s, fit))
                    unmatched.remove(site)
                    if spacing and site["method"] != _SPACING:
                        # The rotation solver already used this observation window.
                        # Retain its location, history and shadow estimate unchanged.
                        site.update(spacings_ms=fit["spacings_ms"], spacing_last_seen=fit["last_seen"])
                        continue
                    if not spacing and site["method"] == _SPACING:
                        site["history"] = []
                else:
                    if len(tracks) >= MAX_SITES:
                        evictable = [s for s in unmatched if s["pin_lat"] is None
                                     and (not spacing or s["method"] == _SPACING)]
                        if not evictable:
                            continue
                        old = min(evictable, key=lambda s: (s["method"] != _SPACING, s["last_seen"]))
                        tracks.remove(old)
                        unmatched.remove(old)
                    site = dict(id=f"ac-{data['next']}", pin_lat=None, pin_lon=None,
                                pin_note=None, history=[])
                    data["next"] += 1
                    tracks.append(site)
                if not spacing:
                    updated.append(site)
                site.update(sample)
                site["history"] = [sample, *site["history"][:MAX_HISTORY - 1]]
            self._write(data)

        # The supervisor serializes merges. Pin operations and dashboard reads
        # can proceed while the optional sidecar is being written.
        if updated and window is not None:
            try:
                from .shadow import persist
                persist(self.path.parent, tracks, updated, window)
            except Exception:
                logging.getLogger(__name__).exception("Mode A/C shadow update skipped")

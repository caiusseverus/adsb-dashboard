"""Private diagnostics only. No shadow values feed catalogue matching or publication."""
import json
import logging
import math
import os
from statistics import median

from .catalog import MAX_HISTORY, _distance


def _load(path):
    try:
        with path.open("rb") as stream:
            payload = stream.read(256 * 1024 + 1)
        if len(payload) > 256 * 1024:
            raise ValueError("oversized shadow file")
        data = json.loads(payload)
        if data["version"] != 1 or not isinstance(data["sites"], dict):
            raise ValueError("unexpected shadow format")
        return data["sites"]
    except FileNotFoundError:
        return {}
    except (ValueError, KeyError, TypeError):
        logging.getLogger(__name__).warning("Rebuilding unreadable Mode A/C shadow")
        return {}


def _estimate(samples):
    # Unwrap around the newest longitude so a track crossing 180° stays local.
    lon = samples[-1]["lon"]
    offset = median((s["lon"] - lon + 180) % 360 - 180 for s in samples)
    center = dict(lat=median(s["lat"] for s in samples), lon=(lon + offset + 180) % 360 - 180)
    radii = [_distance(center, s) for s in samples]
    return dict(**center, median_radius_km=median(radii), max_radius_km=max(radii))


def _history(previous, receiver, method):
    """Discard a damaged or unrelated entry without losing other sites."""
    try:
        if previous["receiver"] != receiver or previous["method"] != method:
            return []
        samples = previous["samples"]
        if not isinstance(samples, list) or len(samples) > MAX_HISTORY:
            return []
        last = -math.inf
        for row in samples:
            if not (last <= row["start"] < row["end"] < math.inf
                    and -90 <= row["lat"] <= 90 and -180 <= row["lon"] <= 180):
                return []
            last = row["end"]
        return samples
    except (KeyError, TypeError):
        return []


def persist(directory, tracks, updated, window):
    path = directory / "mode-ac-shadow.json"
    saved = _load(path)
    sites = {s["id"]: saved[s["id"]] for s in tracks if s["id"] in saved}
    start, end = window
    changed = len(sites) != len(saved)
    for site in updated:
        key = site["id"]
        receiver = list(site["receiver"])
        samples = _history(sites.get(key, {}), receiver, site["method"])
        if samples and start < samples[-1]["end"]:
            continue
        sample = dict(start=start, end=end, lat=site["lat"], lon=site["lon"],
                      period_s=site["period_s"], aircraft=site["aircraft"])
        samples = [*samples, sample][-MAX_HISTORY:]
        sites[key] = dict(receiver=receiver, method=site["method"], samples=samples,
                          count=len(samples), estimate=_estimate(samples) if len(samples) >= 2 else None)
        changed = True
    if changed:
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(dict(version=1, sites=sites), separators=(",", ":"), allow_nan=False))
        os.replace(tmp, path)

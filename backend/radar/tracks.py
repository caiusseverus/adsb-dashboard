"""The list of radars, several of which can share one interrogator code (IID).

The worker fits a site for each rotation it finds on a code. A fit that repeats
the code, period and place of a known radar belongs to that radar; any other
starts a new one. The live solver does not use the list; the worker's refined
beam model takes its origin from it (see ``origins``).

Pins belong to radars, not codes: a code has no place of its own. Where the
backend still needs one pin per code (to steer the code's period, and for the
code's displays), it is the pin of the radar the code's timing follows
(see ``code_pins``).
"""

from __future__ import annotations

import json
import logging
import math
import threading
import time
from bisect import bisect_left, insort
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from statistics import median
from typing import NamedTuple

from .geo import _haversine_nm_simple
from .fit_evidence import worker_evidence

_SAME_PERIOD = 0.01   # relative; one radar's period wanders by up to 0.5 %
_SAME_SITE_KM = 12.0
_SAME_PIN_KM = 0.1     # pins farther apart are of two radars, however alike those turn
_KEPT_FITS = 20       # the recent site is the median of these
_CENTRE_MIN_FITS = 3  # all-fits centres of fewer are not used; the recent site is
_CONFIRMED_FITS = 3
# A fit counts only if at least this share of the time its bursts span is new for its radar. Searches of one code
# overlap: with other radars on it still heard, one that had gone silent was found again and again in its old bursts,
# and a radar on SI-10 was confirmed in 18 minutes by three fits of the very same ones (23 Dec 2026).
_NEW_SHARE = 0.5
_KEPT_FOUND = 2000  # times it was found, per radar: about two months of searches each half hour
_KEPT_SPANS = 200  # per radar; a clock restart makes the older ones void
_PIN_AGREES_KM = 5.0
_PIN_SHOWN_KM = 25.0  # further away, the pin is probably another radar's
# A confirmed radar whose fits, with good evidence, sit this far from its pin
# and well outside their own spread is flagged: the pin may be on a neighbouring
# head (Aberporth has three within 1.5 km). Every correctly pinned radar so far
# sits within 1.15 km of its pin.
_PIN_ELSEWHERE_KM = 1.5
_PIN_ELSEWHERE_SPREADS = 2.0
# Pulse timing doubts a pin this far from its place, and this many stated errors. On 27 Dec 2026 all 19 pinned radars
# it placed were within two, the furthest 0.33 km off; it found Spangdahlem's old pin 0.59 km off the mast.
_PULSE_PIN_KM = 0.3
_PULSE_PIN_ERRORS = 2.0
# A radar without a pin is taken to stand where its pulses put it once that is known this well, and better than its
# fits agree. It stays there until it is known worse than _PULSE_DROP_KM, and moves only for more than
# _PULSE_MOVE_KM: a move sends the radar's place to the worker again, and over 0.3 km its pulses are learnt afresh.
_PULSE_TAKE_KM = 0.3
_PULSE_DROP_KM = 0.5
_PULSE_MOVE_KM = 0.1
# The pulses it shares with others' aircraft (pair_place.py) serve where it has no such place from a sequence, by the same
# rule. They only tell that a radar of this code and turn stands there, so its fits, which do not use pulses, must put it
# near: the more so where another listed radar of the code turns alike, and that one must be far off. Of 44 radars listed
# at a look-alike's place on purpose the pulses confirmed 18 there, and this took none (28 Dec 2026, five stations).
_SHARED_KM = 15.0
_SHARED_ALIKE_KM = 5.0
_ALIKE_APART_KM = 60.0
_ALIKE = 0.005                               # turns this near each other, as a share, as in pair_place.py
# A DF11 reply's code is the low 7 bits of its parity, which a listener cannot check: a bit error
# there moves the reply to a code one bit away, still timed by the first code's radar. Every
# station sampled shows it (about 0.5-1 % of a code's replies per neighbour code, more counting
# copies whose original was missed), so a quiet code can show a busy neighbour's radar again.
# Such a copy is taken to be one when its source has more fits and is pinned, or has this many
# times its fits. A pin shows a place, not which of two codes is the radar's own.
_GHOST_FIT_RATIO = 3.0
# A copy carries its source's timing: copies found in our list agree within 0.03 % in period, while
# _SAME_PERIOD (1 %) would also take in another head at the same airfield.
_GHOST_PERIOD = 0.002
# A copy's few, damaged bursts can also place it further off: SI-59/2 stood 17.5 km from SI-58/1 (Jersey),
# its beam a median 1.7 deg from it for two hours (23 Dec 2026). Such a copy is known by its beam
# (RadarTracks.watch_copies). The beam alone is not proof: real radars can turn in step (SI-10/1 and SI-20/1,
# 46 km apart, within 1 deg for two hours) or drift past each other (within 5 deg for 25 min). So the copy must
# also be this near, be watched this long, and never have a usable sync, as a real radar would.
_COPY_KM = 30.0
_COPY_WATCH_S = 3600.0    # samples are kept this long
_COPY_SPAN_S = 2700.0     # and must cover at least this much of it
_COPY_SAMPLES = 15        # each from a new burst of the copy, at most one a minute
_COPY_AGREE = 0.9         # this share of them within _SAME_BEAM_DEG
# A radar's place and spread come from the fits of the newest fit model once it
# has this many (the ellipse's minimum too), so that a change to the fitter does
# not mix old and new fits; until then from all its recent fits.
_MODEL_MIN_FITS = 10
_GOOD_LOSS_S = 0.015  # a fit's mean per-aircraft timing disagreement; good fits are under it
_TENTATIVE_MAX_AGE_S = 14 * 86400.0
_PERIODS_APART = 0.005  # closer than this, the code's period cannot tell two radars apart
_SYNC_PERIOD_MATCH = 0.001  # a code's period within this of a radar's sync period is that radar's
_CLEARLY_CLOSER = 2.0  # and the next radar must be at least this many times further off
_SAME_SPACING_MS = 0.05  # a radar's pulse spacing barely moves between searches
_HOLD_PRINT_S = 3600.0   # a fingerprint waits this long for its radar's first fit
_HELD_PRINTS = 8         # per code
_MAX_PEAKS = 4
_PATTERN_BINS = 1200     # the worker's gap histogram: 50 us bins up to 60 ms (radar-core/spacing)
# A radar's beam width sets how tightly the worker expects its bursts to fit. One search's reading is not
# steady (II-7/2 read 8.3, 9.5 and 15.6 deg in one evening), so the median of the last few is used.
_BEAM_LONG_BURSTS = 30   # a reading needs this many long bursts
_BEAM_READINGS = 9       # kept per radar
_BEAM_MIN_READINGS = 3   # fewer: not sent, and the worker uses its usual limits
_SYNC_FRESH_S = 30.0   # the worker sends each followed radar's sync every 5 s
# One radar split in two (20 Dec 2026): a radar whose fits spread wider than _SAME_SITE_KM
# gains a second entry, and each later fit joins the nearer half. On dev ten radars were split:
# the halves' syncs turned within 0.004 % of each other and pointed within 3.3 deg, while
# separate radars on one code differed by 0.08 % or more and pointed 16-170 deg apart.
_JOIN_SPREADS = 3.0       # a fit this many spreads from a radar's place (if beyond _SAME_SITE_KM) still joins it
_SAME_TURN = 1e-4         # two syncs this close in period turn as one radar
_SAME_BEAM_DEG = 5.0      # and their beams this close point as one
_APART_BEAM_DEG = 20.0    # beams this far apart are two radars
_SAME_BEAM_SAMPLES = 5    # the beams must agree this many times in a row (once a minute)
_SAME_BEAM_S = 600.0      # over at least this long
_SAME_BEAM_GAP_S = 180.0  # no longer than this between two of them: later they are other evidence
# Beams are measured from the places the worker was given: one moved this far makes them other beams (its fitOriginMoveM).
_MOVED_KM = 1.0
_SAME_BEAM_KM = 100.0     # and their places at most this far apart
# Real radars that share a code and very nearly a period stand at least 60 km apart (ten stations,
# 25 Dec 2026; Volkel and Soesterberg are the closest); the split halves of a distant one are mostly
# 14 to 26 km apart. A half placed wrongly also turns with its beam at a steady angle to the other's:
# 7 to 25 degrees, up to about one for each km between the places.
_SPLIT_KM = 30.0
_SPLIT_DEG_PER_KM = 1.0
# Copies stand further off too: Twente's stood 33 km away (II-7 from Germany, 26 Dec 2026). A search finds every radar
# heard on its code, so two real radars are mostly found within minutes of each other, a copy only in searches that
# missed its radar. Up to this distance entries of one pulse spacing that were never found together are one radar.
# (Four stations have 51 pairs of real radars that could be compared at least three times: all were found together.)
_FAR_SPLIT_KM = 50.0
_TOGETHER_S = 480.0       # found in one search; the Pi needs up to 470 s for one
_FOUND_ALONE = 3          # fits of the lesser entry, while the other was known, that must show it
# Two radars of nearly one turn time point the same way for a while every few hours. A search then takes both for one,
# placed between them: Twente's copies, while Volkel and Twente were not found at all. So a new entry is not listed as
# a radar while it may be a known one, until a search finds both or the known one has not been found for this long.
_HOLD_S = 86400.0
_APART_SAMPLES = 3        # this many samples apart and the pair is never joined (until restart)
# Pins this close mark one place, so they do not keep two entries apart. SI-36's Brizlee Wood radar was
# listed twice, its pins 2 m apart (21 Dec 2026). Pins further apart are the operator's word for two radars.
_SAME_PIN_KM = 0.1
# One radar can turn at more than one speed: Arleuf (II-7) switches between 7.78 and 7.855 s (0.9 %) and was split
# into two entries (.docs/development/ii7_arleuf_two_speeds_2026-12-20.md). Two entries of one code, one pulse
# spacing and one place whose periods are this close are one radar at two speeds (the "speed" join).
_SPEED_APART = 0.02
# A radar can change its code: Ulm went from SI-54 to SI-23 in the Ferrara recording (21 Dec 2026), its
# turn, beam and pulse spacing (9.036 and 9.038 ms) unbroken. See RadarTracks.follow_code_changes. The beam
# itself is not compared: the new code's radar takes most of an hour to be found, and a beam projected
# 30 min ahead is typically 6-16 deg out, 60 min 17-33 deg. One pair in 30 of radars on different codes
# agrees in pulse spacing by chance, so it counts only with the place, the period and the hand-over.
_CODE_PERIOD = 0.002          # fitted periods this close are one radar's
_CODE_OVERLAP_S = 1800.0      # the old code's last fit can be this much after the new one's first: fits use the last 30 min
_CODE_QUIET_S = 3600.0        # the old code has had no fit for this long
_CODE_QUIET_GAPS = 6.0        # and for this many of its usual gaps between fits


def _pattern(message: dict) -> dict | None:
    """The gap histogram of a worker RADAR_FINGERPRINT, as the radar list sends it back.

    Bins are numbered from 1, in increasing order, each with its count of gaps. None
    from older workers, which do not send it. Raises ValueError if impossible.
    """
    bins, counts = message.get("hb"), message.get("hc")
    if bins is None and counts is None:
        return None
    bins, counts = list(bins or []), list(counts or [])
    ok = (
        bins and len(bins) == len(counts)
        and all(isinstance(v, int) and not isinstance(v, bool) for v in (*bins, *counts))
        and all(1 <= b <= _PATTERN_BINS for b in bins) and all(c >= 1 for c in counts)
        and all(a < b for a, b in zip(bins, bins[1:]))
    )
    if not ok:
        raise ValueError(f"impossible radar fingerprint histogram {message}")
    return {"bins": bins, "counts": counts}


def _fingerprint(message: dict) -> dict:
    """A worker RADAR_FINGERPRINT as stored on a radar. Raises ValueError if impossible."""
    period, spacing, burst_ms = float(message["p"]), float(message["sp"]), float(message["du"])
    numbers = (period, spacing, float(message["ex"]), float(message["rm"]), burst_ms, float(message["ts"]))
    if not all(map(math.isfinite, numbers)) or period <= 0 or spacing <= 0 or burst_ms < 0:
        raise ValueError(f"impossible radar fingerprint {message}")
    lengths, shares = message.get("pk") or [], message.get("ps") or []
    if len(lengths) != len(shares) or len(lengths) > _MAX_PEAKS:
        raise ValueError(f"radar fingerprint peaks do not pair up: {message}")
    peaks = [{"ms": float(ms), "share": float(share)} for ms, share in zip(lengths, shares)]
    if not all(math.isfinite(p["ms"]) and p["ms"] > 0 and 0 <= p["share"] <= 1 for p in peaks):
        raise ValueError(f"impossible radar fingerprint peaks {message}")
    provenance = {}
    for key, name in (("ri", "radar_id"), ("fi", "family_id")):
        if key in message:
            if type(message[key]) is not int or message[key] <= 0:
                raise ValueError("invalid fingerprint identity")
            provenance[name] = message[key]
    if "la" in message or "lo" in message:
        lat, lon = message.get("la"), message.get("lo")
        if not (type(lat) in (float, int) and type(lon) in (float, int) and abs(lat) <= 90 and abs(lon) <= 180):
            raise ValueError("invalid fingerprint fit")
        provenance.update(fit_lat=lat, fit_lon=lon)
    return {
        **provenance,
        "ts": float(message["ts"]), "period_s": period, "spacing_ms": spacing,
        # The share of gaps at multiples of the spacing, less what chance would put there.
        "above_chance": float(message["ex"]), "peaks": peaks,
        "bursts": int(message["n"]), "gaps": int(message["g"]),
        "replies_per_burst": float(message["rm"]), "burst_ms": burst_ms,
        "long_bursts": None if message.get("nl") is None else int(message["nl"]),  # older workers do not send it
        # The beam passes in the time a long burst lasts: that share of a turn.
        "beam_deg": burst_ms / 1000 / period * 360 if burst_ms > 0 else None,
        "pattern": _pattern(message),  # taken off by _attach and kept on the radar
    }


def _radar_sync(message: dict) -> dict:
    """A worker RADAR_SYNC as kept on a radar. Raises ValueError if impossible."""
    def optional(key: str) -> float | None:
        value = message.get(key)
        if value is None:
            return None
        value = float(value)
        if not math.isfinite(value):
            raise ValueError(f"impossible radar sync {message}")
        return value

    period = optional("p")
    ts = float(message["ts"])
    if not math.isfinite(ts) or (period is not None and period <= 0):
        raise ValueError(f"impossible radar sync {message}")
    ref = message.get("rc")
    origin = message.get("or")
    if origin is not None:
        if not isinstance(origin, dict):
            raise ValueError("invalid sync origin")
        lat, lon, adopted = origin.get("lat"), origin.get("lon"), origin.get("adopted_at")
        revision, source = origin.get("generation"), origin.get("source")
        if not (all(type(v) in (float, int) and math.isfinite(v) for v in (lat, lon, adopted))
                and abs(lat) <= 90 and abs(lon) <= 180 and source in ("pin", "fits")
                and type(revision) is int and 0 < revision < 2**64):
            raise ValueError("invalid sync origin")
        # Revision includes a namespace bit above JS Number's exact range.
        origin = {"lat": lat, "lon": lon, "adopted_at": adopted, "generation": str(revision), "source": source}
    return {
        **({"origin": origin} if origin is not None else {}),
        "ts": ts, "main": bool(message.get("m")), "present": bool(message.get("sp")),
        "usable": bool(message.get("su")), "holdover": bool(message.get("ho")), "period_s": period,
        # Why it is not usable (the worker's laneUnusableReason), when it is not; None from older workers.
        "not_usable": None if message.get("su") else (message.get("nu") or None),
        # beam bearing = 360 * (t - phase_epoch_us) / period + phase_offset_deg, clockwise, on the arrival clock
        "phase_epoch_us": optional("pe"), "phase_offset_deg": optional("po"),
        "quality": optional("q"), "jitter_deg": optional("j"), "residual_deg": optional("re"),
        "sync_frames": int(message.get("nf") or 0), "rejected_frames": int(message.get("nr") or 0),
        "ref_icao": None if ref is None else f"{int(ref):06X}",
        "bursts": int(message.get("b") or 0), "gated": int(message.get("g") or 0), "seeded": int(message.get("sd") or 0),
        # Which model the phase and usability come from: the lane's sync ("reference") or its
        # disciplined model ("disciplined", RADAR_CORE_SYNC_MODE); None from older workers.
        "sync_model": message.get("sm") if message.get("sm") in ("reference", "disciplined") else None,
    }


def _beam_reading(fp: dict) -> list[float]:
    """This fingerprint's beam width as a list of one; empty when too few long bursts measured it."""
    if fp.get("beam_deg") and (fp.get("long_bursts") or 0) >= _BEAM_LONG_BURSTS:
        return [round(fp["beam_deg"], 2)]
    return []


def _attach(track: RadarTrack, fp: dict) -> bool:
    """Give a radar a newer fingerprint, compared with the one from the search before.

    One search can send two reports near one radar's period; the nearer one is kept.
    Its gap histogram, if it has one, becomes the radar's saved pattern.
    """
    pattern = fp.get("pattern")
    fp = {key: value for key, value in fp.items() if key != "pattern"}
    current = track.fingerprint
    if current is not None:
        if fp["ts"] < current["ts"]:
            return False
        if fp["ts"] == current["ts"]:
            if abs(fp["period_s"] / track.period_s - 1) >= abs(current["period_s"] / track.period_s - 1):
                return False
            before = current["previous_spacing_ms"]
            beams = current.get("earlier_beams", [])
        else:
            before = current["spacing_ms"]
            beams = [*current.get("earlier_beams", []), *_beam_reading(current)][-_BEAM_READINGS + 1:]
    else:
        before, beams = None, []
    track.fingerprint = {
        **fp, "previous_spacing_ms": before, "earlier_beams": beams,
        "steady": None if before is None else abs(before - fp["spacing_ms"]) < _SAME_SPACING_MS,
    }
    if pattern is not None:
        track.pattern = pattern
    return True


def _distance_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    return 1.852 * _haversine_nm_simple(lat1, lon1, lat2, lon2)


def _middle(fits: list[Fit]) -> tuple[float, float]:
    """The median latitude and longitude, also of fits either side of the 180th meridian."""
    lons = [f.lon for f in fits]
    if max(lons) - min(lons) > 180.0:
        lon = median(lon % 360.0 for lon in lons)
        return median(f.lat for f in fits), lon - 360.0 if lon > 180.0 else lon
    return median(f.lat for f in fits), median(lons)


def _offset_km(lat0: float, lon0: float, lat: float, lon: float) -> dict:
    """East and north of (lat0, lon0) in km; flat, which is fine over the tens of km that matter here."""
    return {
        "east_km": (lon - lon0 - 360.0 * round((lon - lon0) / 360.0)) * 111.32 * math.cos(math.radians(lat0)),
        "north_km": (lat - lat0) * 111.2,
    }


def _fit_offsets(lat0: float, lon0: float, fits: list[Fit]) -> list[list[float]]:
    """Each fit as [east, north] km from (lat0, lon0), to the metre, oldest first.

    The radar list and one radar's detail both send these from the fitted place, so
    the page draws the same fit spread on the map, in the detail and in the KML.
    """
    return [[round(v, 3) for v in _offset_km(lat0, lon0, fit.lat, fit.lon).values()] for fit in fits]


class Fit(NamedTuple):
    ts: float
    period_s: float
    lat: float
    lon: float
    bursts: int
    # The fit's evidence; None from older workers and saved fits.
    loss_s: float | None = None    # mean per-aircraft timing disagreement
    halves_km: float | None = None  # how far apart its two halves were placed
    model: int | None = None  # the worker's fit model; None (taken as 1) from before versioning


class _ObservedFit(Fit):
    """Carry optional diagnostics through add without extending the saved Fit tuple.

    Equality, model filtering and the legacy recent_fits JSON remain unchanged.
    Only the separately persisted comparison sample retains these diagnostics.
    """
    evidence: dict


def _span(fit: Fit) -> tuple[tuple[str, int], float, float] | None:
    """The receiver clock and the times on it (s) that a fit's own bursts span; None if the worker did not say."""
    evidence = getattr(fit, "evidence", None) or {}
    clock, support = evidence.get("clock"), evidence.get("support_s")
    if not clock or not support:
        return None
    return (clock["src"], clock["epoch"]), support[0], support[1]


def _new_share(span: tuple, known: list[tuple]) -> float:
    """How much of a span, from 0 to 1, none of the known ones covers."""
    clock, start, end = span
    if end <= start:
        return 0.0 if any(k == clock and a <= start <= b for k, a, b in known) else 1.0
    new, at = 0.0, start
    for a, b in sorted((a, b) for k, a, b in known if k == clock and b > start and a < end):
        new += max(0.0, a - at)
        at = max(at, b)
    return (new + max(0.0, end - at)) / (end - start)


def _model(fit: Fit) -> int:
    return fit.model or 1


def _used(fits: list[Fit]) -> list[Fit]:
    """The fits a radar's place and spread come from: the newest model's once there are enough, else all."""
    if not fits:
        return fits
    newest = max(_model(f) for f in fits)
    same = [f for f in fits if _model(f) == newest]
    return same if len(same) >= _MODEL_MIN_FITS else fits


class Pin(NamedTuple):
    """A place the operator has checked."""
    lat: float
    lon: float
    note: str | None = None


_KEPT_PLACE_OBSERVATIONS = 256


def _load_place_history(text: str | None) -> list[tuple[float, float, float, bool]]:
    """Read only bounded genuine observations; old databases start empty."""
    if not isinstance(text, str) or len(text) > 32768:
        return []
    try:
        rows = json.loads(text)
    except (ValueError, RecursionError):
        return []
    if not isinstance(rows, list):
        return []
    accepted = []
    new_segment = True
    for row in rows[-_KEPT_PLACE_OBSERVATIONS:]:
        if not (
            isinstance(row, list) and len(row) == 4 and type(row[3]) is bool
            and all(type(value) in (float, int) for value in row[:3])
            and 0 < row[0] <= 8.64e12 and abs(row[1]) <= 90 and abs(row[2]) <= 180
        ):
            new_segment = True
            continue
        ts, lat, lon, start = row
        accepted.append((ts, lat, lon, new_segment or start))
        new_segment = False
    return accepted


@dataclass
class _PairBeams:
    """What the syncs of two radars on one code have shown of their beams, sampled once a minute."""
    agree: int = 0                   # samples in a row pointing (``_same_radar``) and turning as one
    agree_since: float | None = None
    agree_last: float | None = None
    places: tuple | None = None      # where the two stood when they began to agree
    apart: int = 0                   # samples beyond _APART_BEAM_DEG or turning differently, ever
    differed: bool = False           # ever compared and not agreeing
    watched_since: float | None = None  # first sampled; the place rule waits _SAME_BEAM_S from here

    def forget_agreement(self) -> None:
        self.agree, self.agree_since, self.agree_last, self.places = 0, None, None, None


def _beams_apart(a: dict | None, b: dict | None) -> tuple[float, bool] | None:
    """How far apart two current, usable syncs point, and whether they turn at one rate; None if either cannot say."""
    if not (_has_beam(a) and _has_beam(b) and a["usable"] and b["usable"]):
        return None
    return _beam_gap(a, b), abs(a["period_s"] / b["period_s"] - 1) < _SAME_TURN


def _has_beam(sync: dict | None) -> bool:
    return bool(sync and sync["period_s"] and sync["phase_epoch_us"] is not None and sync["phase_offset_deg"] is not None)


def _beam_gap(a: dict, b: dict) -> float:
    """Degrees between two syncs' beams at the moment of ``a``'s phase, by ``b``'s period."""
    beam_b = 360.0 * (a["phase_epoch_us"] - b["phase_epoch_us"]) / 1e6 / b["period_s"] + b["phase_offset_deg"]
    return abs((a["phase_offset_deg"] - beam_b + 180.0) % 360.0 - 180.0)


def _speeds(fits: list[Fit]) -> list[float]:
    """The speeds (periods, s) a radar turned at in these fits, the newest fit's first.

    Periods within _PERIODS_APART of the next are one speed (single linkage); a speed needs two fits,
    except the newest fit's. A radar at one speed has one.
    """
    if not fits:
        return []
    groups: list[list[float]] = []
    for period in sorted(f.period_s for f in fits):
        if groups and period / groups[-1][-1] - 1 < _PERIODS_APART:
            groups[-1].append(period)
        else:
            groups.append([period])
    newest = fits[-1].period_s
    speeds = [median(g) for g in groups if len(g) >= 2 or newest in g]
    return sorted(speeds, key=lambda s: abs(s - newest))


def _spacings_agree(a: RadarTrack, b: RadarTrack) -> bool:
    if a.fingerprint is None or b.fingerprint is None:
        return True
    return abs(a.fingerprint["spacing_ms"] - b.fingerprint["spacing_ms"]) <= _SAME_SPACING_MS


def _never_together(a: RadarTrack, b: RadarTrack) -> bool:
    """Whether two entries with one pulse spacing were never found in one search, though often enough to tell."""
    if a.fingerprint is None or b.fingerprint is None or not _spacings_agree(a, b):
        return False
    lesser, other = sorted((a, b), key=lambda t: t.fits)
    known = other.found
    found = [f.ts for f in lesser.recent if known and known[0] <= f.ts <= known[-1]]
    return len(found) >= _FOUND_ALONE and not _found_together(lesser, other)


def _found_together(a: RadarTrack, b: RadarTrack) -> bool:
    """Whether one search found both, as far as is kept of when they were found."""
    for ts in (f.ts for f in a.recent):
        i = bisect_left(b.found, ts - _TOGETHER_S)
        if i < len(b.found) and b.found[i] <= ts + _TOGETHER_S:
            return True
    return False


def _may_be(new: RadarTrack, known: RadarTrack) -> bool:
    """Whether a new entry may be a misplaced copy of a known radar on its code."""
    return (known is not new and known.iid == new.iid and known.confirmed
            and new.last_seen - known.last_seen < _HOLD_S
            and abs(new.fit_period_s / known.fit_period_s - 1) < _PERIODS_APART and _spacings_agree(new, known)
            and _distance_km(*new.site, *known.site) < _FAR_SPLIT_KM and not _found_together(new, known))


def _pins_differ(a: RadarTrack, b: RadarTrack) -> bool:
    """Whether both are pinned, at different places: the operator says they are two radars."""
    return (a.pin is not None and b.pin is not None
            and _distance_km(a.pin.lat, a.pin.lon, b.pin.lat, b.pin.lon) > _SAME_PIN_KM)


def _keep_order(track: RadarTrack) -> tuple:
    """Which of two entries of one radar is kept: the pinned, else the confirmed numbered first, else the older."""
    return (track.pin is None, track.number is None, track.number or 0, track.id)


@dataclass(eq=False)
class RadarTrack:
    iid: int
    id: int | None = None  # permanent once saved, never reused
    number: int | None = None  # 1, 2... on its code, given once confirmed and then kept
    fits: int = 0          # all fits ever, of which the newest are in `recent`
    first_seen: float = 0.0
    last_seen: float = 0.0
    recent: list[Fit] = field(default_factory=list)
    held: bool = False         # may be a misplaced copy of a known radar: not confirmed yet; see RadarTracks._hold
    pin: Pin | None = None  # the operator's check of this radar's place
    # What its replies look like, from the worker's latest period search, about
    # every 30 minutes; saved, so the page has it straight after a restart.
    fingerprint: dict | None = None
    # Its gap histogram from that search ({"bins": [...], "counts": [...]}). Saved and
    # sent back in the worker's radar list, so the worker knows the radar again after
    # a restart. Not in the page's rows: it can hold up to 1,200 bins.
    pattern: dict | None = None
    # Its sync, as the worker last sent it; in memory only, every 5 s.
    sync: dict | None = None
    place_history: list[tuple[float, float, float, bool]] = field(default_factory=list)
    _observed_place_models: tuple[frozenset[int], bool] | None = field(default=None, init=False, repr=False)
    # The information-weighted centre of all its fits (``use_centres``); None until worked out.
    centre: tuple[float, float] | None = None
    # Where its pulses put it (``use_pulse_places``): lat, lon, error_km, blocks, of, ts. In memory only.
    pulse: dict | None = None
    # Where the pulses it shares put it, the same way, and that again while its fits bear it out. In memory only.
    shared_said: dict | None = None
    shared: dict | None = None
    pulse_site: tuple[float, float] | None = None  # there, once taken as its place (``take_pulse_place``)
    pulse_by: str | None = None                    # and by which: "sequence" or "shared"
    # Drained only after a successful save. Never included in page or worker snapshots.
    _comparison: list[tuple] = field(default_factory=list, init=False, repr=False)
    # When searches found it, in order, also those that found only known bursts. From the stored fits at a start.
    found: list[float] = field(default_factory=list, repr=False)
    # When the bursts of its counted fits came (``_span``). In memory only: the receiver clock they are on
    # does not outlast the worker.
    _spans: list[tuple] = field(default_factory=list, init=False, repr=False)
    # Entries merged into this one since the last save: their stored fits become this radar's then.
    _joined: list[RadarTrack] = field(default_factory=list, init=False, repr=False)

    def current_sync(self, now: float) -> dict | None:
        """Its sync if the worker sent it lately, with its age."""
        if self.sync is None or not 0 <= now - self.sync["ts"] < _SYNC_FRESH_S:
            return None
        return {**self.sync, "age_s": now - self.sync["ts"]}

    @property
    def confirmed(self) -> bool:
        return self.fits >= _CONFIRMED_FITS and not self.held

    @property
    def period_s(self) -> float:
        return self.recent[-1].period_s

    @property
    def speeds(self) -> list[float]:
        """The periods its recent fits show it turning at (``_speeds``), its current one first."""
        return _speeds(self.recent)

    @property
    def beam_deg(self) -> float | None:
        """Its beam width: the median of its last readings; None with fewer than _BEAM_MIN_READINGS."""
        if self.fingerprint is None:
            return None
        readings = [*self.fingerprint.get("earlier_beams", []), *_beam_reading(self.fingerprint)]
        return median(readings) if len(readings) >= _BEAM_MIN_READINGS else None

    def turns_at(self, period_s: float) -> bool:
        """Whether a fit at period_s can be this radar's: within _SAME_PERIOD of its period or one of its speeds."""
        return any(abs(period_s / s - 1) < _SAME_PERIOD for s in (self.period_s, *self.speeds))

    @property
    def used(self) -> list[Fit]:
        """Its recent fits that its place and spread come from (``_used``)."""
        return _used(self.recent)

    @property
    def place(self) -> tuple[float, float]:
        """Where its fits put it, for display and the worker: the centre of all its fits, else ``site``."""
        return self.centre or self.site

    @property
    def site(self) -> tuple[float, float]:
        """The median of its recent fits. It follows new fits quickly, so it decides which fits
        and entries belong together; ``place`` is the better estimate of where the radar is."""
        return _middle(self.used)

    @property
    def spread_km(self) -> float | None:
        """Median distance of the recent fits from the site, once there are enough."""
        if not self.confirmed:
            return None
        site = self.site
        return median(_distance_km(*site, f.lat, f.lon) for f in self.used)

    @property
    def median_loss_s(self) -> float | None:
        losses = [f.loss_s for f in self.used if f.loss_s is not None]
        return median(losses) if losses else None

    @property
    def model_changing(self) -> bool:
        """Whether its place is already that of a new fit model's fits, but its spread and loss are not yet."""
        return self.centre is not None and len({_model(f) for f in self.used}) > 1

    def distance_km(self, fit: Fit) -> float:
        return _distance_km(*self.site, fit.lat, fit.lon)

    @property
    def join_km(self) -> float:
        """How far from its place a fit, or another entry of the same radar, still belongs to it."""
        return max(_SAME_SITE_KM, _JOIN_SPREADS * (self.spread_km or 0.0))

    @property
    def fit_period_s(self) -> float:
        """The median period of the fits that place it: steadier than the newest fit's."""
        return median(f.period_s for f in self.used)

    def add(self, fit: Fit) -> bool:
        """Take a fit, unless most of its bursts are those of fits it already has (_NEW_SHARE). Says whether it did."""
        insort(self.found, fit.ts)
        del self.found[:-_KEPT_FOUND]
        if (span := _span(fit)) is not None:
            if _new_share(span, self._spans) < _NEW_SHARE:
                return False
            self._spans = [*self._spans, span][-_KEPT_SPANS:]
        self.first_seen = self.first_seen or fit.ts
        self.last_seen = fit.ts
        self.fits += 1
        self.recent = [*self.recent, fit][-_KEPT_FITS:]
        used = self.used
        if any(item is fit for item in used):
            evidence = dict(period_s=fit.period_s, bursts=fit.bursts, loss_s=fit.loss_s,
                            halves_km=fit.halves_km, model=_model(fit), clock=None)
            if isinstance(fit, _ObservedFit):
                evidence.update(fit.evidence)
            self._comparison.append((self.fits, _model(fit), fit.ts, fit.lat, fit.lon,
                                     *_middle(used), evidence))
        return True

    def observe_place(self, now: float) -> None:
        """Record the actual displayed place, without using the pin."""
        if not self.confirmed or not math.isfinite(now) or not 0 < now <= 8.64e12:
            return
        lat, lon = self.place
        if not abs(lat) <= 90 or not abs(lon) <= 180:
            return
        models = frozenset(_model(fit) for fit in self.used), self.centre is not None
        history = self.place_history
        new_segment = (
            not history or self._observed_place_models != models or now <= history[-1][0]
        )
        self.place_history = [*history, (now, lat, lon, new_segment)][-_KEPT_PLACE_OBSERVATIONS:]
        self._observed_place_models = models

    def to_row(self, *, include_place_history: bool = True) -> dict:
        lat, lon = self.place
        pin = self.pin or Pin(None, None)
        return {
            "id": self.id, "iid": self.iid, "number": self.number, "period_s": self.period_s, "lat": lat, "lon": lon,
            "spread_km": self.spread_km, "fits": self.fits, "first_seen": self.first_seen,
            "last_seen": self.last_seen, "recent_fits": json.dumps(self.recent),
            "pin_lat": pin.lat, "pin_lon": pin.lon, "pin_note": pin.note,
            "fingerprint": None if self.fingerprint is None else json.dumps(self.fingerprint),
            "pattern": None if self.pattern is None else json.dumps(self.pattern),
            **({"place_history": json.dumps(self.place_history)} if include_place_history else {}),
        }

    def page_row(self) -> dict:
        """``to_row`` without the saved pattern, which only the worker needs, and with what
        ``lat``, ``lon`` come from: ``all_fits`` (``centre``) or ``recent_fits`` (``site``)."""
        row = self.to_row(include_place_history=False)
        del row["pattern"]
        row["fitted_by"] = "recent_fits" if self.centre is None else "all_fits"
        row["model_changing"] = self.model_changing
        row["pulse"] = self._pulse_row()
        return row

    def take_pulse_place(self, in_use: bool) -> None:
        """Whether its pulses give it a place good enough to use, and where: by its sequence, else by those it shares."""
        at, by = self.pulse_site, self.pulse_by
        self.pulse_site = self.pulse_by = None
        if not in_use:
            return
        for kind, found in (("sequence", self.pulse), ("shared", self.shared)):
            if found is None:
                continue
            if kind == by:
                good = found["error_km"] <= _PULSE_DROP_KM
            else:
                good = found["error_km"] <= _PULSE_TAKE_KM and self.spread_km is not None and found["error_km"] < self.spread_km
            if good:
                there = found["lat"], found["lon"]
                self.pulse_site = at if at is not None and _distance_km(*at, *there) <= _PULSE_MOVE_KM else there
                self.pulse_by = kind
                return

    def bears_out(self, found: dict, tracks: list[RadarTrack]) -> bool:
        """Whether its fits put it where the pulses it shares do, and no other radar of its code can be meant."""
        off = _distance_km(*self.place, found["lat"], found["lon"])
        if abs(found.get("turn_s", self.period_s) / self.period_s - 1) > _ALIKE:
            return False                     # from a radar that stood here before
        # Those the blocks named, whatever they are listed as by now, and those that turn alike now.
        named = {found["alike"], *found.get("named", ())} - {None}
        alike = [t for t in tracks if t is not self and (t.id in named or (
            t.iid == self.iid and t.confirmed and abs(t.period_s / self.period_s - 1) <= _ALIKE))]
        if not named <= {t.id for t in alike}:
            return False                     # it cannot be told how far off that one is
        if not alike:
            return off <= _SHARED_KM
        return off <= _SHARED_ALIKE_KM and all(
            _distance_km(*self.place, *at) > _ALIKE_APART_KM for t in alike for at in t.may_stand(self))

    def may_stand(self, beside: RadarTrack) -> list[tuple[float, float]]:
        """Where it may be taken to stand, now or once its newest pulse place is weighed. ``beside``: the radar that asks,
        which keeps this one's shared place nearer its fits if they turn alike."""
        if self.pin:
            return [(self.pin.lat, self.pin.lon)]
        said = [(a["lat"], a["lon"]) for a in (self.pulse, self.shared_said) if a]
        alike = self.iid == beside.iid and beside.confirmed and abs(self.period_s / beside.period_s - 1) <= _ALIKE
        if self.shared_said and _distance_km(*self.place, *said[-1]) > (_SHARED_ALIKE_KM if alike else _SHARED_KM):
            said.pop()                       # never taken; perhaps the other's own place
        return [self.place, *said, *([self.pulse_site] if self.pulse_site else [])]

    def _pulse_row(self) -> dict | None:
        """Where its pulses put it, by which ("sequence" or "shared"), and how far that is from its pin, else from its
        fits. used: where it is taken to stand by them, [lat, lon]; None while it has a pin or its fits are used."""
        by = self.pulse_by or ("sequence" if self.pulse else "shared")
        found = self.pulse if by == "sequence" else self.shared
        if found is None:
            return None
        lat, lon = (self.pin.lat, self.pin.lon) if self.pin else self.place

        def doubtful(answer: dict) -> bool:
            off = _distance_km(answer["lat"], answer["lon"], lat, lon)
            return off > max(_PULSE_PIN_KM, _PULSE_PIN_ERRORS * answer["error_km"])
        # One reading by shared pulses can be off: those of a day before, and those since, must each say so alone.
        readings = [found, found.get("day_before"), found.get("day_since")] if by == "shared" else [found]
        return {**{k: v for k, v in found.items() if k not in ("day_before", "day_since", "named")}, "by": by,
                "distance_km": _distance_km(found["lat"], found["lon"], lat, lon),
                "check_pin": self.pin is not None and all(r is not None and doubtful(r) for r in readings),
                "used": list(self.pulse_site) if self.pulse_site and not self.pin else None}

    @classmethod
    def from_row(cls, row: dict) -> RadarTrack:
        recent = _load_fits(row)
        return cls(
            iid=row["iid"], id=row["id"], number=row["number"], fits=row["fits"], first_seen=row["first_seen"],
            last_seen=row["last_seen"], recent=recent,
            pin=None if row["pin_lat"] is None else Pin(row["pin_lat"], row["pin_lon"], row["pin_note"]),
            fingerprint=_json_or_none(row.get("fingerprint")),
            pattern=_json_or_none(row.get("pattern")),
            place_history=_load_place_history(row.get("place_history")),
            held=row["number"] is None and row["fits"] >= _CONFIRMED_FITS,
            found=sorted({*row.get("found", ()), *(f.ts for f in recent)})[-_KEPT_FOUND:],
        )


def _load_fits(row: dict) -> list[Fit]:
    """A saved radar's recent fits. If they cannot be read, one at its saved place, so that the
    radar and its pin are kept."""
    try:
        fits = [Fit(*f) for f in json.loads(row["recent_fits"])]
        _middle(fits), median(f.period_s for f in fits)
        return fits
    except (ValueError, TypeError):
        logging.getLogger(__name__).warning("Radar %s: its recent fits cannot be read; kept at its saved place", row["id"])
        return [Fit(row["last_seen"], row["period_s"], row["lat"], row["lon"], 0)]


def _json_or_none(text: str | None) -> dict | None:
    """A saved JSON object; None if absent (rows from before the column) or unreadable."""
    if not text:
        return None
    try:
        value = json.loads(text)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def _place(row: dict) -> tuple[float, float, str]:
    """Where a radar is taken to be: its pin, else where its pulses put it if that is in use, else its fits.
    Manual satellite pins remain authoritative until edited or removed."""
    if row["pin_lat"] is not None:
        return row["pin_lat"], row["pin_lon"], "pin"
    if row["pulse"] and row["pulse"]["used"]:
        return *row["pulse"]["used"], "pulses"
    return row["lat"], row["lon"], "fits"


def _may_copy(row: dict, source: dict) -> bool:
    """Whether a confirmed radar could be a copy of another, by all but where they are and point."""
    return (
        row["pin_lat"] is None and bin(source["iid"] ^ row["iid"]).count("1") == 1
        and source["fits"] > row["fits"]
        and (source["pin_lat"] is not None or source["fits"] >= _GHOST_FIT_RATIO * row["fits"])
        and abs(source["period_s"] / row["period_s"] - 1) < _GHOST_PERIOD
    )


def _places_apart_km(a: dict, b: dict) -> float:
    return _distance_km(*_place(a)[:2], *_place(b)[:2])


def _ghosts(rows: list[dict], by_beam: dict[int, int]) -> dict[int, dict]:
    """Confirmed radars that are copies of a radar on a code one bit away (see ``_GHOST_FIT_RATIO``),
    by id, each with the row of the radar it copies. A copy stands where its source does, or was seen
    to point with it: ``by_beam`` gives those, source id by copy id (``RadarTracks.watch_copies``).
    A pinned radar is never a copy, and a copy is never a source: sources are taken pinned first,
    then by most fits."""
    confirmed = [row for row in rows if row["confirmed"] and row["id"] is not None]
    order = sorted(confirmed, key=lambda row: (row["pin_lat"] is None, -row["fits"]))
    ghosts: dict[int, dict] = {}
    # Most fits first: a radar's possible sources have more fits, so are decided before it.
    for row in sorted(confirmed, key=lambda row: -row["fits"]):
        for source in order:
            if source["id"] in ghosts or not _may_copy(row, source):
                continue
            if by_beam.get(row["id"]) == source["id"] or _places_apart_km(row, source) < _SAME_SITE_KM:
                ghosts[row["id"]] = source
                break
    return ghosts


def _compare(pin: Pin, row: dict) -> dict:
    """The pin and how the radar's fitted place compares with it.

    ``fits_elsewhere`` marks a confirmed radar whose fits are good and agree with
    each other, yet sit clearly away from the pin (not while its place and its
    spread come from different fit models). The legacy ``overridden``
    field remains false for older clients: disagreement only prompts review.
    """
    distance = _distance_km(pin.lat, pin.lon, row["lat"], row["lon"])
    loss = row.get("median_loss_s")
    elsewhere = (
        row["confirmed"] and not row["model_changing"] and distance >= _PIN_ELSEWHERE_KM
        and distance > _PIN_ELSEWHERE_SPREADS * (row["spread_km"] or 0)
        and (loss is None or loss < _GOOD_LOSS_S)
    )
    return {**pin._asdict(), "distance_km": distance, "agrees": distance < _PIN_AGREES_KM, "fits_elsewhere": elsewhere,
            "overridden": False}


def _copied(source: dict | None) -> dict | None:
    """The radar a copy copies, as the page names it."""
    return None if source is None else {key: source[key] for key in ("id", "iid", "number")}


class RadarTracks:
    """All known radars. Safe to use from several threads."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._save_lock = threading.Lock()  # so that an older row is never written last
        self._tracks: list[RadarTrack] = []
        self._unsaved: set[RadarTrack] = set()
        self._dropped: set[int] = set()
        self._held_prints: dict[int, list[dict]] = {}  # by code, for radars not listed yet
        self._pairs: dict[tuple[int, int], _PairBeams] = {}  # by radar ids, lower first; see merge_splits
        # Copies known by their beam (watch_copies): what was seen of each pair, by (copy, source) id, as
        # (when, the copy's phase epoch, degrees apart); and the copies found, source id by copy id.
        self._copy_beams: dict[tuple[int, int], list[tuple[float, float, float]]] = {}
        self._copies: dict[int, int] = {}
        self._no_sync_since: dict[int, float] = {}  # by radar id, while it has no usable sync; see follow_code_changes
        self.held = False  # the saved radars could not be read: take no fits until they are
        self._pulses_in_use = False  # the switch in Settings; see use_pulse_places

    def load(self, rows: list[dict]) -> None:
        with self._lock:
            self._tracks = [RadarTrack.from_row(row) for row in rows]
            self.held = False

    def hold(self) -> None:
        """Take no fits until ``load``: they would make a second list beside the saved one."""
        with self._lock:
            self.held = True

    def use_centres(self, positions: list[dict], now: float | None = None) -> list[dict]:
        """Take each radar's place from the stored estimates (``fit_comparison.latest_positions``).

        Call after loading and after each save, which works the estimates out. With ``now``, places
        that changed are recorded in the radars' place history. A radar without an estimate, or with
        fewer than _CENTRE_MIN_FITS fits of its newest fit model, keeps the median of its recent fits.
        The pulse places are weighed anew against them. Returns what changed by that, as ``use_pulse_places``.
        """
        centres = {row["id"]: tuple(row["positions"]["infoWeighted"])
                   for row in positions if row["n"] >= _CENTRE_MIN_FITS}
        with self._lock:
            for track in self._tracks:
                centre = centres.get(track.id)
                if centre == track.centre:
                    continue
                track.centre = centre
                if now is not None:
                    track.observe_place(now)
                    self._unsaved.add(track)
            return self._take_pulse_places(None)

    def use_pulse_places(self, answers: dict[int, dict], in_use: bool | None = None,
                         receiver_moved: bool = False, shared: dict[int, dict] | None = None) -> list[dict]:
        """Take where each radar's pulses put it (``pulse_place.places``), and where those it shares do
        (``pair_place.places``; None: as they were). One without a place there has none.

        ``in_use`` turns the use of them on or off (None: as it was): then a radar without a pin stands there, on the
        page and for the worker. New fits still join radars by the fits alone. ``receiver_moved``: they are worked out for
        another receiver position than those before, so each must be good enough to be taken anew. Returns one record per
        radar whose use of its place changed.
        """
        with self._lock:
            for track in self._tracks:
                found = answers.get(track.id)
                track.pulse = found if found and "lat" in found else None
                if shared is None:
                    continue
                found = shared.get(track.id)
                # From pulses on the code it had before, while the change of it could not be saved: not its own.
                track.shared_said = (
                    found if found and "lat" in found and found.get("code", track.iid) == track.iid else None)
            return self._take_pulse_places(in_use, receiver_moved)

    def set_pulses_in_use(self, in_use: bool) -> list[dict]:
        """The switch in Settings, at once with the places known now."""
        with self._lock:
            return self._take_pulse_places(in_use)

    def _take_pulse_places(self, in_use: bool | None, afresh: bool = False) -> list[dict]:
        if in_use is not None:
            self._pulses_in_use = in_use
        changes = []
        for track in self._tracks:
            before = track.pulse_site
            if afresh:
                track.pulse_site = track.pulse_by = None
            said = track.shared_said
            track.shared = said if said and track.bears_out(said, self._tracks) else None
            track.take_pulse_place(self._pulses_in_use)
            if track.pulse_site != before and track.pin is None:
                changes.append({"radar": track.id, "iid": track.iid, "from": before, "to": track.pulse_site,
                                "by": track.pulse_by,
                                "km": _distance_km(*(before or track.place), *(track.pulse_site or track.place))})
        return changes

    def snapshot(self, now: float | None = None) -> list[dict]:
        now = time.time() if now is None else now
        with self._lock:
            return [
                {
                    **track.page_row(), "confirmed": track.confirmed, "held": track.held, "fingerprint": track.fingerprint,
                    "median_loss_s": track.median_loss_s, "sync": track.current_sync(now),
                }
                for track in self._tracks
            ]

    def detail(self, track_id: int) -> dict | None:
        """One radar with its recent fits, each placed in km east and north of its pin, else of its place.

        ``fit_offsets_km`` holds the same fits from the fitted place, and ``ghost_of`` names the radar
        it copies, as in the radar list.
        """
        with self._lock:
            track = next((t for t in self._tracks if t.id == track_id), None)
            if track is None:
                return None
            row = {
                **track.page_row(), "confirmed": track.confirmed, "held": track.held, "fingerprint": track.fingerprint,
                "median_loss_s": track.median_loss_s, "sync": track.current_sync(time.time()),
            }
            recent = track.used
            place_history = track.place_history
            set_aside = len(track.recent) - len(recent)
        del row["recent_fits"]
        # Recent fits of an older fit model, left out of its place and spread.
        row["set_aside_fits"] = set_aside
        own = Pin(row.pop("pin_lat"), row.pop("pin_lon"), row.pop("pin_note"))
        row["pin"] = None if own.lat is None else _compare(own, row)
        row["ghost_of"] = _copied(_ghosts(self.snapshot(), self._copies).get(track_id))
        ref_lat, ref_lon = (own.lat, own.lon) if own.lat is not None else (row["lat"], row["lon"])
        row["relative_to"] = "pin" if own.lat is not None else "place"
        row["place_offset"] = _offset_km(ref_lat, ref_lon, row["lat"], row["lon"])
        row["fit_offsets_km"] = _fit_offsets(row["lat"], row["lon"], recent)
        row["rolling_place_history"] = [
            {
                "ts": ts, "new_segment": start,
                "distance_km": None if row["pin"] is None else _distance_km(ref_lat, ref_lon, lat, lon),
                **_offset_km(ref_lat, ref_lon, lat, lon),
            }
            for ts, lat, lon, start in place_history
        ]
        row["recent"] = [
            {
                "ts": fit.ts, "period_s": fit.period_s, "lat": fit.lat, "lon": fit.lon, "bursts": fit.bursts,
                "loss_s": fit.loss_s, "halves_km": fit.halves_km,
                "distance_km": _distance_km(ref_lat, ref_lon, fit.lat, fit.lon),
                **_offset_km(ref_lat, ref_lon, fit.lat, fit.lon),
            }
            for fit in recent
        ]
        return row

    def pinned_period(self, iid: int, lat: float, lon: float) -> float | None:
        """The period of the radar on this code pinned at (lat, lon), if any.

        Code pins are copied from radar pins, so a code's pin usually marks one of its radars.
        """
        with self._lock:
            for track in self._tracks:
                pin = track.pin
                if (
                    track.iid == iid and pin is not None and pin.lat is not None and pin.lon is not None
                    and abs(pin.lat - lat) < 1e-6 and abs(pin.lon - lon) < 1e-6
                ):
                    return track.period_s
        return None

    def set_pin(self, track_id: int, pin: Pin | None) -> bool:
        """Set or clear one radar's own pin. False if there is no such radar."""
        with self._lock:
            track = next((t for t in self._tracks if t.id == track_id), None)
            if track is None:
                return False
            track.pin = pin
            # Whether it copies another radar is judged afresh.
            self._copies.pop(track_id, None)
            self._copy_beams = {k: v for k, v in self._copy_beams.items() if k[0] != track_id}
            self._unsaved.add(track)
            self._take_pulse_places(None)    # a radar that turns alike may stand by where this one is
            return True

    def overview(self) -> list[dict]:
        """Every radar for display, by code.

        ``also_on`` lists other codes with a confirmed radar of the same period and place, copies left out,
        and those pinned at another place: the operator knows them for two radars; ``also_ids`` lists those radars themselves;
        ``place`` is where the radar is taken to be (``_place``: its pin, else by its pulses, else its fits);
        ``fit_offsets_km`` holds each recent fit as [east, north] km from the fitted place
        (``lat``, ``lon``), oldest first, so the page can draw where the fits land;
        ``fitted_by`` says which fits that place comes from (``page_row``);
        ``ghost_of`` names the radar on a code one bit away it copies (``_ghosts``), else None.
        """
        rows = sorted(self.snapshot(), key=lambda row: (row["iid"], row["number"] or math.inf, row["first_seen"]))
        confirmed = [row for row in rows if row["confirmed"]]
        ghosts = _ghosts(rows, self._copies)
        pins = {row["id"]: (row["pin_lat"], row["pin_lon"]) for row in rows if row["pin_lat"] is not None}

        def pinned_apart(a, b):
            return a in pins and b in pins and _distance_km(*pins[a], *pins[b]) > _SAME_PIN_KM

        for row in rows:
            row["ghost_of"] = _copied(ghosts.get(row["id"]))
            row["fit_offsets_km"] = _fit_offsets(row["lat"], row["lon"], _used([Fit(*f) for f in json.loads(row.pop("recent_fits"))]))
            lat, lon, source = _place(row)
            row["place"] = {"lat": lat, "lon": lon, "source": source}
            own = Pin(row.pop("pin_lat"), row.pop("pin_lon"), row.pop("pin_note"))
            row["pin"] = None if own.lat is None else _compare(own, row)
            same = [
                other for other in confirmed
                if other["iid"] != row["iid"] and other["id"] not in ghosts and not pinned_apart(row["id"], other["id"])
                and abs(other["period_s"] / row["period_s"] - 1) < _SAME_PERIOD
                and _distance_km(row["lat"], row["lon"], other["lat"], other["lon"]) < _SAME_SITE_KM
            ]
            row["also_on"] = sorted({other["iid"] for other in same})
            row["also_ids"] = sorted(other["id"] for other in same if other["id"] is not None)
        return rows

    def radar_lists(self) -> dict[int, list[dict]]:
        """Every confirmed radar on each code, by id, for the worker's per-radar sync.

        Preserve the pin exactly. Round only the other locations, so that very small
        changes in the fits are not sent on every fit. A radar seen at more than one
        speed also sends ``speeds_s``, its current one first; one whose beam width is
        known sends ``beam_deg``. Copies of a radar on a
        code one bit away (``_ghosts``) are left out: their bursts are that radar's.
        """
        lists: dict[int, list[dict]] = {}
        with self._lock:
            patterns = {track.id: track.pattern for track in self._tracks if track.pattern is not None}
            speeds = {track.id: track.speeds for track in self._tracks if len(track.speeds) > 1}
            beams = {track.id: beam for track in self._tracks if (beam := track.beam_deg) is not None}
        rows = self.snapshot()
        ghosts = _ghosts(rows, self._copies)
        for row in sorted(rows, key=lambda row: (row["iid"], row["id"] or 0)):
            if not row["confirmed"] or row["id"] is None or row["id"] in ghosts:
                continue
            lat, lon, source = _place(row)
            if source != "pin":
                lat, lon = round(lat, 4), round(lon, 4)
            lists.setdefault(row["iid"], []).append({
                "id": row["id"], "period_s": round(row["period_s"], 5),
                "lat": lat, "lon": lon, "source": source,
                **({"pattern": patterns[row["id"]]} if row["id"] in patterns else {}),
                **({"speeds_s": [round(s, 5) for s in speeds[row["id"]]]} if row["id"] in speeds else {}),
                **({"beam_deg": round(beams[row["id"]], 1)} if row["id"] in beams else {}),
            })
        return lists

    def tentative_counts(self) -> dict[int, int]:
        """How many tentative radars each code has, for codes with any."""
        counts: dict[int, int] = {}
        with self._lock:
            for track in self._tracks:
                if not track.confirmed:
                    counts[track.iid] = counts.get(track.iid, 0) + 1
        return counts

    def origins(self, codes: dict[int, float]) -> dict[int, dict]:
        """The position of the radar each code's base period belongs to, for the worker's beam model.

        ``codes`` maps a code to its base period. The radar is the confirmed one nearest in period,
        within 1 %. If others are too close in period to tell apart by their fits, the one of them
        with a pin is chosen; if none or several have one, the one whose sync period (else fit period)
        is clearly closest to the code's (see ``_closest_by_sync``), and if none is, there is none.
        Its position is given by ``_place``: its pin, else where its pulses or its fits put it.
        Copies of a radar on a code one bit away (``_ghosts``) are never chosen.
        """
        snapshot = self.snapshot()
        ghosts = _ghosts(snapshot, self._copies)
        rows = [row for row in snapshot if row["confirmed"] and row["id"] not in ghosts]
        result = {}
        for iid, period_s in codes.items():
            matches = sorted(
                ((abs(row["period_s"] / period_s - 1), row) for row in rows
                 if row["iid"] == iid and period_s > 0 and abs(row["period_s"] / period_s - 1) < _SAME_PERIOD),
                key=lambda pair: pair[0],
            )
            if not matches:
                continue
            chosen = matches[0][1]
            rivals = [
                row for error, row in matches[1:]
                if abs(row["period_s"] / chosen["period_s"] - 1) < _PERIODS_APART
                or math.isclose(error, matches[0][0], abs_tol=math.ulp(1.0))
            ]
            if rivals:
                pinned = [row for row in [chosen, *rivals] if row["pin_lat"] is not None]
                chosen = pinned[0] if len(pinned) == 1 else _closest_by_sync(period_s, pinned or [chosen, *rivals])
                if chosen is None:
                    continue
            lat, lon, source = _place(chosen)
            result[iid] = {"lat": lat, "lon": lon, "period_s": chosen["period_s"], "track_id": chosen["id"], "source": source}
        return result

    def code_pins(self, following: dict[int, int | None]) -> dict[int, Pin]:
        """One pin per code: that of the radar the code's timing follows, if it has one.

        ``following`` maps a code to the id of the radar its timing follows. A code whose followed
        radar has no pin takes the pin of its confirmed, then most-fitted, pinned radar.
        """
        pinned: dict[int, list[RadarTrack]] = {}
        with self._lock:
            for track in self._tracks:
                if track.pin is not None:
                    pinned.setdefault(track.iid, []).append(track)
            result = {}
            for iid, tracks in pinned.items():
                followed = next((t for t in tracks if t.id is not None and t.id == following.get(iid)), None)
                best = followed or max(tracks, key=lambda t: (t.confirmed, t.fits))
                result[iid] = best.pin
            return result

    def adopt_code_pins(self, code_pins: dict[int, Pin]) -> tuple[dict[int, int | None], dict[int, str]]:
        """Give each code's old pin to the radar it marks, once: the confirmed radar on that code
        within 25 km of it, if there is exactly one.

        Returns the codes placed (with the radar's id; None if it was not yet saved) and, for the
        others, why not. A radar that already has a pin keeps it; the code's pin counts as placed
        only if the two agree.
        """
        placed: dict[int, int | None] = {}
        refused: dict[int, str] = {}
        with self._lock:
            for iid, pin in sorted(code_pins.items()):
                near = sorted(
                    (_distance_km(pin.lat, pin.lon, *t.site), n, t)
                    for n, t in enumerate(self._tracks) if t.iid == iid and t.confirmed
                )
                near = [(distance, track) for distance, _, track in near if distance < _PIN_SHOWN_KM]
                if not near:
                    refused[iid] = "no confirmed radar within 25 km"
                elif len(near) > 1:
                    refused[iid] = "more than one confirmed radar within 25 km"
                else:
                    track = near[0][1]
                    if track.pin is None:
                        track.pin = pin
                        self._unsaved.add(track)
                    elif _distance_km(pin.lat, pin.lon, track.pin.lat, track.pin.lon) >= _PIN_AGREES_KM:
                        refused[iid] = "the radar already has a different pin"
                        continue
                    placed[iid] = track.id
        return placed, refused

    def on_site_fit(self, message: dict) -> None:
        """Take a SITE_FIT message from the worker."""
        def optional(key: str) -> float | None:
            return None if message.get(key) is None else float(message[key])

        fit = _ObservedFit(
            float(message["ts"]), float(message["p"]), float(message["la"]), float(message["lo"]), int(message["n"]),
            optional("ls"), optional("hk"),  # older workers do not send them
            None if message.get("mv") is None else int(message["mv"]),  # nor this
        )
        if (not all(math.isfinite(v) for v in fit if v is not None) or fit.period_s <= 0
                or abs(fit.lat) > 90 or abs(fit.lon) > 180 or any(v is not None and v < 0 for v in fit[5:7]) or (fit.model is not None and fit.model < 1)):
            raise ValueError(f"impossible site fit {fit}")
        fit.evidence = worker_evidence(message)
        self.add(int(message["i"]), fit)

    def reset_timing(self) -> None:
        """Keep established sites, pins and fingerprints; drop live evidence."""
        with self._lock:
            for track in self._tracks:
                track.sync = None
            self._held_prints.clear()
            for pair in self._pairs.values():
                pair.forget_agreement()

    def on_radar_sync(self, message: dict) -> bool:
        """Take a RADAR_SYNC message from the worker. False if it names no radar on its code.

        They come in order over one connection, so the latest received is kept.
        """
        sync = _radar_sync(message)
        radar_id, iid = int(message["ri"]), int(message["i"])
        with self._lock:
            track = next((t for t in self._tracks if t.id == radar_id and t.iid == iid), None)
            if track is None:
                return False
            track.sync = sync
            return True

    def on_fingerprint(self, message: dict) -> bool:
        """Take a RADAR_FINGERPRINT message from the worker.

        A known ID never falls back to a different radar. A provisional
        report may identify a fit or have only period evidence. Hold reports
        for missing fits, never ones already known to be ambiguous.
        """
        fp = _fingerprint(message)
        iid = int(message["i"])
        with self._lock:
            track, reason = self._fingerprint_track(iid, fp)
            if reason in ("ambiguous", "unknown_id"):
                return False
            if track is None:
                held = self._held_prints.setdefault(iid, [])
                held[:] = [h for h in held if fp["ts"] - h["ts"] < _HOLD_PRINT_S][-_HELD_PRINTS + 1:] + [fp]
                return False
            if not _attach(track, fp):
                return False
            self._unsaved.add(track)
            return True

    def _fingerprint_track(self, iid: int, fp: dict) -> tuple[RadarTrack | None, str]:
        """The family ID is worker-local provenance, never a permanent track ID."""
        candidates = [t for t in self._tracks if t.iid == iid]
        if "radar_id" in fp:
            match = next((t for t in candidates if t.id == fp["radar_id"]), None)
            if match is None:
                return None, "unknown_id"
            if "fit_lat" in fp and _distance_km(*match.site, fp["fit_lat"], fp["fit_lon"]) >= _SAME_SITE_KM:
                return None, "ambiguous"  # the physical site contradicts the pattern
            return match, "radar_id"
        period = fp["period_s"]
        near = [t for t in candidates if t.turns_at(period)]
        if "fit_lat" in fp:
            near = [t for t in near if _distance_km(*t.site, fp["fit_lat"], fp["fit_lon"]) < _SAME_SITE_KM]
            if len(near) > 1:
                return None, "ambiguous"
        if not near:
            return None, "waiting"
        near.sort(key=lambda t: abs(t.period_s - period))
        if len(near) > 1:
            best, other = near[:2]
            if (abs(other.period_s / best.period_s - 1) < _PERIODS_APART
                    or abs(other.period_s - period) <= abs(best.period_s - period)
                    or abs(other.period_s - period) < _CLEARLY_CLOSER * abs(best.period_s - period)):
                return None, "ambiguous"
        return near[0], "site" if "fit_lat" in fp else "period"

    def add(self, iid: int, fit: Fit) -> RadarTrack | None:
        """Give the fit to the radar with the closest compatible site, refusing an exact distance tie.
        One that mostly repeats bursts the radar was already fitted from changes nothing."""
        with self._lock:
            if self.held:
                return None
            self._drop_old_tentative(fit.ts)
            near = [
                (track.distance_km(fit), index) for index, track in enumerate(self._tracks)
                if track.iid == iid and track.turns_at(fit.period_s)
            ]
            distance, index = min(near, default=(math.inf, -1))
            if distance < (self._tracks[index].join_km if near else _SAME_SITE_KM):
                if sum(km == distance for km, _ in near) > 1:
                    logging.getLogger(__name__).warning(
                        "Ambiguous site fit on IID %s: equally close to multiple tracks; no assignment", iid,
                    )
                    return None
                track = self._tracks[index]
            else:
                track = RadarTrack(iid)
                self._tracks.append(track)
            if track.add(fit) and track.centre is None:  # else once the save has worked out its new centre
                track.observe_place(time.time())
            self._take_held_prints(iid, fit.ts)
            self._hold(track)
            self._unsaved.add(track)
            return track

    def _hold(self, track: RadarTrack) -> None:
        """Number an entry with fits enough to be a radar, unless it may be a copy of one: then it is held back."""
        if track.fits < _CONFIRMED_FITS or track.number is not None:
            return
        track.held = track.pin is None and any(_may_be(track, known) for known in self._tracks)
        if not track.held:
            track.number = 1 + max((t.number or 0 for t in self._tracks if t.iid == track.iid), default=0)
            self._unsaved.add(track)

    def merge_splits(self, now: float) -> list[dict]:
        """Join entries that are one radar split in two, and look again at those held back; call once a minute.

        Two entries on one code, both saved, are one radar when their fitted periods are within
        _PERIODS_APART, their pulse spacings agree and their pins, if both have one, mark one place, and either
        - "beam": their syncs turn as one and point within _SAME_BEAM_DEG, _SAME_BEAM_SAMPLES
          samples in a row over _SAME_BEAM_S up to now, never _SAME_BEAM_GAP_S apart and from the same
          places, with those places within _SAME_BEAM_KM; or
        - "site": the two have never pointed apart in _SAME_BEAM_S of watching (so after a restart
          their syncs can arrive and veto first), at least one has no usable sync now, and their
          places are within the larger of their join distances (``join_km``), or within _SPLIT_KM
          if either is confirmed.
        A pair whose beams were _APART_BEAM_DEG apart _APART_SAMPLES times is not joined in either way.
        Whatever the beams, two watched for _SAME_BEAM_S are one ("site") when their places are within
        _FAR_SPLIT_KM and they were ``_never_together``: a copy takes its radar's bursts, so that the
        radar's own sync wanders off.
        With places within _SPLIT_KM both beam limits are _SPLIT_DEG_PER_KM wider for each km between them.
        Entries whose periods are _PERIODS_APART to _SPEED_APART apart are one radar at two speeds
        ("speed", ``_same_radar_two_speeds``) when both have a fingerprint and the spacings agree.
        The pinned entry is kept, else the confirmed one numbered first, else the older; the
        other's fits move to it and it leaves the list. Returns one record per join.
        """
        merges = []
        with self._lock:
            done: set[int] = set()
            live = {t.id for t in self._tracks if t.id is not None}
            self._pairs = {k: v for k, v in self._pairs.items() if k[0] in live and k[1] in live}
            for track in self._tracks:
                if track.held:  # its pulse spacing may have come, or its neighbour's next fit
                    self._hold(track)
            tracks = sorted((t for t in self._tracks if t.id is not None), key=lambda t: t.id)
            for i, a in enumerate(tracks):
                for b in tracks[i + 1:]:
                    if a.id in done or b.id in done or a.iid != b.iid:
                        continue
                    if not _spacings_agree(a, b) or _pins_differ(a, b):
                        continue
                    periods_apart = abs(a.fit_period_s / b.fit_period_s - 1)
                    if periods_apart < _PERIODS_APART:
                        how = self._same_radar(a, b, now)
                    elif periods_apart < _SPEED_APART and a.fingerprint is not None and b.fingerprint is not None:
                        how = self._same_radar_two_speeds(a, b, now)
                    else:
                        continue
                    if how is None:
                        continue
                    keep, gone = sorted((a, b), key=_keep_order)
                    merges.append(self._merge(keep, gone, how, now))
                    done.add(gone.id)
        return merges

    def _same_radar(self, a: RadarTrack, b: RadarTrack, now: float) -> str | None:
        pair = self._pairs.setdefault((a.id, b.id), _PairBeams(watched_since=now))
        apart_km = _distance_km(*a.site, *b.site)
        places = [(t.pin.lat, t.pin.lon) if t.pin else t.place for t in (a, b)]
        if apart_km < _FAR_SPLIT_KM and now - pair.watched_since >= _SAME_BEAM_S and _never_together(a, b):
            return "site"
        near = apart_km < _SPLIT_KM
        misplaced_deg = _SPLIT_DEG_PER_KM * apart_km if near else 0.0
        beams = _beams_apart(a.current_sync(now), b.current_sync(now))
        if pair.agree and (now - pair.agree_last > _SAME_BEAM_GAP_S
                           or any(_distance_km(*was, *is_) >= _MOVED_KM for was, is_ in zip(pair.places, places))):
            pair.forget_agreement()
        if beams is not None:
            apart, same_turn = beams
            if apart <= _SAME_BEAM_DEG + misplaced_deg and same_turn:
                pair.agree += 1
                pair.agree_since, pair.agree_last = pair.agree_since or now, now
                pair.places = pair.places or places
            else:
                pair.forget_agreement()
                pair.differed = True
                if apart > _APART_BEAM_DEG + misplaced_deg or not same_turn:
                    pair.apart += 1
        if pair.apart >= _APART_SAMPLES:
            return None
        if beams is not None and pair.agree >= _SAME_BEAM_SAMPLES and now - pair.agree_since >= _SAME_BEAM_S and apart_km < _SAME_BEAM_KM:
            return "beam"
        if (beams is None and not pair.differed and now - pair.watched_since >= _SAME_BEAM_S
                and (apart_km < max(a.join_km, b.join_km) or near and (a.confirmed or b.confirmed))):
            return "site"
        return None

    def _same_radar_two_speeds(self, a: RadarTrack, b: RadarTrack, now: float) -> str | None:
        """Two entries with one pulse spacing, periods _PERIODS_APART to _SPEED_APART apart: one radar at two speeds
        when they have been watched _SAME_BEAM_S, their places are within the larger join distance, and their syncs
        were not both usable with beams _APART_BEAM_DEG apart _APART_SAMPLES times (two radars turning at once). One
        radar turns at one speed at a time: the other entry is usable only on its beam, briefly."""
        pair = self._pairs.setdefault((a.id, b.id), _PairBeams(watched_since=now))
        beams = _beams_apart(a.current_sync(now), b.current_sync(now))
        if beams is not None and beams[0] > _APART_BEAM_DEG:
            pair.apart += 1
        if pair.apart >= _APART_SAMPLES or now - pair.watched_since < _SAME_BEAM_S:
            return None
        if _distance_km(*a.site, *b.site) < max(a.join_km, b.join_km):
            return "speed"
        return None

    def watch_copies(self, now: float) -> list[dict]:
        """Find copies placed away from their source by their beam; call once a minute.

        A radar that may copy another (``_may_copy``) and stands within _COPY_KM of it is its copy when
        _COPY_AGREE of at least _COPY_SAMPLES samples of their beams, over _COPY_SPAN_S or more of the
        last _COPY_WATCH_S, are within _SAME_BEAM_DEG. The source's sync must be usable; a usable sync
        of the suspect's own starts the watch again.
        A copy leaves the worker's list, so its sync ends and cannot be compared again: it stays a copy
        until it is pinned, no longer fits ``_may_copy``, or the backend restarts (then it is watched afresh).
        Returns one record per copy found.
        """
        rows = [row for row in self.snapshot(now) if row["confirmed"] and row["id"] is not None]
        ghosts = _ghosts(rows, self._copies)
        found = []
        watched: dict[tuple[int, int], list[tuple[float, float, float]]] = {}
        for row in rows:
            if row["id"] in ghosts:
                continue
            for source in rows:
                if source["id"] in ghosts or not _may_copy(row, source):
                    continue
                km = _places_apart_km(row, source)
                sync, source_sync = row["sync"], source["sync"]
                if km >= _COPY_KM or (sync and sync["usable"]):
                    continue
                key = (row["id"], source["id"])
                seen = [s for s in self._copy_beams.get(key, []) if now - s[0] <= _COPY_WATCH_S]
                watched[key] = seen
                if (_has_beam(sync) and _has_beam(source_sync) and source_sync["usable"]
                        and not (seen and seen[-1][1] == sync["phase_epoch_us"])):
                    seen.append((now, sync["phase_epoch_us"], _beam_gap(sync, source_sync)))
                agree = sum(gap <= _SAME_BEAM_DEG for _, _, gap in seen)
                if (len(seen) >= _COPY_SAMPLES and seen[-1][0] - seen[0][0] >= _COPY_SPAN_S
                        and agree >= _COPY_AGREE * len(seen)):
                    found.append({"ts": now, "radar": row["id"], "iid": row["iid"], "source": source["id"],
                                  "source_iid": source["iid"], "km": km, "samples": len(seen), "agree": agree})
                    break
        self._copy_beams = watched
        by_id = {row["id"]: row for row in rows}
        self._copies = {
            **{copy: source for copy, source in self._copies.items()
               if copy in by_id and source in by_id and _may_copy(by_id[copy], by_id[source])},
            **{f["radar"]: f["source"] for f in found},
        }
        return found

    def follow_code_changes(self, now: float) -> list[dict]:
        """Move a radar to the code it has changed to; call once a minute.

        A confirmed radar on one code (old) and one on another (new) are one radar that changed code when
        - their places are within _SAME_SITE_KM, their periods within _CODE_PERIOD, both have a pulse
          spacing and the two agree, and their pins, if both have one, mark one place;
        - the new one's first fit came as the old one's fits ended (_CODE_OVERLAP_S) or later;
        - the old one is silent (``_silent``): a radar whose replies are only copied to another code,
          or that uses two codes at once, is not.
        Nothing moves if either could pair with another radar as well, or is a copy (``_ghosts``): two
        copies of one radar, one after the other, look like a change. The new one may look like a copy
        of the old one, as it does on a code one bit away; the old one's silence shows it is not.
        The old entry is kept, with its id, pin and history, and takes the new one's code, number and
        fits; the new entry leaves the list. A change back is followed the same way.
        Returns one record per change.
        """
        with self._lock:
            tracks = [t for t in self._tracks if t.id is not None and t.confirmed]
            self._no_sync_since = {
                t.id: self._no_sync_since.get(t.id, now) for t in tracks
                if not (sync := t.current_sync(now)) or not sync["usable"]
            }
            known = [(t, t.site, t.fit_period_s) for t in tracks if t.fingerprint is not None]
            pairs = [
                (old, new)
                for old, old_site, old_period in known if self._silent(old, now)
                for new, new_site, new_period in known
                if old.iid != new.iid and new.first_seen >= old.last_seen - _CODE_OVERLAP_S
                and new.last_seen > old.last_seen
                and abs(old_period / new_period - 1) < _CODE_PERIOD
                and _spacings_agree(old, new) and not _pins_differ(old, new)
                and _distance_km(*old_site, *new_site) < _SAME_SITE_KM
            ]
            if not pairs:
                return []
            ghosts = _ghosts([{**t.page_row(), "confirmed": True} for t in tracks], self._copies)
            pairs = [
                (old, new) for old, new in pairs
                if old.id not in ghosts and (new.id not in ghosts or ghosts[new.id]["id"] == old.id)
            ]
            seen = Counter(t.id for pair in pairs for t in pair)
            return [self._change_code(old, new, now) for old, new in pairs if seen[old.id] == seen[new.id] == 1]

    def _silent(self, track: RadarTrack, now: float) -> bool:
        """No fit for _CODE_QUIET_S and _CODE_QUIET_GAPS of its usual gaps, and no usable sync for _SAME_BEAM_S."""
        since = self._no_sync_since.get(track.id)
        if since is None or now - since < _SAME_BEAM_S:
            return False
        gaps = [b.ts - a.ts for a, b in zip(track.recent, track.recent[1:])]
        usual = median(gaps) if gaps else 0.0
        return now - track.last_seen >= max(_CODE_QUIET_S, _CODE_QUIET_GAPS * usual)

    def _change_code(self, old: RadarTrack, new: RadarTrack, now: float) -> dict:
        record = {
            "ts": now, "radar": old.id, "from_iid": old.iid, "from_number": old.number, "last_fit_before": old.last_seen,
            "iid": new.iid, "number": new.number, "first_fit": new.first_seen,
            "gone": new.id, "gone_fits": new.fits, "km": _distance_km(*old.site, *new.site),
        }
        self._merge(old, new, "code", now)
        old.iid, old.number, old.sync = new.iid, new.number, None
        old.pulse = old.shared_said = old.shared = old.pulse_site = old.pulse_by = None  # from pulses on the old code
        # What was seen of its beam against others was on the old code.
        self._pairs = {k: v for k, v in self._pairs.items() if old.id not in k}
        return record

    def _merge(self, keep: RadarTrack, gone: RadarTrack, how: str, now: float) -> dict:
        record = {
            "ts": now, "iid": keep.iid, "how": how, "km": _distance_km(*keep.site, *gone.site),
            "kept": keep.id, "kept_number": keep.number, "gone": gone.id, "gone_number": gone.number,
            "gone_fits": gone.fits,
        }
        keep.recent = sorted([*keep.recent, *gone.recent], key=lambda f: f.ts)[-_KEPT_FITS:]
        keep.fits += gone.fits
        keep.found = sorted({*keep.found, *gone.found})[-_KEPT_FOUND:]
        keep._spans = [*keep._spans, *gone._spans][-_KEPT_SPANS:]
        keep.first_seen = min((t for t in (keep.first_seen, gone.first_seen) if t), default=0.0)
        keep.last_seen = max(keep.last_seen, gone.last_seen)
        keep.pin = keep.pin or gone.pin
        if gone.fingerprint is not None and (keep.fingerprint is None or gone.fingerprint["ts"] > keep.fingerprint["ts"]):
            keep.fingerprint, keep.pattern = gone.fingerprint, gone.pattern or keep.pattern
        if keep.confirmed and keep.number is None:
            keep.number = gone.number or 1 + max((t.number or 0 for t in self._tracks if t.iid == keep.iid), default=0)
        keep.observe_place(now)
        keep._joined += [*gone._joined, gone]
        self._tracks.remove(gone)
        self._unsaved.discard(gone)
        self._unsaved.add(keep)
        self._dropped.add(gone.id)
        return record

    def _take_held_prints(self, iid: int, now: float) -> None:
        held = self._held_prints.get(iid)
        if not held:
            return
        waiting = []
        for fp in sorted(held, key=lambda h: h["ts"]):
            if now - fp["ts"] >= _HOLD_PRINT_S:
                continue
            track, reason = self._fingerprint_track(iid, fp)
            if reason in ("ambiguous", "unknown_id"):
                continue
            if track is None:
                waiting.append(fp)
            elif _attach(track, fp):
                self._unsaved.add(track)
        self._held_prints[iid] = waiting

    def _drop_old_tentative(self, now: float) -> None:
        old = [t for t in self._tracks if not t.confirmed and t.pin is None and now - t.last_seen > _TENTATIVE_MAX_AGE_S]
        for track in old:
            self._tracks.remove(track)
            self._unsaved.discard(track)
            if track.id is not None:
                self._dropped.add(track.id)

    def save(self, write: Callable[[list[dict], list[int]], list[int]]) -> int:
        """Pass changed rows and dropped ids to ``write``, which returns the rows' ids.

        Returns how many rows were written.
        """
        with self._save_lock:
            return self._save(write)

    def _save(self, write: Callable[[list[dict], list[int]], list[int]]) -> int:
        with self._lock:
            tracks = [track for track in self._tracks if track in self._unsaved]
            dropped = self._dropped
            rows = [
                dict(track.to_row(), comparison=track._comparison.copy(),
                     joined=[(gone.id, gone._comparison.copy()) for gone in track._joined])
                for track in tracks
            ]
            self._unsaved, self._dropped = set(), set()
        if not rows and not dropped:
            return 0
        try:
            ids = write(rows, sorted(dropped))
        except Exception:
            with self._lock:
                self._unsaved.update(track for track in tracks if track in self._tracks)
                self._dropped |= dropped
            raise
        with self._lock:
            for track, row_id, row in zip(tracks, ids, rows, strict=True):
                track.id = row_id
                del track._comparison[:len(row["comparison"])]
                del track._joined[:len(row["joined"])]
        return len(rows)


ORIGIN_KEY = "IID_FIT_ORIGIN:"


RADARS_KEY = "IID_RADARS:"


class RadarListUpdates:
    """Each code's confirmed radars for the worker: all at connect, then only changes.

    ``tentative`` counts the code's radars not yet confirmed; the worker searches a
    code with any more often. Until 15 Dec 2026 the list also marked ``timing`` the
    radar each code's timing followed (from ``OriginUpdates.following``); only the
    worker's lane log used it, and each radar now syncs on its own lane.
    """

    def __init__(self, tracks: RadarTracks) -> None:
        self._tracks = tracks
        self._lock = threading.Lock()
        self._sent: dict[str, dict] = {}

    def _current(self) -> dict[str, dict]:
        lists = self._tracks.radar_lists()
        tentative = self._tracks.tentative_counts()
        return {
            f"{RADARS_KEY}{iid}": {
                "radars": list(lists.get(iid, [])),
                "tentative": tentative.get(iid, 0),
            }
            for iid in sorted(lists.keys() | tentative.keys())
        }

    def all(self) -> dict[str, dict]:
        """Every code's list, for a new connection."""
        with self._lock:
            self._sent = self._current()
            return dict(self._sent)

    def changed(self) -> dict[str, dict | None]:
        """Lists that differ from those sent; None clears one."""
        with self._lock:
            current = self._current()
            changes: dict[str, dict | None] = {key: None for key in self._sent if key not in current}
            changes |= {key: value for key, value in current.items() if self._sent.get(key) != value}
            self._sent = current
            return changes


def _closest_by_sync(period_s: float, rows: list[dict]) -> dict | None:
    """The radar whose period clearly matches the code's, among radars too close to tell apart by their fits.

    A radar's usable sync period is known to about 10 µs, far better than its fits' period, so the
    code's own period can still pick it: it must be within 0.1 % and at least twice as close as any other.
    """
    def error(row: dict) -> float:
        sync = row.get("sync") or {}
        period = sync.get("period_s") if sync.get("usable") else None
        period = period if isinstance(period, (int, float)) and period > 0 else row["period_s"]
        return abs(period / period_s - 1)

    ranked = sorted(rows, key=error)
    best = error(ranked[0])
    if best > _SYNC_PERIOD_MATCH or (len(ranked) > 1 and (
            error(ranked[1]) == best or error(ranked[1]) < _CLEARLY_CLOSER * best)):
        return None
    return ranked[0]


class OriginUpdates:
    """The worker's beam origins, all at connect, then only changes.

    A code's origin is the place of the radar its timing follows, else the code's own pin
    (the same order as its published position). Without either a code has no origin.
    A code's pin usually marks one of its radars, and then goes with that radar's period:
    the worker uses an origin only while the code's period agrees with it, so a pin that
    marks a different radar from the one the code's timing follows is not used.
    """

    def __init__(self, tracks: RadarTracks) -> None:
        self._tracks = tracks
        self._lock = threading.Lock()
        self._sent: dict[str, dict] = {}
        self._following: dict[int, int | None] = {}  # code -> id of the radar its timing follows
        self._places: dict[int, dict] = {}  # code -> its radar's place, as last worked out; replaced whole

    def _current(self, models: dict) -> dict[str, dict]:
        codes = {}
        for iid, model in models.items():
            period = getattr(model, "period_s", None)
            if not (0 < iid <= 255 and isinstance(period, (int, float)) and math.isfinite(period) and period > 0):
                continue
            codes[iid] = float(period)
        origins = self._tracks.origins(codes)
        self._following = {iid: origin["track_id"] for iid, origin in origins.items()}
        self._places = origins
        current = {
            f"{ORIGIN_KEY}{iid}": {"lat": origin["lat"], "lon": origin["lon"], "period_s": origin["period_s"]}
            for iid, origin in origins.items()
        }
        for iid, period in codes.items():
            lat, lon = getattr(models[iid], "manual_lat", None), getattr(models[iid], "manual_lon", None)
            if iid not in origins and lat is not None and lon is not None:
                pinned = self._tracks.pinned_period(iid, float(lat), float(lon))
                current[f"{ORIGIN_KEY}{iid}"] = {"lat": float(lat), "lon": float(lon), "period_s": pinned or period}
        return dict(sorted(current.items(), key=lambda item: int(item[0][len(ORIGIN_KEY):])))

    def place(self, iid: int) -> dict | None:
        """The place of the radar a code's timing follows (lat, lon, period_s, track_id, source), if any."""
        return self._places.get(iid)

    def following(self) -> dict[int, int | None]:
        """For each code with an origin, the id of the radar it belongs to, as last sent."""
        with self._lock:
            return dict(self._following)

    def all(self, models: dict) -> dict[str, dict]:
        """Every origin, for a new connection."""
        with self._lock:
            self._sent = self._current(models)
            return dict(self._sent)

    def changed(self, models: dict) -> dict[str, dict | None]:
        """Origins that differ from those sent; None clears one."""
        with self._lock:
            current = self._current(models)
            changes: dict[str, dict | None] = {key: None for key in self._sent if key not in current}
            changes |= {key: value for key, value in current.items() if self._sent.get(key) != value}
            self._sent = current
            return changes


def code_pin_changes(models: dict, pins: dict[int, Pin], keep: set[int]) -> dict[int, Pin | None]:
    """Codes whose pin differs from ``pins``, with the pin each should now have (None: none).

    Codes in ``keep`` are left alone: their old pin could not be given to a radar.
    """
    changes: dict[int, Pin | None] = {}
    for iid in sorted(models.keys() | pins.keys()):
        if iid in keep:
            continue
        model, current = models.get(iid), None
        if model is not None and model.manual_lat is not None and model.manual_lon is not None:
            current = Pin(model.manual_lat, model.manual_lon, model.manual_note)
        wanted = pins.get(iid)
        if current != wanted:
            changes[iid] = wanted
    return changes

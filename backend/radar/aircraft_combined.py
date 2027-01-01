"""An aircraft's place from everything known at once, where the usual fit (aircraft_solver.py) finds no good one.

Few bearings, one distance, bursts of a radar we cannot name, individual replies that only say when some beam
passed, a place from a minute ago: each says too little alone. Here each gives every cell of a map a score, how much
better it fits an aircraft there than chance does, and the scores add up. From the best cell one fit takes all that
agrees with it, with the aircraft's movement. The map is most of the work: where the native library has it, C does it.

Such a place is always rough. Nothing learns from it, and no track is built on it, so an error in one goes no further.
"""
from __future__ import annotations

import math
import threading
from collections import Counter, defaultdict, deque
from functools import lru_cache

import numpy as np

from . import combined_native
from .aircraft_clusters import ASKS, HALF_DEG, HITS, LATE_DEG, SURE, Asking
from .aircraft_ranging import USUAL_HEIGHT_KM, azimuth, ecef, wrap
from .aircraft_solver import (BEAM_ONLY_DEG, BEARING_DEG, FASTEST_M_S, KM_PER_DEG, PATH_FITTED_KM, PATH_KM, ROUGH_KM,
                              WINDOW_US, Fix, _ellipse, _new_hints, _per_turn, places)

CELL_KM, MAP_KM = 3.0, 300.0
RADAR_KM = 400.0          # a radar further off than this is not taken to ask
BEYOND_KM = 40.0          # past the horizon: for the antennas' own height
MARGIN_KM = 30.0          # and for a radar that did measure something
SITES_KEPT = 150          # each takes 0.2 MB
FEWEST_CLUSTERS = 3
FEWEST_ASKED = 3          # where nothing else is known, radars that agree: two lines cross somewhere, whoever asked
FIRST_CELLS = 500         # the most likely ones, looked at first
SAME_US = 0.1e6           # a reply this near a burst whose radar is known says nothing more
# The share of measurements that are not what they seem, and of bursts from a radar we know.
WRONG, WRONG_TRACK, WRONG_START, KNOWN = 0.1, 0.1, 0.4, 0.35
BLUR_KM = 2.5             # a cell's size, and how far the aircraft moves in half the time
PATHS_KM = 600.0          # path lengths found by chance spread over this much
# A place must lead every other over RIVAL_KM away by CLEAR_LEAD, or by LEAD and agree with an earlier place that
# shares nothing with it. Where the usual fit has a rough one: by BETTER_LEAD, and state less error.
CLEAR_LEAD, LEAD, BETTER_LEAD = 8.0, 4.0, 6.0
RIVAL_KM = 20.0
RECENT_US = 125e6
NEAR_KM, NEAR_KM_S = 6.0, 0.2
MOST_MOVED_KM = 12.0      # a fit that ends further than this from its cell found something else
LEAST_PATHS = 0.5         # the share of path lengths that must agree
PATH_MISS = 4.0           # in usual misses: past this one does not
CLUSTER_DEG = 5.0         # so that nine places in ten are within the error given: set on two recordings, held on others
ALONE = 1.4               # with nothing but clusters, this much further: of 5,600 live checks 9 % are then outside
CLUSTER_MISS_DEG, CLUSTER_FAR_DEG, FAR_DEG, BEAM_FAR_DEG = 1.0, 2.5, 5.0, 6.0
HINT_DOUBT = 1.5
UNSURE_HEIGHT_KM = 0.4    # how far a path length may miss where the height is not known
PLACE_KM, SPEED_KM_S = 50.0, 0.2
TRACK_KM, TRACK_MISS = 30.0, 2.0  # an earlier track this far off does not count; and how many spreads off it counts less
STEPS_KM = 4.0, 2.0, 1.0, 0.5     # path lengths and a track draw the fit in gently: how far each may miss, step by step
STEPS = 9
# Per radar, cells are told apart by whole degree and by distance in steps of a factor 1.41 from 5 km on.
_NEAREST_KM, _CLASSES = 5.0, 14
_class_km = _NEAREST_KM * 2 ** (np.arange(_CLASSES) / 2 + 0.25)
_quarters = np.arange(0, 1440, 4)


class CombinedFit:
    """place() is for the solving thread alone."""

    def __init__(self, receiver: tuple[float, float], native: bool = True):
        self._native = native and combined_native.available
        self._receiver = receiver
        self._receiver_xyz = ecef(*receiver, 0.05)
        self._per_lon = KM_PER_DEG * math.cos(math.radians(receiver[0]))
        self._lock = threading.Lock()
        self._tried: dict[tuple, deque[tuple]] = {}   # per aircraft: tries with some lead: (time, place, last measured)
        steps = np.arange(-MAP_KM, MAP_KM + 1, CELL_KM)
        x, y = np.meshgrid(steps, steps)
        far = np.hypot(x, y)
        order = np.argsort(far, axis=None, kind="stable")  # nearest first, so a low aircraft needs only the first part
        self._far = far.ravel()[order]
        within = int(np.searchsorted(self._far, MAP_KM, side="right"))
        self._far, order = self._far[:within].astype(np.float32), order[:within]
        self._x, self._y = x.ravel()[order], y.ravel()[order]
        self._sites: dict[tuple, tuple[np.ndarray, np.ndarray]] = {}  # per radar place: each cell's bin, and distance

    def clear(self) -> None:
        with self._lock:
            self._tried = {}

    def prune(self, newest_us: float) -> None:
        with self._lock:
            for key, tried in list(self._tried.items()):
                while tried and tried[0][0] < newest_us - WINDOW_US - RECENT_US:
                    tried.popleft()
                if not tried:
                    del self._tried[key]

    def place(self, key, until_us: float, height_km: float | None, times, beams, bearings=(), paths=(), radars=None,
              hints=(), earlier=None, over: float | None = None) -> Fix | None:
        """Where the aircraft was at until_us, or None. All that is given is from the WINDOW_US before.

        times: of its clusters of individual replies, for beams, one per radar. earlier: a place from before all this.
        over: the error of the place there is already; without one, tries are remembered under key.
        """
        book = self._tried                # clear() makes a new one
        since_us, middle = until_us - WINDOW_US, until_us - WINDOW_US / 2
        radars = radars or {}
        bearings = [b for b in bearings if b.radar_id in radars]
        paths = _per_turn([p for p in paths if p.radar_id in radars], radars)
        hints = _new_hints(hints, bearings, paths, radars)
        reach = MAP_KM if height_km is None else 4.12 * math.sqrt(max(height_km, 0.0) * 1000) + BEYOND_KM
        radar_reach = RADAR_KM if height_km is None else reach
        n = int(np.searchsorted(self._far, reach))
        height = USUAL_HEIGHT_KM if height_km is None else height_km

        asking = self._asking(times, beams, bearings, paths, since_us, until_us)
        if not (asking or bearings or paths or hints):
            return None
        track = earlier and earlier.at(middle)
        known = bearings, paths, hints, radars, height, radar_reach, track and (track, earlier.confirmed, reach), asking
        best, lead, asked = self._native and self._best_native(n, *known) or self._best(n, *known)
        if lead < LEAD:
            return None
        x, y = float(self._x[best]), float(self._y[best])
        fix, here = self._refine(x, y, until_us, asked, bearings, paths, hints, radars, track, height,
                                 height_km is None)
        if fix is None:
            return None
        if over is not None:
            return fix if lead >= BETTER_LEAD and fix.error_km < over else None
        last = max((*(m.us for m in (*bearings, *paths, *hints)), *times[-1:]))
        with self._lock:
            tried = book.setdefault(key, deque())
            agrees = any(math.dist(here, there) < NEAR_KM + NEAR_KM_S * (middle - us) / 1e6
                         for us, there, latest in tried if latest < since_us and middle - us < RECENT_US)
            tried.append((middle, here, last))
        return fix if lead >= CLEAR_LEAD or agrees else None

    # -- the map

    def _best(self, n, bearings, paths, hints, radars, height, reach, track, asking):
        """The best of the first n cells, its lead over all further than RIVAL_KM from it, and who asked there."""
        score = np.zeros(n, np.float32)
        self._add_measured(score, bearings, paths, hints, radars, height, reach + MARGIN_KM)
        if track:
            (x, y), spread, wrong, peak = self._track(*track)
            off = np.stack([self._x[:n] - x, self._y[:n] - y])
            score += np.log(wrong + peak * np.exp(-0.5 * (off * np.linalg.solve(spread, off)).sum(0)))
        if asking:
            asking = Asking(*asking)
            score = self._add_asking(score, asking, reach)
        # Far away many cells score the same: the middle one, so that its neighbours do not count as another place.
        same = np.flatnonzero(score == score.max())
        best = int(same[np.hypot(self._x[same] - self._x[same].mean(), self._y[same] - self._y[same].mean()).argmin()])
        others = score[np.hypot(self._x[:n] - self._x[best], self._y[:n] - self._y[best]) > RIVAL_KM]
        lead = float(score[best] - others.max()) if len(others) else 0.0
        return best, lead, self._asked(best, asking, reach) if asking and lead >= LEAD else []

    def _best_native(self, n, bearings, paths, hints, radars, height, reach, track, asking):
        """The same by the native library, or None if it could not."""
        known = combined_native.Known(self._site)
        count, count_paths = _count(bearings, radars), _count(paths, radars)
        for b in bearings:
            known.add_direction(b.radar_id, radars[b.radar_id], b.deg, _log_by_quarter(BEARING_DEG, WRONG),
                                1 / math.sqrt(count[b.radar_id]))
        for p in paths:
            share = 1 / math.sqrt(count_paths[p.radar_id])
            if p.radar_id not in count:
                known.add_direction(p.radar_id, radars[p.radar_id], p.beam_deg, _log_by_quarter(BEAM_ONLY_DEG, WRONG), share)
            known.add_path(radars[p.radar_id], p.km, share)
        for h in hints:
            if len(h.options) == 1:
                (radar_id, deg), = h.options
                known.add_direction(radar_id, radars[radar_id], deg, _log_by_quarter(h.usual_deg, 1 - KNOWN))
            else:
                known.add_either([(radars[i], deg, _by_quarter(h.usual_deg)) for i, deg in h.options])
        if track:
            known.add_track(*(t := self._track(*track))[0], *t[1:])
        times, beams, since_us, until_us = asking or (np.empty(0), [], 0.0, 1.0)
        known.add_askers(beams, times)
        found = known.best((self._far, self._x, self._y), n, dict(
            wrong=WRONG, path_peak=(1 - WRONG) * PATHS_KM / (math.sqrt(math.tau) * 2 * BLUR_KM), path_usual=2 * BLUR_KM,
            known=KNOWN, clear_lead=CLEAR_LEAD, rival_km=RIVAL_KM, half_deg=HALF_DEG, late_deg=LATE_DEG, asks=ASKS,
            hits=HITS, first_cells=FIRST_CELLS),
            reach=reach + MARGIN_KM, asker_reach=reach, height_km=height, since_us=since_us, until_us=until_us)
        if found is None:
            return None
        best, lead, scores, whose = found
        return best, lead, [(b, times[whose == i]) for i, b in enumerate(beams) if scores[i] > SURE]

    def _latlon(self, x, y):
        return self._receiver[0] + y / KM_PER_DEG, wrap(self._receiver[1] + x / self._per_lon)

    def _xy(self, lat, lon):
        return wrap(lon - self._receiver[1]) * self._per_lon, (lat - self._receiver[0]) * KM_PER_DEG

    def _site(self, radar) -> tuple[np.ndarray, np.ndarray]:
        key = radar.lat, radar.lon
        if key not in self._sites:
            if len(self._sites) >= SITES_KEPT:  # fitted places move a little all day
                self._sites.clear()
            x, y = self._xy(*key)
            distance = np.hypot(self._x - x, self._y - y)
            towards = np.rint(azimuth(*key, *self._latlon(self._x, self._y))).astype(np.intp) % 360
            steps = 2 * np.log2(np.maximum(distance, _NEAREST_KM) / _NEAREST_KM)
            self._sites[key] = ((np.minimum(steps.astype(np.intp), _CLASSES - 1) * 360 + towards)
                                .astype(np.uint16), distance.astype(np.float32))
        return self._sites[key]

    def _asking(self, times, beams, bearings, paths, since_us, until_us) -> tuple | None:
        """What Asking takes, for the radars that measured nothing themselves."""
        if bearings and len(times):
            known = np.array([b.us for b in bearings])
            times = times[np.abs(times[:, None] - known).min(1) > SAME_US]
        measured = {m.radar_id for m in (*bearings, *paths)}
        beams = [b for b in beams if b.radar_id not in measured]
        if len(times) < FEWEST_CLUSTERS or not beams:
            return None
        return times, beams, since_us, until_us

    def _seen_from(self, asking: Asking, cells, reach):
        """Each cell's direction from each radar, and whether it is within reach."""
        sites = [self._site(b) for b in asking.radars]
        return np.stack([bins[cells] % 360 for bins, _ in sites]), np.stack([km[cells] < reach for _, km in sites])

    def _add_asking(self, score, asking: Asking, reach) -> np.ndarray:
        """The score with what the clusters say. Each may count once only, which takes long to work out, so only for the
        cells that could still lead or come near: no cell has more than with each radar scored alone. Others get none."""
        n = len(score)
        most = score.copy()
        for radar, alone in zip(asking.radars, asking.alone):
            bins, distance = self._site(radar)
            most += _over(np.broadcast_to(alone, (_CLASSES, 360)), bins[:n]) * (distance[:n] < reach)
        out = np.full(n, -np.inf, np.float32)
        cells = np.argpartition(-most, FIRST_CELLS)[:FIRST_CELLS] if n > FIRST_CELLS else np.arange(n)
        for _ in range(2):  # the likeliest, then all that these leave a chance
            if len(cells):
                out[cells] = score[cells] + asking.together(*self._seen_from(asking, cells, reach))[0].sum(0)
            cells = np.flatnonzero((most > out.max() - CLEAR_LEAD) & np.isneginf(out))
        return out

    def _asked(self, cell: int, asking: Asking, reach) -> list:
        """The radars that asked an aircraft there, each with the times of its own clusters."""
        scores, whose = asking.together(*self._seen_from(asking, [cell], reach))
        return [(b, asking.times[whose[0] == i]) for i, b in enumerate(asking.radars) if scores[i, 0] > SURE]

    def _add_measured(self, score, bearings, paths, hints, radars, height, reach) -> None:
        """Adds what the measurements say to the score. Those of one radar share its errors, so each counts for less."""
        n, tables = len(score), defaultdict(lambda: np.zeros((_CLASSES, 360), np.float32))
        count, count_paths = _count(bearings, radars), _count(paths, radars)
        for b in bearings:
            tables[b.radar_id] += _turned(_log_by_quarter(BEARING_DEG, WRONG), b.deg) / math.sqrt(count[b.radar_id])
        for p in paths:
            share = 1 / math.sqrt(count_paths[p.radar_id])
            if p.radar_id not in count:
                tables[p.radar_id] += _turned(_log_by_quarter(BEAM_ONLY_DEG, WRONG), p.beam_deg) * share
            _, distance = self._site(radars[p.radar_id])
            miss = np.hypot(distance[:n], height) + np.hypot(self._far[:n], height) - np.float32(p.km)
            usual = 2 * BLUR_KM
            score += np.log(WRONG + (1 - WRONG) * PATHS_KM / (math.sqrt(math.tau) * usual)
                            * np.exp(-0.5 * (miss / usual) ** 2)) * np.float32(share)
        several = defaultdict(list)
        for h in hints:
            if len(h.options) == 1:
                (radar_id, deg), = h.options
                tables[radar_id] += _turned(_log_by_quarter(h.usual_deg, 1 - KNOWN), deg)
            else:
                several[tuple(i for i, _ in h.options)].append(h)
        for radar_id, table in tables.items():
            bins, distance = self._site(radars[radar_id])
            far = distance[:n] >= reach
            one = _over(table, bins[:n])
            one[far] = table.min()
            score += one
        for ids, same in several.items():
            sites = [self._site(radars[i]) for i in ids]
            near = [distance[:n] < reach for _, distance in sites]
            for h in same:
                one = np.zeros(n, np.float32)
                for (bins, _), within, (_, deg) in zip(sites, near, h.options):
                    one += _over(_turned(_by_quarter(h.usual_deg), deg), bins[:n]) * within
                score += np.log(1 - KNOWN + KNOWN / math.sqrt(len(ids)) * one)

    def _track(self, track, confirmed: bool, reach: float):
        """Its place, how far it may be off, the share of tracks that are wrong, and the score of its very place."""
        wrong = WRONG_TRACK if confirmed else WRONG_START
        spread = track.spread[:2, :2] + 2 * np.eye(2)
        return self._xy(track.lat, track.lon), spread, wrong, (1 - wrong) * reach ** 2 / 2 / math.sqrt(np.linalg.det(spread))

    # -- the fit

    def _directions(self, x, y, asked, bearings, paths, hints, radars):
        """What says in which direction from a radar the aircraft was: (radar id, its place, time, degrees, usual miss,
        miss from which it counts less, and at all, kind)."""
        rows = []
        def add(radar_id, radar, us, deg, usual, far, kind, less=None):
            rows.append((radar_id, radar.lat, radar.lon, us, deg, usual, less or 2 * usual, far, kind))
        count, count_paths = _count(bearings, radars), _count(paths, radars)
        turns = defaultdict(list)
        for b in bearings:
            turns[b.radar_id].append(b.us)
            add(b.radar_id, radars[b.radar_id], b.us, b.deg, BEARING_DEG * count[b.radar_id] ** 0.25, FAR_DEG, _BEARING)
        for p in paths:  # it says roughly where the beam was, if no burst of that turn did
            if all(abs(p.us - us) > radars[p.radar_id].period_s * 0.5e6 for us in turns[p.radar_id]):
                add(p.radar_id, radars[p.radar_id], p.us, p.beam_deg, BEAM_ONLY_DEG * count_paths[p.radar_id] ** 0.25,
                    BEAM_FAR_DEG, _BEAM)
        place = self._latlon(x, y)
        for h in hints:
            miss, radar_id, deg = min((abs(float(wrap(deg - azimuth(radars[i].lat, radars[i].lon, *place)))), i, deg)
                                      for i, deg in h.options)
            if miss < FAR_DEG:
                add(radar_id, radars[radar_id], h.us, deg, h.usual_deg * HINT_DOUBT, FAR_DEG, _HINT)
        for beam, times in asked:
            pointed = beam.azimuth(times) + LATE_DEG
            for i in np.flatnonzero(np.abs(wrap(pointed - azimuth(beam.lat, beam.lon, *place))) < 2.4 * CLUSTER_FAR_DEG):
                add(beam.radar_id, beam, times[i], pointed[i], CLUSTER_DEG, CLUSTER_FAR_DEG, _REPLIES, CLUSTER_MISS_DEG)
        return rows

    def _refine(self, x, y, until_us, asked, bearings, paths, hints, radars, track, height, unsure):
        """The best cell moved to where all that agrees with it misses least, with the aircraft's movement.
        Its Fix, and its place in the middle of the time; None twice if there is none."""
        middle = until_us - WINDOW_US / 2
        rows = self._directions(x, y, asked, bearings, paths, hints, radars)
        ids, lat, lon, us, deg, usual, less, far, kind = (np.array(c) for c in (zip(*rows) if rows else [[]] * 9))
        site_x, site_y = self._xy(lat, lon) if rows else (lat, lon)
        s = (us - middle) / 1e6
        if paths:
            count = _count(paths, radars)
            path_s = np.array([(p.us - middle) / 1e6 for p in paths])
            path_km = np.array([p.km for p in paths])
            path_lat, path_lon = (np.array([getattr(radars[p.radar_id], k) for p in paths]) for k in ("lat", "lon"))
            path_xyz, (path_x, path_y) = ecef(path_lat, path_lon, 0.05), self._xy(path_lat, path_lon)
            path_usual = np.array([(PATH_KM if radars[p.radar_id].pinned else PATH_FITTED_KM) * count[p.radar_id] ** 0.25
                                   for p in paths])
            if unsure:
                path_usual = np.maximum(path_usual, UNSURE_HEIGHT_KM)
        state = np.array([x, y, 0.0, 0.0])
        before, hold = None, np.diag([1 / PLACE_KM, 1 / PLACE_KM, 1 / SPEED_KM_S, 1 / SPEED_KM_S])
        if track is not None:
            before = np.array([*self._xy(track.lat, track.lon), track.east, track.north])
            if math.dist(before[:2], (x, y)) < TRACK_KM:
                holds = [np.linalg.cholesky(np.linalg.inv(track.spread + np.diag([km ** 2, km ** 2, 0, 0]))).T
                         for km in (*STEPS_KM, 0.0)]
                state[2:] = before[2:]
            else:
                if track.confirmed:
                    return None, None
                before = None
        for step in range(STEPS + 1):    # the last only says how well all agrees where it ended
            design, misses = [], []
            if rows:
                east, north = state[0] + state[2] * s, state[1] + state[3] * s
                miss = wrap(deg - azimuth(lat, lon, *self._latlon(east, north)))
                near = np.abs(miss) < far * (1.6 if step < 3 else 1)
                away_x, away_y = east - site_x, north - site_y
                turn = np.degrees(1 / np.maximum(away_x ** 2 + away_y ** 2, 1.0)) * (1 + (miss / less) ** 2) ** -0.5 / usual
                design.append(np.stack([away_y * turn, -away_x * turn, away_y * turn * s, -away_x * turn * s], 1)[near])
                misses.append((miss * (1 + (miss / less) ** 2) ** -0.5 / usual)[near])
            if paths:
                east, north = state[0] + state[2] * path_s, state[1] + state[3] * path_s
                xyz = ecef(*self._latlon(east, north), height)
                out, back = np.linalg.norm(xyz - path_xyz, axis=-1), np.linalg.norm(xyz - self._receiver_xyz, axis=-1)
                off = path_km - out - back
                may = np.maximum(path_usual, STEPS_KM[step] if step < len(STEPS_KM) else 0)
                weight = (1 + (off / may / 2) ** 2) ** -0.5 / may
                along_x, along_y = (east - path_x) / out + east / back, (north - path_y) / out + north / back
                design.append(np.stack([along_x, along_y, along_x * path_s, along_y * path_s], 1) * weight[:, None])
                misses.append(off * weight)
            if before is not None:
                hold = holds[min(step, len(STEPS_KM))]
            known = hold @ ((before if before is not None else np.array([*state[:2], 0.0, 0.0])) - state)
            weight = (1 + known @ known / (2 * TRACK_MISS) ** 2) ** -0.5 if before is not None else 1.0
            jacobian = np.vstack([*design, hold * weight])
            if step == STEPS:
                break
            state += np.clip(np.linalg.lstsq(jacobian, np.concatenate([*misses, known * weight]), rcond=None)[0],
                             [-8, -8, -0.3, -0.3], [8, 8, 0.3, 0.3])
            state[2:] *= min(1.0, FASTEST_M_S / 1000 / max(math.hypot(*state[2:]), 1e-9))
        agree = np.abs(off) / may < PATH_MISS if paths else np.empty(0, bool)
        if math.dist(state[:2], (x, y)) > MOST_MOVED_KM or (paths and agree.mean() < LEAST_PATHS):
            return None, None
        if not (rows and near.any()) and not agree.any():
            return None, None  # only where the earlier place leads: that is known already, and how old it is
        # Only what is used counts: a hint that points elsewhere makes two radars' replies no surer.
        alone = before is None and not paths and not (rows and (near & (kind != _REPLIES)).any())
        on = np.eye(4)
        on[0, 2] = on[1, 3] = WINDOW_US / 2e6
        try:
            spread = on @ np.linalg.inv(jacobian.T @ jacobian) @ on.T
            minor, major, axis = _ellipse(spread)
        except np.linalg.LinAlgError:
            return None, None
        if major > ROUGH_KM:
            return None, None
        if alone:
            spread, minor, major = spread * ALONE ** 2, minor * ALONE, major * ALONE
        evidence = [{"kind": "bearing", "us": float(us[i]), "radar_id": ids[i].item(), "value": float(deg[i] % 360),
                     "hint": bool(kind[i] in (_HINT, _REPLIES)), "miss": float(miss[i]), "agrees": bool(near[i])}
                    for i in range(len(rows)) if near[i] or kind[i] != _REPLIES]
        evidence += [{"kind": "path", "us": p.us, "radar_id": p.radar_id, "value": p.km, "hint": False,
                      "miss": float(-m), "agrees": bool(ok)} for p, m, ok in zip(paths, off if paths else (), agree)]
        by_replies = {ids[i].item() for i in range(len(rows)) if near[i] and kind[i] == _REPLIES}
        pointing = {ids[i].item() for i in range(len(rows)) if near[i]}
        if alone and len(by_replies) < FEWEST_ASKED:
            return None, None
        lat, lon = self._latlon(*(on @ state)[:2])
        fix = Fix("rough", us=until_us, lat=float(lat), lon=float(lon), east_m_s=float(state[2] * 1000),
                  north_m_s=float(state[3] * 1000), error_km=major, minor_km=minor, major_deg=axis,
                  range_radars=len({p.radar_id for p, ok in zip(paths, agree) if ok}), bearing_radars=len(pointing),
                  reply_radars=len(by_replies), tracked=before is not None, evidence=sorted(evidence, key=lambda e: e["us"]),
                  basis="clusters" if alone else "combined", spread=spread)
        return fix, (float(state[0]), float(state[1]))


_BEARING, _BEAM, _HINT, _REPLIES = range(4)


def _count(measured, radars) -> dict:
    """For each radar that measured, how many measurements came from its place."""
    place = places({m.radar_id for m in measured}, radars)
    count = Counter(place[m.radar_id] for m in measured)
    return {i: count[at] for i, at in place.items()}


@lru_cache
def _by_quarter(usual: float) -> np.ndarray:
    """Per distance and quarter of a degree off: how much likelier an aircraft there makes a direction than chance does."""
    size = usual ** 2 + np.degrees(BLUR_KM / _class_km)[:, None] ** 2
    return (np.exp(-0.5 * wrap(np.arange(1440) / 4) ** 2 / size) * 360 / np.sqrt(math.tau * size)).astype(np.float32)


@lru_cache
def _log_by_quarter(usual: float, wrong: float) -> np.ndarray:
    """What such a direction adds to the score, if this share of them is not what it seems."""
    return np.log(wrong + (1 - wrong) * _by_quarter(usual))


def _turned(by_quarter: np.ndarray, deg: float) -> np.ndarray:
    """The same per distance and whole degree from the radar, for this direction."""
    return by_quarter.take((_quarters - round(deg * 4)) % 1440, axis=1)


def _over(table, bins) -> np.ndarray:
    return np.ascontiguousarray(table, np.float32).ravel().take(bins, mode="clip")

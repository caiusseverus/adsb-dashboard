"""The map of aircraft_combined.py in C (native/combined_map.c): the same sums in one call, without Python's lock.

best() is None where the library is missing or older than this; the Python there does it then.
"""
from __future__ import annotations

import logging

import numpy as np
from cffi import FFI

log = logging.getLogger(__name__)

_ffi = FFI()
_ffi.cdef("""
typedef struct { int n; const float *km; const double *x, *y; } map_cells_t;
typedef struct { const uint16_t *bin; const float *km; } map_site_t;
typedef struct { int site, turned; const float *by_quarter; float share; } map_pointing_t;
typedef struct { int site; float km, share; } map_path_t;
typedef struct { double x, y, xx, xy, yy, wrong, peak; } map_track_t;
typedef struct { int site; double period_us, epoch_us, offset_deg; } map_asker_t;
typedef struct {
    double reach, asker_reach, height_km;
    int paths; const map_path_t *path;
    const map_pointing_t *pointing;
    int tables; const int *table_counts;
    int eithers; const int *either_counts;
    const map_track_t *track;
    int askers, times; const map_asker_t *asker; const double *cluster_us;
    double since_us, until_us;
} map_known_t;
typedef struct {
    double wrong, path_peak, path_usual, known, clear_lead, rival_km;
    double half_deg, late_deg, asks, hits;
    int first_cells;
} map_rules_t;
typedef struct { int cell; double lead; double *scores; int16_t *whose; } map_best_t;
int combined_map(const map_cells_t *, const map_site_t *, const map_known_t *, const map_rules_t *, map_best_t *);
""")


def _load():
    try:
        from decode_cffi import _find_lib
        lib = _ffi.dlopen(_find_lib())
        lib.combined_map
        return lib
    except (ImportError, OSError, AttributeError):
        log.warning("The combined fit runs in Python, which takes longer: libdecode.so is missing or too old")
        return None


_lib = _load()
available = _lib is not None


class Known:
    """What one call is to score. All it points at is kept until then."""

    def __init__(self, site):
        """site(place): its two arrays, per cell."""
        self._site, self._numbers, self._kept = site, {}, []
        self._sites, self._paths, self._tables, self._eithers, self._askers = [], [], {}, [], []
        self._track, self._times = _ffi.NULL, np.empty(0)

    def _at(self, place) -> int:
        number = self._numbers.setdefault((place.lat, place.lon), len(self._sites))
        if number == len(self._sites):
            bins, km = self._site(place)
            self._sites.append((self._points("uint16_t[]", bins), self._points("float[]", km)))
        return number

    def _points(self, kind: str, values):
        self._kept.append(pointer := _ffi.from_buffer(kind, values))
        return pointer

    def _array(self, kind: str, values):
        self._kept.append(array := _ffi.new(f"{kind}[]", values or 1))  # never of no length
        return array

    def _pointing(self, place, deg: float, by_quarter, share: float) -> tuple:
        return self._at(place), -round(deg * 4) % 1440, self._points("float[]", by_quarter), share

    def add_path(self, place, km: float, share: float) -> None:
        self._paths.append((self._at(place), km, share))

    def add_direction(self, radar_id, place, deg: float, logs, share: float = 1.0) -> None:
        """All of one radar are one table: past its reach a cell gets the least of it."""
        self._tables.setdefault(radar_id, []).append(self._pointing(place, deg, logs, share))

    def add_either(self, options) -> None:
        """options: (place, degrees, table) of each radar it may be from."""
        self._eithers.append([self._pointing(place, deg, by_quarter, 1.0) for place, deg, by_quarter in options])

    def add_track(self, x: float, y: float, spread, wrong: float, peak: float) -> None:
        inverse = np.linalg.inv(spread)
        self._track = _ffi.new("map_track_t *", (x, y, inverse[0, 0], inverse[0, 1], inverse[1, 1], wrong, peak))

    def add_askers(self, beams, times) -> None:
        self._askers = [(self._at(b), b.period_s * 1e6, b.epoch_us, b.offset_deg) for b in beams]
        self._times = np.ascontiguousarray(times, np.float64)

    def best(self, cells, n: int, rules: dict, **limits) -> tuple[int, float, np.ndarray, np.ndarray] | None:
        """The best of the first n cells (their distance, x, y), its lead, and there each asker's score and whose
        each cluster is."""
        groups = [*self._tables.values(), *self._eithers]
        known = _ffi.new("map_known_t *", dict(
            limits, paths=len(self._paths), path=self._array("map_path_t", self._paths),
            pointing=self._array("map_pointing_t", [p for group in groups for p in group]),
            tables=len(self._tables), table_counts=self._array("int", [len(g) for g in self._tables.values()]),
            eithers=len(self._eithers), either_counts=self._array("int", [len(g) for g in self._eithers]),
            track=self._track, askers=len(self._askers), times=len(self._times),
            asker=self._array("map_asker_t", self._askers), cluster_us=self._points("double[]", self._times)))
        scores, whose = np.zeros(len(self._askers)), np.full(len(self._times), -1, np.int16)
        km, x, y = cells
        cells = _ffi.new("map_cells_t *", (n, self._points("float[]", km), self._points("double[]", x),
                                           self._points("double[]", y)))
        found = _ffi.new("map_best_t *", dict(scores=self._points("double[]", scores),
                                              whose=self._points("int16_t[]", whose)))
        done = _lib.combined_map(cells, self._array("map_site_t", self._sites), known,
                                 _ffi.new("map_rules_t *", rules), found)
        return (found.cell, found.lead, scores, whose) if done else None

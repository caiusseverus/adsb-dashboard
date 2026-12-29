"""Read-only, bounded Localise evidence for one ordered radar-core connection.

Receiver time determines order and lateness. A monotonic timer also expires
evidence if the receiver goes silent. The worker's coordinates are radar
origins. Aircraft position data stays on the eligibility side of the boundary.
"""
from __future__ import annotations

import heapq
import math
import threading
import time
from collections import Counter, deque
from dataclasses import dataclass

import msgpack

from .geo import _haversine_nm_simple


# Only the listed radar fields cross the retention boundary. In particular, future
# debugging metadata (e.g. an external position) cannot silently enter a replay.
_FIELDS = frozenset("""
    seq burst_id icao code centroid_us duration_us replies received_s first_us gaps_us
    reason method candidates radar_id period_s recurrences tentative lat lon
    origin_source origin_generation model_generation phase_source phase_epoch_us
    phase_offset_deg effective_period_s sync_age_s usable bearing_deg jitter_deg
""".split())

_VERSIONS = {1: 8, 2: 16}  # contract version: the most reply gaps an event may carry


@dataclass(frozen=True, slots=True)
class Beam:
    """Where a radar pointed: offset + 360 (t - epoch) / period, on the receiver clock (µs)."""
    at_us: float
    radar_id: int
    code: int
    lat: float
    lon: float
    pinned: bool
    period_s: float
    epoch_us: float
    offset_deg: float
    fit_deg: float
    beam_deg: float
    agreed_us: float | None = None  # when a burst last agreed with it; None from a worker that does not say

    def azimuth(self, us: float) -> float:
        return (self.offset_deg + 360 * (us - self.epoch_us) / (self.period_s * 1e6)) % 360


@dataclass(frozen=True, slots=True)
class Freshness:
    heard_s: float = 30
    adsb_s: float = 60  # the dashboard shows its own position no longer than this
    mlat_s: float = 15
    altitude_s: float = 15


@dataclass(frozen=True, slots=True)
class TargetEligibility:
    eligible: bool
    reason: str
    altitude_ft: int | None = None
    altitude_source: str | None = None
    maybe_ground: bool = False
    adsb_age_s: float | None = None  # since the last position it sent itself
    sends_adsb: bool = False         # it has sent one, or part of one


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def _uint(value):
    return type(value) is int and 0 <= value < 1 << 64


def _fresh(age, limit):
    return _finite(age) and 0 <= age <= limit


def target_eligibility(icao: int, aircraft: dict | None,
                       policy: Freshness = Freshness()) -> TargetEligibility:
    """Classify a live aircraft snapshot without forwarding its coordinates.

    Those that sent no ADS-B position lately are eligible, with or without MLAT.
    One such position is enough to be left out, trusted yet or not. sends_adsb
    is of one that has ever sent any while tracked: whether to place it is up to
    the caller.

    get_aircraft_live already masks unreliable barometric altitudes. Its position
    is the latest fix alone, so use that with its source; adsb_age_s is of the last
    one the aircraft sent itself, which MLAT may have replaced since.
    """
    if not aircraft:
        return TargetEligibility(False, "not_tracked")
    if (not _uint(icao) or not 0 < icao < 0xffffff
            or aircraft.get("icao") != f"{icao:06X}" or aircraft.get("address_conflict")):
        return TargetEligibility(False, "address_conflict")
    if not _fresh(aircraft.get("age"), policy.heard_s):
        return TargetEligibility(False, "stale_contact")
    if not _uint(aircraft.get("msg_count")) or aircraft["msg_count"] < 2:
        return TargetEligibility(False, "unconfirmed_address")

    altitude = aircraft.get("altitude")
    if aircraft.get("on_ground") or altitude == "ground" or aircraft.get("alt_baro") == "ground":
        return TargetEligibility(False, "ground")
    if not (_finite(altitude) and _fresh(aircraft.get("last_alt_age"), policy.altitude_s)
            and aircraft.get("altitude_reliable", True)):
        altitude = None
    else:
        altitude = int(altitude)

    source = aircraft.get("pos_source")
    mlat = source == "mlat" or (not source and aircraft.get("mlat"))
    last = aircraft.get("last_pos_age")
    adsb_age, mlat_age = aircraft.get("adsb_age_s"), aircraft.get("mlat_age_s")
    if last is not None or aircraft.get("pos_confident"):
        if not _finite(last) or last < 0:
            return TargetEligibility(False, "unknown_position_age")
        if mlat:
            mlat_age = last
        else:
            adsb_age = last
    if _fresh(adsb_age, policy.adsb_s):
        return TargetEligibility(False, "fresh_adsb", adsb_age_s=adsb_age, sends_adsb=True)
    if _fresh(mlat_age, policy.mlat_s):
        reason = "mlat"
    elif mlat or mlat_age is not None:
        reason = "intermittent_mlat"
    elif adsb_age is not None:
        reason = "stale_adsb"
    elif aircraft.get("adsb_position_heard"):  # one half of it, or halves too far apart
        reason = "incomplete_adsb"
    else:
        reason = "never_positioned"
    # readsb exposes its "ground" altitude as zero in AircraftState, but a low
    # aircraft in high pressure reports 0 ft too, so zero is only a warning.
    return TargetEligibility(True, reason, altitude, "barometric" if altitude is not None else None,
                             altitude == 0 and aircraft.get("on_ground") is not False, adsb_age,
                             adsb_age is not None or bool(aircraft.get("adsb_position_heard")))


def _group_sites(origins, overrides):
    """Connected components of the 3 km Phase 2 proximity rule, plus explicit IDs."""
    groups = {}
    for radar_id, (lat, lon) in sorted(origins.items()):
        if radar_id in overrides:
            continue
        neighbours = {site for other, site in groups.items()
                      if _haversine_nm_simple(lat, lon, *origins[other]) * 1852 <= 3000}
        canonical = min(neighbours, default=radar_id)
        if len(neighbours) > 1:
            for other, site in groups.items():
                if site in neighbours:
                    groups[other] = canonical
        groups[radar_id] = canonical
    groups.update((r, site) for r, site in overrides.items() if r in origins)
    return groups


class ObservationStore:
    """Keep decisions, including rejections, never an unbounded aircraft index.

    Sequences are ordered on the wire. Burst centroids can be out of order
    (different codes close independently). A model change retires only the
    affected lane. Returned snapshots are detached, including nested lists.
    """

    def __init__(self, *, max_events=40_000, max_bytes=12 * 1024 * 1024,
                 history_s=120, lateness_s=2, clock=time.monotonic, on_event=None, on_clear=None):
        """on_event(event) gets each admitted event and on_clear() every loss of all evidence so far (a new
        receiver clock or worker). A new radar list is not one: moved() then says which radars it moved. Both are called with the lock held."""
        if max_events < 1 or max_bytes < 1 or not 0 <= lateness_s <= history_s or history_s <= 0:
            raise ValueError("invalid observation bounds")
        self._max_events, self._max_bytes = max_events, max_bytes
        self._history_us, self._late_us = history_s * 1e6, lateness_s * 1e6
        self._clock = clock
        self._on_event, self._on_clear = on_event, on_clear
        self._lock = threading.Lock()
        self._counts = Counter()
        self._stream = None
        self._retired = deque(maxlen=8)
        self._overrides = {}
        self._site_revision = 0
        self._seq = self._dropped = 0
        self._epoch = self._generation = 0
        self._clear()

    def _clear(self, radar_list_only=False):
        self._heap = []
        self._ids = set()
        self._bytes = 0
        self._latest_us = self._latest_at = 0
        self._versions = {}
        self._origins = {}
        self._groups = None
        self._site_revision += 1
        if radar_list_only:
            return
        self._beams = {}  # radar id: its Beam reports, oldest first
        self._moved = {}  # radar id: when it last changed place or code
        if self._on_clear:
            self._on_clear()

    def reconnect(self):
        """Force a cold start even on reconnection to the same worker."""
        with self._lock:
            self._clear()
            self._counts["reconnects"] += 1

    def _evict(self, now):
        watermark = self._latest_us + (now - self._latest_at) * 1e6
        while self._heap:
            expired = self._heap[0][0] < watermark - self._history_us
            if not expired and len(self._heap) <= self._max_events and self._bytes <= self._max_bytes:
                break
            _, burst_id, _, _, _, payload = heapq.heappop(self._heap)
            self._bytes -= len(payload)
            self._ids.remove(burst_id)
            self._counts["expired" if expired else "evicted"] += 1

    def ingest_batch(self, batch: dict) -> int:
        """Return the number admitted, including no-fix evidence."""
        with self._lock:
            if (not isinstance(batch, dict) or type(batch.get("version")) is not int
                    or batch["version"] not in _VERSIONS):
                self._counts["version_mismatch"] += 1
                return 0
            stream = batch.get("receiver"), batch.get("session")
            epoch, generation = batch.get("epoch"), batch.get("generation")
            events, dropped = batch.get("events"), batch.get("dropped", 0)
            if (not all(isinstance(s, str) and 0 < len(s) <= 128 for s in stream)
                    or not all(map(_uint, (epoch, generation, dropped)))
                    or not isinstance(events, list) or len(events) > 32):
                self._counts["invalid_batch"] += 1
                return 0
            if stream != self._stream:
                if stream in self._retired:
                    self._counts["old_stream"] += 1
                    return 0
                if self._stream:
                    self._retired.append(self._stream)
                self._clear()
                self._stream = stream
                self._epoch, self._generation = epoch, generation
                self._seq = self._dropped = 0
            if epoch < self._epoch or generation < self._generation:
                self._counts["old_stream"] += 1
                return 0
            if (epoch, generation) != (self._epoch, self._generation):
                self._clear(radar_list_only=epoch == self._epoch)
                self._epoch, self._generation = epoch, generation
                self._counts["invalidations"] += 1
            if dropped > self._dropped:
                self._counts["worker_dropped"] += dropped - self._dropped
                self._dropped = dropped
            now = self._clock()
            self._evict(now)
            self._admit_beams(batch, now)
            return sum(self._admit(event, now, _VERSIONS[batch["version"]]) for event in events)

    def _admit_beams(self, batch, now):
        beams, at = batch.get("beams"), batch.get("beams_at_us")
        if not beams:
            return
        if not isinstance(beams, list) or len(beams) > 256 or not _finite(at) or at < 0:
            self._counts["invalid_beams"] += 1
            return
        for row in beams:
            try:
                beam = Beam(at, row["radar_id"], row["code"], row["lat"], row["lon"], bool(row["pinned"]),
                            row["period_s"], row["epoch_us"], row["offset_deg"], row["fit_deg"], row["beam_deg"],
                            row.get("agreed_us"))
            except (KeyError, TypeError):
                self._counts["invalid_beams"] += 1
                continue
            if (not _uint(beam.radar_id) or not beam.radar_id or not _uint(beam.code)
                    or not all(map(_finite, (beam.lat, beam.lon, beam.period_s, beam.epoch_us,
                                             beam.offset_deg, beam.fit_deg, beam.beam_deg)))
                    or beam.agreed_us is not None and not _finite(beam.agreed_us)
                    or not -90 <= beam.lat <= 90 or not -180 <= beam.lon <= 180 or beam.period_s <= 0):
                self._counts["invalid_beams"] += 1
                continue
            reports = self._beams.setdefault(beam.radar_id, deque())
            if reports:
                last = reports[-1]
                if (last.lat, last.lon, last.code) != (beam.lat, beam.lon, beam.code):
                    reports.clear()
                    self._moved[beam.radar_id] = at
                elif at < last.at_us - self._late_us:
                    reports.clear()
                elif at <= last.at_us:
                    continue  # bursts close a few ms out of order, and a report is timed by its burst
            reports.append(beam)
        self._counts["beam_reports"] += 1
        for radar_id in [r for r, reports in self._beams.items() if reports[-1].at_us < at - self._history_us]:
            del self._beams[radar_id]
        for reports in self._beams.values():
            while reports[0].at_us < at - self._history_us:
                reports.popleft()

    def silent_s(self) -> float:
        """How long ago the newest burst came."""
        with self._lock:
            return self._clock() - self._latest_at

    def beams(self) -> dict[int, list[Beam]]:
        """Each radar's beam reports of the last history_s, oldest first."""
        with self._lock:
            return {radar_id: list(reports) for radar_id, reports in self._beams.items()}

    def moved(self) -> dict[int, float]:
        """When (receiver µs) a radar last changed place or code: what it said before is about another place."""
        with self._lock:
            return dict(self._moved)

    def _admit(self, event, now, max_gaps):
        if not isinstance(event, dict) or not _uint(event.get("seq")):
            self._counts["invalid"] += 1
            return False
        seq = event["seq"]
        if seq <= self._seq:
            self._counts["duplicates"] += 1
            return False
        if self._seq:
            self._counts["sequence_gaps"] += seq - self._seq - 1
        self._seq = seq
        burst_id, us, icao = event.get("burst_id"), event.get("centroid_us"), event.get("icao")
        radar = event.get("radar_id", 0)
        reason = event.get("reason")
        candidates, gaps = event.get("candidates", []), event.get("gaps_us", [])
        if (not _uint(burst_id) or not _uint(icao) or not 0 < icao <= 0xffffff
                or not _finite(us) or us < 0 or not _uint(radar)
                or not isinstance(candidates, list) or len(candidates) > 32
                or not all(map(_uint, candidates))
                or not isinstance(gaps, list) or len(gaps) > max_gaps or not all(map(_finite, gaps))
                or not isinstance(reason, str) or not reason
                or not _uint(event.get("code")) or event["code"] > 255 or not _uint(event.get("replies"))
                or not _finite(event.get("first_us", 0))):
            self._counts["invalid"] += 1
            return False
        if burst_id in self._ids:
            self._counts["duplicates"] += 1
            return False
        if us < self._latest_us - self._late_us:
            self._counts["late"] += 1
            return False
        version = event.get("origin_generation"), event.get("model_generation")
        lat, lon = event.get("lat"), event.get("lon")
        origin = (_finite(lat) and _finite(lon) and -90 <= lat <= 90 and -180 <= lon <= 180)
        bearing = event.get("bearing_deg")
        if (reason == "used" or event.get("usable")) and (not radar or not origin or not all(map(_uint, version))
                or event.get("usable") is not True or not _finite(event.get("period_s")) or not _finite(bearing) or not 0 <= bearing < 360):
            self._counts["invalid"] += 1
            return False
        try:
            if not _FIELDS.issuperset(event):
                event = {key: value for key, value in event.items() if key in _FIELDS}
            payload = msgpack.packb(event)
        except (ValueError, TypeError, OverflowError):
            self._counts["invalid"] += 1
            return False
        if len(payload) > self._max_bytes:
            self._counts["oversize"] += 1
            return False
        if radar and origin and all(map(_uint, version)):
            prior = self._versions.get(radar)
            if prior and (version[0] < prior[0] or version[1] < prior[1]):
                self._counts["old_model"] += 1
                return False
            if prior == version and self._origins[radar] != (lat, lon):
                self._counts["invalid"] += 1
                return False
            if not prior and len(self._versions) >= 512:
                self._counts["catalogue_limit"] += 1
                return False
            if self._origins.get(radar) != (lat, lon):
                self._origins[radar] = (lat, lon)
                self._groups = None
                self._site_revision += 1
            self._versions[radar] = version
        else:
            radar = 0  # Keep rejections with missing model metadata as unattributed.
        if not self._heap or us > self._latest_us:
            self._latest_us, self._latest_at = us, now
        self._bytes += len(payload)
        self._ids.add(burst_id)
        heapq.heappush(self._heap, (us, burst_id, icao, radar, version, payload))
        self._evict(now)
        self._counts["admitted"] += 1
        if self._on_event:
            self._on_event(event)
        return True

    def set_site_overrides(self, overrides: dict[int, int]):
        """Replace the operator's reviewed assignments. An empty map restores auto grouping."""
        if len(overrides) > 512 or any(not _uint(v) or v == 0 for pair in overrides.items() for v in pair):
            raise ValueError("site assignments require positive radar and site IDs")
        with self._lock:
            if self._overrides != overrides:
                self._overrides = dict(overrides)
                self._clear()
                self._counts["invalidations"] += 1

    def _site_map(self):
        if self._groups is None:
            self._groups = _group_sites(self._origins, self._overrides)
        return self._groups

    def sites(self):
        with self._lock:
            return {"revision": self._site_revision, "assignments": dict(self._site_map()),
                    "overrides": dict(self._overrides), "origins": dict(self._origins)}

    def snapshot(self, icao: int | None = None) -> list[dict]:
        with self._lock:
            self._evict(self._clock())
            if not self._heap:
                return []
            receiver, session = self._stream
            context = dict(receiver=receiver, session=session, epoch=self._epoch,
                           generation=self._generation, site_revision=self._site_revision)
            groups = self._site_map()
            rows = [r for r in self._heap if (icao is None or r[2] == icao)
                    and (not r[3] or self._versions[r[3]] == r[4])]
        return [dict(msgpack.unpackb(payload), **context, site_id=groups.get(radar))
                for _, _, _, radar, _, payload in sorted(rows)]

    def target(self, icao: int, aircraft: dict | None) -> TargetEligibility:
        return target_eligibility(icao, aircraft)

    def stats(self):
        with self._lock:
            self._evict(self._clock())
            return {"events": len(self._heap), "bytes": self._bytes, "max_events": self._max_events,
                    "max_bytes": self._max_bytes, "last_seq": self._seq,
                    "site_revision": self._site_revision, **self._counts}

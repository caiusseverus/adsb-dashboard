"""Locates aircraft that send no position, from the worker's observation stream.

LocatorCore keeps the last half minute of replies, beams and other aircraft's positions, and solves the
aircraft it is asked for. It has no clock of its own: time is the receiver's, so a recording
(tools/locate_replay.py) runs through the same code as the live receiver.

Answers are LAG_US old: a partner's position is interpolated between two of its reports, never extrapolated,
so a reply waits for the next report.

An aircraft placed before is followed: where the last half minute gives no good place, an earlier one that is
confirmed goes into the fit, and with nothing to fit it is carried on for up to FOLLOW_US.

Where all that gives no good place, one fit of everything known may give a better one (aircraft_combined.py). It also
uses the times of individual replies: the worker does not send those, so they come straight from the decoder. Nothing
is built on such a place.

AircraftLocator runs it live. It only reads aircraft state: its answers go to the Localise page alone.
"""
from __future__ import annotations

import logging
import math
import random
import threading
import time
from collections import deque
from statistics import quantiles

from .aircraft_clusters import ReplyClusters, one_per_radar
from .aircraft_combined import CombinedFit
from .aircraft_pulses import PulseSequences
from .aircraft_ranging import (C_KM_PER_US, PositionLog, ReplyLog, arrivals, beam_at, ecef, ecef_point, path_lengths,
                               slowed_point)
from .aircraft_solver import (BEAM_ONLY_DEG, BEARING_DEG, WINDOW_US, Bearing, Earlier, Fix, Hint, Radar, borne_out,
                              carry, follow, path_outline, ray, solve, solve_with)
from .locate_record import WaitingChecks, method_version
from .contacts import LOST_US, Contacts
from .localise_observations import Freshness, ObservationStore

log = logging.getLogger(__name__)

LAG_US = 5e6
KEEP_US = WINDOW_US + LAG_US + 5e6
FOLLOW_US = 120e6         # an earlier place this old says nothing any more
# The combined fit is most of the work, and right after one that found nothing the next finds nothing either, 93 times in
# 100. So the cycle after such a one leaves it out: more than one cycle, less than two.
COMBINE_PAUSE_US = 7.5e6


# The worker names no radar for a burst while two on its code turn alike: some radars never got a pulse to learn from.
# Of an aircraft whose place is known, the beams tell which one asked: IN_BEAM_DEG from one and ALONE_DEG from the others.
IN_BEAM_DEG, ALONE_DEG = 2.5, 7.5
NOT_ASKED = {"unlisted", "invalid_burst", "late_or_duplicate"}  # no radar can be told for these


def asked_by(us: float, place, on_code: list, moved: dict):
    """The Beam of the one radar that pointed at the aircraft then, or None. on_code: the reports of each on its code."""
    found = None
    lat = math.radians(place[0])
    sin, cos = math.sin(lat), math.cos(lat)
    for reports in on_code:
        beam = beam_at(reports, us) if us >= moved.get(reports[-1].radar_id, 0) else None
        if beam is None:
            continue
        # As azimuth_point(), with the aircraft's part worked out once: every burst without a radar comes here.
        a, d = math.radians(beam.lat), math.radians(place[1] - beam.lon)
        across = math.cos(d) * cos
        towards = math.degrees(math.atan2(math.sin(d) * cos, math.cos(a) * sin - math.sin(a) * across))
        off = abs((towards - beam.azimuth(us) + 180) % 360 - 180)
        if off <= ALONE_DEG:
            if off > IN_BEAM_DEG or found:
                return None
            found = beam
    return found


class EvidenceCleared(Exception):
    """All evidence was cleared (a new receiver clock or worker) while an aircraft was being placed from it."""


class LocatorCore:
    def __init__(self, receiver: tuple[float, float]):
        self.receiver = receiver
        self._receiver_xyz = ecef(*receiver, 0.05)
        self._lock = threading.Lock()
        self._replies = ReplyLog()
        self._positions = PositionLog()
        self._bursts: dict[int, deque] = {}
        self._paths: dict[int, tuple[float, deque]] = {}  # per aircraft: measured up to, its paths
        self._past: dict[int, deque[Earlier]] = {}        # per aircraft: the places measured lately
        self._newest_us = 0.0
        self._nothing: dict[int, float] = {}              # per aircraft: its last combined fit, if that found nothing
        self.clusters = ReplyClusters()
        self.combined = CombinedFit(receiver)
        self.contacts = Contacts()   # for the live map only: nothing here reads them
        self.pulses = PulseSequences(self._receiver_xyz)  # used by the solving thread alone
        self.radar_places = None  # a PlaceBlocks (pulse_place.py): learns where the radars are, for the record only
        self.pair_places = None   # a PairBlocks (pair_place.py): the same from every burst, sorted or not
        self._places_failed: set[str] = set()
        self._unlearnt: list[dict] = []   # bursts the pulse sequences have yet to learn from
        self._unpaired: list[dict] = []   # all bursts, for pair_places
        self._clock_stopped = False
        self.held: frozenset[int] = frozenset()  # aircraft whose positions teach nothing, see HeldBack
        # Events are kept here, so the store needs only its checks and its beams.
        self.store = ObservationStore(max_events=500, on_event=self._observe, on_clear=self.clear)

    def clear(self) -> None:
        with self._lock:
            self._replies.clear()
            self._positions.clear()
            self._bursts.clear()
            self._paths.clear()
            self._past = {}               # a new one: a solve under way keeps the old
            self._nothing = {}
            self._newest_us = 0.0
            self._unlearnt.clear()
            self._unpaired.clear()
            self._clock_stopped = True
        self.clusters.clear()
        self.combined.clear()
        self.contacts.clear()

    def _observe(self, event: dict) -> None:
        with self._lock:
            self._newest_us = max(self._newest_us, event["centroid_us"])
            self._replies.add(event)
            self._bursts.setdefault(event["icao"], deque()).append(event)
            if event.get("first_us") and (event.get("usable") or not event["radar_id"] and event["reason"] not in NOT_ASKED):
                self._unlearnt.append(event)
            if self.pair_places and event.get("first_us"):
                self._unpaired.append(event)

    def add_position(self, icao: int, us: float, lat: float, lon: float, height_km: float) -> None:
        with self._lock:
            self._positions.add(icao, us, lat, lon, height_km)

    def add_replies(self, replies: list[tuple[float, int]], clears: int | None = None) -> None:
        """Individual replies, (µs, address). Those from before a clock restart, or after one not yet heard of, go.
        clears: contacts.clears before they were taken from where they waited."""
        newest = self._newest_us
        if newest:
            replies = [r for r in replies if abs(r[0] - newest) <= KEEP_US]
            self.clusters.add(replies)
            self.contacts.add(replies, clears)

    def find_contacts(self) -> None:
        """Which radars ask which aircraft, while the live map wants to know."""
        until, wanted = self._newest_us - LAG_US, self.contacts.wanted
        with self._lock:
            places = self._positions.all_at(until) if wanted else {}
        beams = one_per_radar(self.store.beams(), until) if wanted else []
        self.contacts.work(until, places, self.position, beams, self.store.moved())

    @property
    def newest_us(self) -> float:
        return self._newest_us

    def prune(self) -> None:
        with self._lock:
            before = self._newest_us - KEEP_US
            self._replies.prune(before)
            self._positions.prune(before)
            for icao, bursts in list(self._bursts.items()):
                while bursts and bursts[0]["centroid_us"] < before:
                    bursts.popleft()
                if not bursts:
                    del self._bursts[icao]
                    self._paths.pop(icao, None)
            for icao, past in list(self._past.items()):
                while past and past[0].us < self._newest_us - LAG_US - FOLLOW_US:
                    past.popleft()
                if not past:
                    del self._past[icao]
            until = self._newest_us - LAG_US
            self._nothing = {i: us for i, us in self._nothing.items() if abs(until - us) < COMBINE_PAUSE_US}
        self.clusters.prune(self._newest_us)
        self.combined.prune(self._newest_us)

    def _paused(self, icao: int, until: float) -> bool:
        """Did its last combined fit find nothing, just before this moment? The same moment may be asked about again."""
        return 0 < until - self._nothing.get(icao, until) < COMBINE_PAUSE_US

    def heard(self) -> dict[int, int]:
        """How many bursts each aircraft sent in the time a solve looks at, or since."""
        with self._lock:
            since = self._newest_us - LAG_US - WINDOW_US
            return {icao: n for icao, bursts in self._bursts.items()
                    if (n := sum(b["centroid_us"] >= since for b in bursts))}

    def questioned(self) -> list[int]:
        """The aircraft that gave enough individual replies in that time."""
        return self.clusters.heard(self._newest_us - LAG_US - WINDOW_US)

    def followed(self) -> list[int]:
        """The aircraft placed lately, heard since or not."""
        with self._lock:
            return list(self._past)

    def forget(self, icao: int) -> None:
        with self._lock:
            self._past.pop(icao, None)

    def position(self, icao: int, us: float):
        with self._lock:
            return self._positions.at(icao, us)

    def learn(self) -> None:
        """Teach the pulse sequences what aircraft with a known position heard, up to the time locate looks at."""
        until, replies, sites = self._newest_us - LAG_US, [], {}
        moved, on_code = self.store.moved(), {}
        for reports in self.store.beams().values():
            if reports:
                on_code.setdefault(reports[-1].code, []).append(reports)
        with self._lock:
            stopped, self._clock_stopped = self._clock_stopped, False
            ready, self._unlearnt = self._ready(self._unlearnt, until)
            to_pair, self._unpaired = self._ready(self._unpaired, until)
            placed = {id(e): self._placed(e) for e in (to_pair if self.pair_places else ready)}
            for event in ready:
                known = placed.get(id(event))
                if known is None:            # from before pairs were collected
                    known = self._placed(event)
                if not known:
                    continue
                if not event["radar_id"]:
                    us, asking = event["centroid_us"], on_code.get(event["code"])
                    place = None
                    if asking:               # most are of one reply, looked up already
                        place = known[0][1] if known[0][0] == us else self._positions.at(event["icao"], us)
                    beam = asked_by(us, place, asking, moved) if place else None
                    if beam is None:
                        continue
                    event = {**event, "radar_id": beam.radar_id, "lat": beam.lat, "lon": beam.lon, "period_s": beam.period_s}
                site = event["lat"], event["lon"]
                site_xyz = sites.get(site) or sites.setdefault(site, ecef_point(*site, 0.05))
                for us, place in known:
                    xyz = ecef_point(*place)
                    km = math.dist(xyz, site_xyz) + math.dist(xyz, self._receiver_xyz)
                    replies.append((us - km * slowed_point(place[2]) / C_KM_PER_US, event, site, place, us))
        if stopped:
            self.pulses.stop_clocks()
            if self.pair_places:
                self._for_places(self.pair_places.stop)
        replies.sort(key=lambda r: r[0])
        self.pulses.learn([(event["radar_id"], event["code"], site, sent) for sent, event, site, _, _ in replies])
        if self.radar_places:
            self._for_places(lambda: self.radar_places.add(
                ((event["radar_id"], event["code"], site, sent, event["icao"], place, us, event["period_s"])
                 for sent, event, site, place, us in replies), self.pulses))
        if self.pair_places:
            # Every reply, also of bursts the worker left unsorted, as it does those of one: its pulse may be another's.
            self._for_places(lambda: self.pair_places.add(sorted(
                (us, e["icao"], *place, e["code"]) for e in to_pair for us, place in placed[id(e)])))

    @staticmethod
    def _ready(events: list[dict], until: float) -> tuple[list[dict], list[dict]]:
        """Those up to then, and those after."""
        ready, later = [], []
        for event in events:
            (ready if event["centroid_us"] <= until else later).append(event)
        return ready, later

    def _placed(self, event: dict) -> list[tuple]:
        """When each reply of a burst came and where its aircraft was then: of those whose position is known and may
        teach. Call with the lock."""
        icao = event["icao"]
        if icao in self.held or not self._positions.has(icao):
            return []
        return [(us, place) for us in arrivals(event) if (place := self._positions.at(icao, us))]

    def place_a_radar(self) -> None:
        if self.radar_places:
            self._for_places(self.radar_places.solve_next)

    def place_by_pairs(self, seconds: float) -> None:
        if self.pair_places:
            self._for_places(lambda: self.pair_places.work(seconds))

    def _for_places(self, work) -> None:
        """Radar places are only recorded: whatever fails there must not stop aircraft being placed."""
        try:
            work()
        except Exception as e:
            if repr(e) not in self._places_failed:   # each cause once
                self._places_failed.add(repr(e))
                log.exception("Radar places from pulses: a step failed")

    def locate(self, icao: int, height_km: float | None = None, use_paths: bool = True, use_hints: bool = True,
               use_past: bool = True, use_combined: bool = True) -> Fix:
        """The aircraft's place LAG_US ago. A use_ that is False leaves that out, to compare."""
        kept, nothing = self._past, self._nothing  # clear() makes new ones
        beams, moved = self.store.beams(), self.store.moved()
        until = self._newest_us - LAG_US
        since = until - WINDOW_US
        with self._lock:
            done_us, paths = self._paths.pop(icao, (since, deque()))
            bearings, hints = [], []
            for event in self._bursts.get(icao, ()):
                us = event["centroid_us"]
                if not since <= us <= until or event.get("reason") == "unlisted":
                    continue              # unlisted: no radar on its code now, whatever beams are still kept
                if event.get("usable"):
                    bearings.append(Bearing(us, event["radar_id"], event["bearing_deg"]))
                elif use_hints:
                    options = tuple((i, beam.azimuth(us)) for i, r in beams.items() if r and r[-1].code == event["code"]
                                    and us >= moved.get(i, 0) and (beam := beam_at(r, us)))
                    if options:
                        hints.append(Hint(us, options, BEARING_DEG if event["replies"] > 1 else BEAM_ONLY_DEG))
                if use_paths and us > done_us:
                    found = path_lengths(event, self._replies, beams, self._positions, self._receiver_xyz, height_km)
                    if event.get("usable"):
                        answered = event["radar_id"]
                    else:  # the code's only radar, or not known
                        answered, *others = [i for i, r in beams.items() if r and r[-1].code == event["code"]] or [None]
                        if others:
                            found += self.pulses.guesses(event, beams, {p.us for p in found}, height_km)
                            answered = None
                    if beams.get(answered):
                        found += self.pulses.path_lengths(event, answered, beams[answered], {p.us for p in found},
                                                           height_km)
                    paths.extend(sorted(found, key=lambda p: p.us))
            if use_paths:
                while paths and paths[0].us < since:
                    paths.popleft()
                if icao in self._bursts:     # pruned with them
                    self._paths[icao] = (until, paths)
            bearings, paths = ([e for e in kind if e.us >= moved.get(e.radar_id, 0)] for kind in (bearings, paths))
        guesses, paths = [p for p in paths if p.guess and p.radar_id in beams], [p for p in paths if not p.guess]
        radars = {i: Radar(r[-1].lat, r[-1].lon, r[-1].pinned, r[-1].period_s) for i, r in beams.items() if r}
        fix = solve(bearings, paths, radars, self.receiver, height_km, hints)
        fix = solve_with(guesses, fix, bearings, paths, radars, self.receiver, height_km, hints)
        if use_past:
            fix = self._follow(kept, icao, fix, until, moved, (bearings, paths, radars, self.receiver), height_km, hints,
                               guesses)
        if guesses and fix.lat is not None and fix.basis != "carried":
            paths = paths + borne_out(guesses, fix, radars, self.receiver, height_km)
        # A doubted one is still the better of the two.
        if use_combined and fix.grade != "good" and not fix.doubted and not self._paused(icao, until):
            with self._lock:  # one from before all that is measured here, so the two share nothing
                past = kept.get(icao, ()) if use_past else ()
                earlier = next((e for e in reversed(past) if e.us <= since), None)
            combined = self._combine(icao, until, height_km, bearings, paths, radars, hints, earlier,
                                     None if fix.lat is None else fix.error_km)
            if combined:
                fix = combined
                nothing.pop(icao, None)
            else:
                nothing[icao] = until
        if self._past is not kept:
            raise EvidenceCleared
        return fix

    def by_replies(self, icao: int, height_km: float | None = None) -> Fix | None:
        """Its place by the times of its individual replies alone."""
        kept = self._past
        fix = self._combine(("replies", icao), self._newest_us - LAG_US, height_km)
        if self._past is not kept:
            raise EvidenceCleared
        return fix

    def _combine(self, key, until: float, height_km, *measured) -> Fix | None:
        moved, since = self.store.moved(), until - WINDOW_US
        times = self.clusters.between(key[1] if isinstance(key, tuple) else key, since, until)
        beams = one_per_radar({i: r for i, r in self.store.beams().items() if moved.get(i, 0) <= since}, until)
        return self.combined.place(key, until, height_km, times, beams, *measured)

    def _follow(self, kept: dict, icao, fix: Fix, until: float, moved, measured, height_km, hints, guesses=()) -> Fix:
        """The fix, helped by earlier places unless it is good; and it is kept to help later ones.

        A good place away from where a confirmed track leads is rough, and the track stays, until a place it shares no
        measurement with agrees with it. Mostly it is the track that is wrong, so it is shown."""
        with self._lock:
            past = deque(e for e in kept.get(icao, ()) if until - e.us <= FOLLOW_US
                         and all(moved.get(i, 0) <= e.us for i in e.radars))
        confirmed, radars = fix.grade == "good", frozenset()
        newest = max((m.us for kind in measured[:2] for m in kind), default=None)
        # From before the oldest measurement in this fit, so the two share none.
        earlier = next((e for e in reversed(past) if newest and e.confirmed and e.us <= newest - WINDOW_US), None)
        apart = next((e for e in reversed(past) if fix.lat is not None and e.us <= fix.us - WINDOW_US), None)
        repeated = apart is not None and apart.agrees(fix)
        if confirmed:
            if earlier and not repeated and not earlier.agrees(fix):
                fix.grade, fix.doubted, confirmed = "rough", True, False
        else:
            if earlier and guesses:
                bearings, paths, *rest = measured
                measured = bearings, paths + borne_out(guesses, earlier, *rest, height_km), *rest
            joined = follow(*measured, earlier, height_km, hints) if earlier else fix
            if earlier and joined.lat is not None and earlier.agrees(joined):
                fix, confirmed, radars = joined, True, earlier.radars
            elif earlier and fix.lat is not None and not earlier.agrees(fix):
                # Few measurements can agree on a wrong place, so the known track counts for more.
                fix = Fix("direction", "off_track", us=fix.us, bearing_radars=fix.bearing_radars,
                          range_radars=fix.range_radars, evidence=fix.evidence)
            else:
                confirmed = repeated
        if fix.lat is not None:
            radars |= {e["radar_id"] for e in fix.evidence if e["agrees"]}
            if past and past[-1].us >= fix.us:
                past.pop()
            past.append(Earlier.of(fix, confirmed, radars))
        with self._lock:
            kept[icao] = past
        if fix.lat is None and past and past[-1].confirmed:
            return carry(past[-1], until) or fix
        return fix


EVERY_S = 5.0
SILENT_S = 2 * EVERY_S    # with no burst for this long nothing is solved: every answer would be the last one again
SEQUENCES_S = 600         # how often the pulse sequences are saved
MAX_TARGETS, MAX_CHECKS = 40, 1  # one check is 720 an hour; the time belongs to aircraft without ADS-B
# How long each may wait for its turn, in seconds. Where there is time for all, all get one every cycle. Where there is
# not, the one that has waited longest for its kind is next, so everyone's turn comes.
CHOSEN_S, SPECIAL_S, USUAL_S, MLAT_S = 2, 10, 20, 60  # watched or open on the page; military or interesting; MLAT has it
QUIET_TIMES = 2           # so many times as long if it only answers questions put to it: these say less
NEW_S = 60                # one not yet tried counts as having waited so much longer than it has
OPEN_S = 15               # it is open on the page if its details were read within this
CHECK_BUSY_S = 60         # with aircraft left out, no more than one check in this time
REPLIES_WAITING = 60_000  # most individual replies held between two cycles: over half a minute of the busiest seen
HOLD_MOST, HOLD_ONE_IN = 5, 8  # aircraft held back to be checked, and the share: the radars need the others
HOLD_S, SETTLE_S = 780, 180  # how long each is, and how long until nothing it taught is left: beam timing forgets in minutes
HOLD_LONGEST_S = 1560     # above what five taken at once come to: 780 s and four times 180
AGAIN_S = 30, 90          # a checked aircraft is looked at once more this much later, to see how following does
PAIRS_S = 0.05            # on top of the next, for placing radars by shared pulses, while there is any to do
BUDGET_S = 1.0            # most solving per cycle: it shares the interpreter with the decoder
CHECK_S = 0.1             # of it for checks, before all else: left to the end, a busy sky would leave them out
COMBINE_S = 0.7           # after this only the usual fit is made, so that the time left does for more aircraft
FORGET_S = 120            # an aircraft unheard this long leaves the list
TRAIL = 60
CHECKS_KEPT_S = 3600
MLAT_GAP_US = 7e6         # its positions come less often than ADS-B ones; those further apart are too rough to judge by
MLAT_KEPT_US = 90e6
MLAT_LATE_S = 1.6         # an MLAT position reaches us this long after its time: from 13 aircraft, 30 Dec 2026
MLAT_TIME_S = 1.5         # about nine in ten are within this of that time, so an MLAT position is as uncertain as the way flown in it
FT_KM = 0.3048e-3


def off_km(place, known) -> float:
    return math.dist(ecef(*place, 0), ecef(*known, 0))


class HeldBack:
    """The few aircraft with ADS-B that checks are made on.

    Positions keep the radars' beams and pulse sequences in time, so an aircraft that helped would be found with
    the help of its own answer: on a quiet night that made places look better than they are. Those held back teach
    neither. They still serve as partners for others, which tells nothing about themselves. With under HOLD_ONE_IN
    aircraft none can be spared: once those already held are let go, nothing is checked.

    They are let go one at a time, once the last to come has settled: all at once would leave none to check meanwhile.
    Where others keep leaving, the last to come is always new: then after HOLD_LONGEST_S.
    """

    def __init__(self):
        self._since: dict[int, float] = {}
        self._before: dict[int, float] = {}  # when each was last let go: the others go first

    def choose(self, sending: set[int], now: float) -> None:
        """sending: the aircraft with a position now."""
        since = {i: t for i, t in self._since.items() if i in sending}
        if since:
            first, last = min(since.values()), max(since.values())
            if now - first >= (HOLD_S if now - last >= SETTLE_S else HOLD_LONGEST_S):
                del since[min(since, key=since.get)]
        self._before = {i: t for i, t in self._before.items() if i in sending}
        self._before.update((i, now) for i in self._since if i in sending and i not in since)
        room = min(HOLD_MOST, len(sending) // HOLD_ONE_IN) - len(since)  # below 0 when some left: the held stay
        free = [i for i in sending if i not in since] if room > 0 else []
        random.shuffle(free)
        free.sort(key=lambda i: self._before.get(i, -math.inf))
        since.update((i, now) for i in free[:max(0, room)])
        self._since = since  # replaced whole: the solving thread reads it

    def held(self) -> frozenset[int]:
        return frozenset(self._since)

    def settled(self, now: float) -> frozenset[int]:
        return frozenset(i for i, t in self._since.items() if now - t >= SETTLE_S)


def in_turn(due: list[tuple[float, bool, tuple]]) -> list[tuple]:
    """The order of work for (how overdue, whether it is preferred, target): the most overdue first, but no more than
    every other place for the preferred while others wait, so a long watchlist cannot take the whole cycle."""
    due = sorted(due, key=lambda d: d[0], reverse=True)
    preferred, others = deque(d for d in due if d[1]), deque(d for d in due if not d[1])
    order, taken = [], 0
    while preferred and others:
        if 2 * taken <= len(order) and preferred[0][0] >= others[0][0]:
            order.append(preferred.popleft())
            taken += 1
        else:
            order.append(others.popleft())
    return [target for *_, target in (*order, *preferred, *others)]


class AircraftLocator:
    """Every EVERY_S, places aircraft without ADS-B, and one held back from the radars to see how far off its place is.

    Places of aircraft that MLAT has are compared with it afterwards; MLAT plays no part in finding them.
    """

    def __init__(self, aircraft, receiver: tuple[float, float], record: WaitingChecks | None = None):
        self.core = LocatorCore(receiver)
        self._aircraft = aircraft
        self._lock = threading.Lock()
        self._rows: dict[int, dict] = {}
        self._check_rows: dict[int, dict] = {}  # the latest checks, as rows
        self._cluster_checks = deque()    # checks by individual replies alone: the usual ones seldom come to that
        self._checks = deque()            # (monotonic, icao, grade, error km or None, estimate km or None)
        self._mlat_checks = deque()       # the same, for places compared with MLAT
        self._mlat = PositionLog(MLAT_GAP_US)  # by wall clock: MLAT has no receiver time
        self._checked: dict[int, float] = {}
        self._held = HeldBack()
        self._check_left = 0.0            # seconds checks may take now; below 0 after a slow one
        self._last_check = -math.inf
        self.watched: frozenset[int] = frozenset()  # the watchlist: these go first
        self._opened: dict[int, float] = {}  # when the details of each were last read
        self._idle: dict[int, dict] = {}  # rows of those without ADS-B that there is nothing to place by, or no turn yet
        self._again: dict[int, float] = {}  # when to look at a checked aircraft once more
        self._dropped: set[int] = set()   # to leave the rows when the others are listed: never in neither for a moment
        self.record = record or WaitingChecks()  # checks for the database
        self._unmatched = []              # (its place, its check): waiting for MLAT to pass the place
        self._sequences_due = 0.0
        self._sequences: tuple | None = None  # the pulse sequences, and the radars without, waiting to be saved
        self._version = method_version()
        self._cycle = {}
        # Those there was something to place by when last looked, and since when each waits: from its last turn, or for one not
        # yet tried NEW_S before it came. Not kept in the rows: one that waits long loses its row, never its place in line.
        self._waiting: dict[int, float] = {}
        self._stop = threading.Event()
        self._thread = None

    # -- inputs

    def add_positions(self, positions: list[dict]) -> list[dict]:
        """The dashboard's positions for the radar worker (get_positions_snapshot(for_radar=True)).
        Returns those the worker may have: all but the aircraft held back."""
        newest = self.core.newest_us
        if not newest:                       # after a clear: those held stay held
            return self._not_held(positions)
        sending = set()
        for ac in positions:
            meta, feet = ac.get("radar_position"), ac.get("altitude")
            if not meta or feet is None or not ac.get("pos_confident") or meta.get("time_basis") != "native_beast":
                continue
            us = meta["ticks"] / 12
            # A clock restart reaches the worker and the decoder at different moments.
            if abs(us - newest) <= KEEP_US:
                sending.add(int(ac["icao"], 16))
                self.core.add_position(int(ac["icao"], 16), us, ac["lat"], ac["lon"], feet * FT_KM)
        self._held.choose(sending, time.monotonic())
        self.core.held = self._held.held()
        return self._not_held(positions)

    def _not_held(self, positions: list[dict]) -> list[dict]:
        names = {f"{i:06X}" for i in self._held.held()}
        return [ac for ac in positions if ac["icao"] not in names]

    # -- solving

    def start(self) -> None:
        self._aircraft.individual_replies = deque(maxlen=REPLIES_WAITING)
        self._thread = threading.Thread(target=self._run, name="aircraft-locator", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._aircraft.individual_replies = None
        if self._thread:
            self._thread.join(timeout=2)
        with self._lock:                     # MLAT will not be compared with these any more
            unmatched, self._unmatched = self._unmatched, []
        for _, check in unmatched:
            self.record.append(check)

    def _run(self) -> None:
        while not self._stop.wait(EVERY_S):
            try:
                self.cycle()
            except Exception:
                log.exception("Aircraft location cycle failed")

    def cycle(self) -> None:
        began, now = time.perf_counter(), time.monotonic()
        self._take_replies()
        silent_s = self.core.store.silent_s()
        if not self.core.newest_us or silent_s * 1e6 > FOLLOW_US:
            self._waiting = {}            # a short silence keeps everyone's place in line
        if silent_s * 1e6 > LOST_US:
            self.core.contacts.clear()    # they are of now, or not at all
        if self.core.newest_us and silent_s * 1e6 > FOLLOW_US:
            self.core.store.reconnect()   # nothing kept says anything about now
        elif self.core.newest_us and silent_s < SILENT_S:  # else there is nothing new to solve from
            self.core.learn()
            self.core.prune()
            try:
                self._solve_all(began, now)
            except EvidenceCleared:
                pass                      # its answers would be about the time before
            if time.perf_counter() - began < BUDGET_S:
                self.core.place_a_radar()
            self.core.pulses.study()      # after the aircraft: one radar can take a third of a second on a slow machine
            self.core.place_by_pairs(PAIRS_S)  # even with no time left: by day a slow machine has none in any cycle
            try:
                self.core.find_contacts()
            except Exception:
                log.exception("Radar contacts for the live map could not be worked out")
                self.core.contacts.clear()   # whatever failed, no old ones are shown and no answers pile up
            if now >= self._sequences_due:
                self._sequences_due = now + SEQUENCES_S
                self._sequences = self.core.pulses.records(), self.core.pulses.without()
        with self._lock:
            for icao in [i for i, row in self._rows.items() if now - row["heard"] > FORGET_S]:
                self._drop(icao)             # it may still be heard, without radars
            for icao in [i for i, row in self._check_rows.items() if now - row["solved"] > FORGET_S]:
                del self._check_rows[icao]
            self._compare_with_mlat(now)
            for checks in (self._checks, self._mlat_checks, self._cluster_checks):
                while checks and now - checks[0][0] > CHECKS_KEPT_S:
                    checks.popleft()
            self._checked = {i: t for i, t in self._checked.items() if now - t < CHECKS_KEPT_S}
            self._opened = {i: t for i, t in self._opened.items() if now - t < OPEN_S}
            if self._cycle:                  # ms is of the aircraft alone
                self._cycle["whole_ms"] = round((time.perf_counter() - began) * 1000)
        self._list_idle(now)

    def _list_idle(self, now: float) -> None:
        """Rows for the aircraft without a position that are not placed, and why: so that none is just missing."""
        idle = {}
        for address in self._aircraft.without_adsb(Freshness().heard_s):
            icao = int(address, 16)
            if icao in self._rows and icao not in self._dropped:
                continue
            aircraft = self._aircraft.get_aircraft_live(address)
            what = self.core.store.target(icao, aircraft)
            if not what.eligible and what.reason != "fresh_adsb":
                continue
            if self._to_place(icao, what):
                reason = "waiting_turn" if icao in self._waiting else "not_answering"
            elif aircraft.get("pos_confident"):
                continue                     # MLAT shows it meanwhile
            else:                            # one still sending is only not trusted yet
                reason = "adsb_lost" if what.eligible else "adsb_unconfirmed"
            idle[icao] = {**self._facts(icao, aircraft, 0, Fix("none", reason), now), **self._told(aircraft, what),
                          "place": None, "trail": []}
        with self._lock:
            for icao in self._dropped:
                self._rows.pop(icao, None)
            self._idle, self._dropped = idle, set()

    def _chosen(self, icao: int) -> bool:
        return icao in self.watched or time.monotonic() - self._opened.get(icao, -math.inf) < OPEN_S

    def _to_place(self, icao: int, what) -> bool:
        """One that sends ADS-B is placed only while watched or open: its own position is back once it is in range, so the
        time is better spent on those that never send one."""
        return what.eligible and (not what.sends_adsb or self._chosen(icao))

    def _wait_s(self, icao: int, aircraft: dict, why: str, quiet: bool) -> float:
        """How long it may wait for its turn."""
        if self._chosen(icao):
            return CHOSEN_S
        usual = (MLAT_S if why == "mlat" else SPECIAL_S if aircraft.get("military") or aircraft.get("interesting")
                 else USUAL_S)
        return usual * QUIET_TIMES if quiet else usual

    def _take_replies(self) -> None:
        waiting = self._aircraft.individual_replies
        if waiting:
            clears = self.core.contacts.clears
            # The decoder goes on adding meanwhile: only what is there now is taken.
            self.core.add_replies([(ticks / 12, icao) for ticks, icao in (waiting.popleft() for _ in range(len(waiting)))], clears)

    def _solve_all(self, began: float, now: float) -> None:
        heard = self.core.heard()
        quiet = {i for i in self.core.questioned() if i not in heard}
        for icao in self.core.followed():  # its beams went quiet: it can still be carried on, while on a list
            if icao in self._rows or icao in self._again:
                heard.setdefault(icao, 0)
        at = self.core.newest_us - LAG_US
        targets, checks, settled = [], [], self._held.settled(now)
        listed = self._rows.keys() - heard.keys() - quiet  # nothing to solve, but some may send ADS-B by now
        for icao in (*heard, *(quiet - heard.keys()), *listed):
            if self.core.position(icao, at) is not None:
                if icao in settled and icao in heard:
                    checks.append(icao)
                self._drop(icao)
                continue
            aircraft = self._aircraft.get_aircraft_live(f"{icao:06X}")
            what = self.core.store.target(icao, aircraft)
            if self._to_place(icao, what):
                if icao not in listed:
                    targets.append((icao, aircraft, what))
            elif what.reason != "stale_contact":  # one gone quiet leaves by FORGET_S
                self._drop(icao)
                self.core.forget(icao)
        self._waiting = {i: self._waiting.get(i, self._rows[i]["solved"] if i in self._rows else now - NEW_S)
                         for i, *_ in targets}

        due = []
        for target in targets:
            icao, aircraft, what = target
            wait_s = self._wait_s(icao, aircraft, what.reason, icao in quiet)
            due.append(((now - self._waiting[icao]) / wait_s, wait_s < USUAL_S, target))
        targets = in_turn(due)
        self._again = {i: t for i, t in self._again.items() if i in checks and now - t < AGAIN_S[1]}
        due = sorted((i for i, t in self._again.items() if t <= now), key=self._again.get)
        first = [i for i in checks if heard[i] and i not in self._again]
        checks = due + sorted(first, key=lambda i: self._checked.get(i, -math.inf))
        for icao, aircraft, _ in targets:
            lat, lon, age = (aircraft.get(k) for k in ("lat", "lon", "last_pos_age"))
            if aircraft.get("pos_source") == "mlat" and None not in (lat, lon, age):
                self._mlat.add(icao, (time.time() - age - MLAT_LATE_S) * 1e6, lat, lon, 0.0)
        solved = checked = 0
        self._check_left = min(self._check_left + CHECK_S, CHECK_S)
        busy = self._cycle.get("skipped") or len(targets) > MAX_TARGETS
        if self._check_left > 0 and (not busy or now - self._last_check >= CHECK_BUSY_S):
            started = time.perf_counter()
            checked = self._check_some(checks, heard, at, now)
            self._check_left -= time.perf_counter() - started
        for icao, aircraft, what in targets[:MAX_TARGETS]:
            if solved and time.perf_counter() - began > BUDGET_S:
                break
            height = what.altitude_ft * FT_KM if what.altitude_ft is not None else None
            solved += 1
            self._waiting[icao] = now
            try:
                fix = self.core.locate(icao, height, use_combined=time.perf_counter() - began < COMBINE_S)
            except EvidenceCleared:
                raise
            except Exception:             # the others still get their turn
                log.exception("Aircraft %06X could not be placed", icao)
                continue
            self._show(icao, aircraft, what, fix, heard.get(icao, 0), now)
        if not checked and solved == len(targets) and time.perf_counter() - began <= BUDGET_S:
            checked = self._check_some(checks, heard, at, now)
        with self._lock:
            self._cycle = {"at": time.time(), "ms": round((time.perf_counter() - began) * 1000),
                           "targets": len(targets), "solved": solved, "skipped": len(targets) - solved,
                           "skipped_mlat": sum(what.reason == "mlat" for *_, what in targets[solved:]),
                           "checked": checked}

    def _check_some(self, checks: list[int], heard: dict, at: float, now: float) -> int:
        for icao in checks[:MAX_CHECKS]:
            self._last_check = now
            try:
                self._check(icao, heard[icao], at, now)
            except EvidenceCleared:
                raise
            except Exception:             # the aircraft without ADS-B still get their turn
                log.exception("Aircraft %06X could not be checked", icao)
                self._checked[icao] = now     # the others first
                self._again.pop(icao, None)
                continue
            if self._again.pop(icao, None) is None:
                self._again[icao] = now + random.uniform(*AGAIN_S)
        return len(checks[:MAX_CHECKS])

    def _drop(self, icao: int) -> None:
        """It sends ADS-B after all, or one that does is no longer watched or open."""
        if icao in self._rows:
            self._dropped.add(icao)

    def _show(self, icao, aircraft, what, fix: Fix, bursts: int, now: float) -> None:
        minute = int(time.time() // 60)
        self._dropped.discard(icao)
        with self._lock:
            row = self._rows.setdefault(icao, {"trail": deque(maxlen=TRAIL), "place": None, "noted": minute})
            row.update(self._facts(icao, aircraft, bursts, fix, now), **self._told(aircraft, what))
            place = self._place(fix)
            newer = place and (not row["trail"] or place["ts"] - row["trail"][-1]["ts"] > 1)
            if place:
                row["place"] = place
                if newer:
                    row["trail"].append(self._step(place))
            # One check a minute; none as it appears, before it had a chance. A place can be older than the last on
            # the trail, which a combined fit put there: then the next cycle's is taken.
            if row["noted"] != minute and (newer or not place):
                row["noted"] = minute
                self._note(what.reason, aircraft, what.altitude_ft, fix, row["trail"][-1] if place else None)

    def _note(self, why: str, aircraft: dict, altitude_ft, fix: Fix, step: dict | None) -> None:
        """A check for the record of an aircraft without ADS-B."""
        lat, lon = aircraft.get("lat"), aircraft.get("lon")
        source = "mlat" if why == "mlat" and None not in (lat, lon) else "none"
        check = self._outcome(source, lat, lon, altitude_ft, fix)
        if source == "mlat" and step:
            self._unmatched.append((step, check))
        else:
            self.record.append(check)

    def _outcome(self, source: str, lat, lon, altitude_ft, fix: Fix, error=None) -> dict:
        known = source != "none"
        return {"ts": int(time.time()), "source": source, "lat": lat if known else None, "lon": lon if known else None,
                "altitude_ft": altitude_ft, "grade": fix.grade,
                "reason": fix.reason or ("" if fix.basis == "measured" else fix.basis), "range_radars": fix.range_radars,
                "bearing_radars": fix.bearing_radars, "error_km": error, "expected_km": fix.error_km,
                "version": self._version}

    def save_sequences(self, save) -> None:
        """Hand the pulse sequences to save(rows, radars without) if there are newer ones."""
        latest = self._sequences
        if latest and any(latest):
            save(*latest)
            if self._sequences is latest:
                self._sequences = None

    def save_radar_places(self, save) -> None:
        if self.core.radar_places:
            self.core.radar_places.take(save)

    def save_pair_places(self, save) -> None:
        if self.core.pair_places:
            self.core.pair_places.take(save)

    @staticmethod
    def _facts(icao, aircraft, bursts: int, fix: Fix, now: float) -> dict:
        return {"icao": f"{icao:06X}", "solved": now, "heard": now - (aircraft.get("age") or 0),
                "callsign": aircraft.get("callsign"), "type_code": aircraft.get("type_code"),
                "military": bool(aircraft.get("military")), "bursts": bursts, "fix": fix}

    @staticmethod
    def _told(aircraft: dict, what) -> dict:
        """What the aircraft says of itself, for its row."""
        out = {"altitude_ft": what.altitude_ft, "maybe_ground": what.maybe_ground, "why": what.reason}
        if aircraft.get("altitude") is not None and aircraft.get("last_alt_age") is not None:
            # Older than the solver takes, but still what the aircraft last said.
            out["reported"] = {"ft": aircraft["altitude"], "ts": time.time() - aircraft["last_alt_age"]}
        return out

    def _place(self, fix: Fix) -> dict | None:
        newest = self.core.newest_us
        if fix.lat is None or not 0 <= newest - fix.us <= LAG_US + FOLLOW_US:  # outside it, the clock restarted since
            return None
        ago_s = self.core.store.silent_s() + (newest - fix.us) / 1e6
        return {"ts": time.time() - ago_s, "lat": fix.lat, "lon": fix.lon,
                "grade": fix.grade, "basis": fix.basis, "carried_s": fix.carried_s, "error_km": fix.error_km,
                "minor_km": fix.minor_km, "major_deg": fix.major_deg, "east_m_s": fix.east_m_s, "north_m_s": fix.north_m_s}

    @staticmethod
    def _step(place: dict, known: dict | None = None) -> dict:
        """One point of a trail; known is where ADS-B or MLAT had the aircraft then, and how far off that is."""
        return {**{k: place[k] for k in ("ts", "lat", "lon", "grade", "basis", "error_km")}, "known": known}

    def _compare_with_mlat(self, now: float) -> None:
        """A place waits for the MLAT position after it: none is extrapolated."""
        wall_us = time.time() * 1e6
        self._mlat.prune(wall_us - MLAT_KEPT_US)
        for icao, row in self._rows.items():
            for step in reversed(row["trail"]):
                if step["known"] or step["ts"] * 1e6 < wall_us - MLAT_KEPT_US:
                    break
                found = self._mlat.at(icao, step["ts"] * 1e6)
                if found:
                    off = off_km((step["lat"], step["lon"]), found[:2])
                    own = MLAT_TIME_S * (self._mlat.speed_km_s(icao, step["ts"] * 1e6) or 0.0)
                    step["known"] = {"source": "mlat", "lat": found[0], "lon": found[1], "off_km": off, "error_km": own}
                    self._mlat_checks.append((now, icao, step["grade"], off, math.hypot(step["error_km"], own)))
        waiting = []
        for step, check in self._unmatched:
            if known := step["known"]:
                check.update(lat=known["lat"], lon=known["lon"], error_km=known["off_km"], known_error_km=known["error_km"])
            elif step["ts"] * 1e6 >= wall_us - MLAT_KEPT_US:
                waiting.append((step, check))
                continue
            self.record.append(check)
        self._unmatched = waiting

    def _check(self, icao: int, bursts: int, at: float, now: float) -> None:
        known = self.core.position(icao, at)
        if known is None:
            return
        fix = self.core.locate(icao, known[2])
        self._checked[icao] = now
        error = where = None
        if fix.lat is not None:
            truth = self.core.position(icao, fix.us)
            if truth is None:
                return
            error = off_km((fix.lat, fix.lon), truth[:2])
            where = {"source": "adsb", "lat": truth[0], "lon": truth[1], "off_km": error}
        aircraft, place = self._aircraft.get_aircraft_live(f"{icao:06X}") or {}, self._place(fix)
        with self._lock:
            self._check_rows[icao] = {**self._facts(icao, aircraft, bursts, fix, now), "why": "check",
                                      "altitude_ft": round(known[2] / FT_KM), "maybe_ground": False, "place": place,
                                      "trail": [self._step(place, where)] if place else []}
            self._checks.append((now, icao, fix.grade, error, fix.error_km))
            there = truth if where else known
            self.record.append(self._outcome("adsb", there[0], there[1], round(there[2] / FT_KM), fix, error))
        self._check_clusters(icao, known, now)

    def _check_clusters(self, icao: int, known, now: float) -> None:
        """The same aircraft by its individual replies alone, kept apart from the usual checks."""
        if icao not in self.core.questioned():
            return
        fix, error = self.core.by_replies(icao, known[2]) or Fix("none", "too_little"), None
        if fix.lat is not None:
            truth = self.core.position(icao, fix.us)
            if truth is None:
                return
            error = off_km((fix.lat, fix.lon), truth[:2])
        with self._lock:
            self._cluster_checks.append((now, icao, fix.grade, error, fix.error_km))
            self.record.append(self._outcome("clusters", known[0], known[1], round(known[2] / FT_KM), fix, error))

    # -- answers

    def status(self) -> dict:
        beams = self.core.store.beams()
        with self._lock:
            state = "waiting" if not beams or not self.core.newest_us else "running"
            return {"state": state, "radars": len(beams), "cycle": dict(self._cycle),
                    "receiver": {"lat": self.core.receiver[0], "lon": self.core.receiver[1]},
                    "self_check": self._measured(self._checks), "mlat_check": self._measured(self._mlat_checks),
                    "cluster_check": self._measured(self._cluster_checks),
                    "pulse_sequences": self.core.pulses.status(), "observations": self.core.store.stats()}

    @staticmethod
    def _measured(checks) -> dict:
        def summary(rows):
            errors = sorted(r[3] for r in rows if r[3] is not None)
            cuts = quantiles(errors, n=10, method="inclusive") if len(errors) > 1 else errors * 9
            return {"n": len(errors), "median_km": cuts[4] if cuts else None, "p90_km": cuts[8] if cuts else None,
                    "within_estimate": sum(r[3] <= r[4] for r in rows if r[3] is not None)}
        rows = list(checks)
        return {"tried": len(rows), "aircraft": len({r[1] for r in rows}), "all": summary(rows),
                **{g: summary([r for r in rows if r[2] == g]) for g in ("good", "rough")}}

    @staticmethod
    def _summary(row: dict) -> dict:
        fix = row["fix"]
        return {**{k: row[k] for k in ("icao", "callsign", "type_code", "military", "altitude_ft", "maybe_ground",
                                       "why", "bursts", "place")},
                "reported_altitude": row.get("reported"),
                "grade": fix.grade, "reason": fix.reason, "height_km": fix.height_km,
                "range_radars": fix.range_radars, "bearing_radars": fix.bearing_radars,
                "reply_radars": fix.reply_radars, "tracked": fix.tracked,
                "heard_s": round(time.monotonic() - row["heard"], 1),
                "solved_s": round(time.monotonic() - row["solved"], 1), "trail": [dict(p) for p in row["trail"]]}

    def aircraft(self) -> list[dict]:
        with self._lock:
            return [self._summary(row) for row in (*self._rows.values(),
                                                   *(row for i, row in self._idle.items() if i not in self._rows))]

    def checks(self) -> list[dict]:
        """The latest aircraft with ADS-B placed as if they had none, newest first."""
        with self._lock:
            # Not one that has lost its ADS-B since: that is on the other list.
            rows = [row for i, row in self._check_rows.items() if i not in self._rows and i not in self._idle]
            return [self._summary(row) for row in sorted(rows, key=lambda r: -r["solved"])]

    def detail(self, icao: int) -> dict | None:
        """One aircraft with what its answer rests on, ready to draw."""
        beams = self.core.store.beams()
        with self._lock:
            row = self._rows.get(icao) or self._idle.get(icao) or self._check_rows.get(icao)
            if row is None:
                return None
            self._opened[icao] = time.monotonic()
            out, fix = self._summary(row), row["fix"]
        latest = {(e["kind"], e["radar_id"]): e for e in fix.evidence}
        feet = out["altitude_ft"] if out["altitude_ft"] is not None else 20000
        height = fix.height_km if fix.height_km is not None else feet * FT_KM
        radars, rows = {}, []
        for e in fix.evidence:
            reports = beams.get(e["radar_id"])
            if not reports:
                continue
            b = reports[-1]
            radars[e["radar_id"]] = {"id": e["radar_id"], "code": b.code, "lat": b.lat, "lon": b.lon,
                                     "pinned": b.pinned}
            item = {k: e.get(k) for k in ("kind", "radar_id", "value", "miss", "agrees")}
            item["age_s"] = round((self.core.newest_us - e["us"]) / 1e6, 1)
            if latest[e["kind"], e["radar_id"]] is e:  # older ones would draw where it no longer is
                radar = Radar(b.lat, b.lon)
                if e["kind"] == "path":
                    item["line"] = path_outline(radar, self.core.receiver, e["value"], height)
                else:
                    far = 400.0
                    if fix.lat is not None:
                        far = 1.2 * math.dist(ecef(b.lat, b.lon, 0), ecef(fix.lat, fix.lon, 0))
                    item["line"] = ray(radar, e["value"], far)
            rows.append(item)
        return {**out, "evidence": rows, "radars": list(radars.values())}

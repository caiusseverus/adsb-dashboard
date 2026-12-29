"""Radars that ask an aircraft questions of its own are found by when its answers come (radar/contacts.py)."""
import asyncio
import math

import numpy as np
import pytest

from radar import api, contacts
from radar.aircraft_ranging import azimuth_point
from radar.contacts import Contacts
from radar.localise_observations import Beam

START = 1e9
RADARS = {1: (51.5, -0.5, 4.0), 2: (52.5, 0.5, 5.1), 3: (50.8, 1.2, 6.3), 4: (52.0, -1.5, 8.2), 5: (51.0, 0.0, 11.9)}
SKY = {0xA1: (51.7, 0.3), 0xA2: (52.1, -0.4), 0xA3: (51.2, 0.9)}


def beam(radar, place=None, period=None, phase=0.0):
    lat, lon, usual = RADARS[radar]
    lat, lon = place or (lat, lon)
    return Beam(at_us=START, radar_id=radar, code=radar, lat=lat, lon=lon, pinned=True, period_s=period or usual,
                epoch_us=START, offset_deg=40.0 * radar + phase, fit_deg=1, beam_deg=1)


BEAMS = [beam(i) for i in RADARS]


def passes(beam, sky, since, until):
    """When a beam is on an aircraft. sky: its place, or what gives it at a time."""
    us, period = since, beam.period_s * 1e6
    while us < until:
        lat, lon = sky(us) if callable(sky) else sky
        ahead = (azimuth_point(beam.lat, beam.lon, lat, lon) - beam.azimuth(us)) % 360
        yield us + ahead / 360 * period
        us += (ahead + 180) / 360 * period


class Listening:
    def __init__(self, sky=SKY, beams=BEAMS):
        self.now, self.sky, self.beams, self.moved = START, dict(sky), beams, {}
        self.time = 0.0
        self.contacts = Contacts(clock=lambda: self.time)
        self.contacts.ask()

    def place(self, icao, us):
        at = self.sky.get(icao)
        return at and (*(at(us) if callable(at) else at), 3.0)

    def hear(self, seconds, asking, heard=1.0, chance=0.0, seed=1, ask=True):
        """asking: {aircraft: the radars that ask it}; heard: the share of answers we get; chance: others, per second."""
        rng, until = np.random.default_rng(seed), self.now + seconds * 1e6
        replies = [(us, icao) for icao, radars in asking.items() for b in self.beams if b.radar_id in radars
                   for us in passes(b, self.sky[icao], self.now, until) if rng.random() < heard]
        replies += [(self.now + us, icao) for icao in asking for us in rng.uniform(0, seconds * 1e6, int(chance * seconds))]
        self.contacts.add(replies)
        while self.now < until:
            self.now += 5e6
            self.time += 5
            if ask:
                self.contacts.ask()
            places = {icao: at for icao in self.sky if (at := self.place(icao, self.now))}
            self.contacts.work(self.now, places, self.place, self.beams, self.moved)
        return self

    def found(self):
        return {icao: set(radars) for icao, radars in self.contacts.ask()["contacts"].items()}


def test_finds_the_radars_that_ask():
    asking = {0xA1: {1}, 0xA2: {1, 3, 4, 5}, 0xA3: set()}
    assert Listening().hear(125, asking).found() == {0xA1: {1}, 0xA2: {1, 3, 4, 5}}


def test_says_nothing_before_it_has_listened_for_long_enough():
    listening = Listening().hear(40, {0xA1: {1}})
    assert listening.found() == {}
    assert listening.contacts.ask()["listened_s"] == 35   # from the first work on
    assert listening.contacts.without(1) == {}
    assert listening.hear(20, {0xA1: {1}}).found() == {0xA1: {1}}
    assert listening.contacts.without(1).keys() == {0xA2, 0xA3}


def test_a_slow_radar_needs_more_time():
    listening = Listening().hear(60, {0xA1: {5}})
    assert listening.found() == {} and listening.contacts.without(5) == {}  # not "no contact": it cannot tell yet
    assert listening.hear(65, {0xA1: {5}}).found() == {0xA1: {5}}


def test_lost_answers():
    assert Listening().hear(125, {0xA1: {1, 2}}, heard=0.85).found() == {0xA1: {1, 2}}


def test_answers_to_others_are_not_a_contact():
    # Three a second, as for an aircraft asked by many radars we do not know.
    for seed in range(5):
        assert Listening().hear(125, dict.fromkeys(SKY, set()), chance=3, seed=seed).found() == {}


def test_a_contact_among_answers_to_others():
    assert Listening().hear(125, {0xA1: {2}}, chance=2).found() == {0xA1: {2}}


def test_two_radars_that_turn_alike_are_told_apart_by_where_they_point():
    beams = [beam(1), beam(2, period=4.0)]
    found = Listening(beams=beams).hear(125, {0xA1: {1}, 0xA2: {2}, 0xA3: {1, 2}}).found()
    assert found == {0xA1: {1}, 0xA2: {2}, 0xA3: {1, 2}}


@pytest.mark.parametrize("period", [4.0, 8.0])
def test_answers_to_one_radar_are_not_taken_for_answers_to_another_that_turns_in_step(period):
    place, asks = SKY[0xA1], beam(1)
    other = beam(2, period=period)
    # Turned so that it passes the aircraft with radar 1, a little off.
    at = next(passes(asks, place, START, START + 5e6))
    off = azimuth_point(other.lat, other.lon, *place) - other.azimuth(at) + 0.8
    beams = [asks, beam(2, period=period, phase=off), beam(3)]
    listening = Listening({0xA1: place}, beams).hear(125, {0xA1: {1, 3}})
    assert listening.found() == {0xA1: {1, 3}}
    assert listening.contacts.without(2) == {}  # nor is it said to have no contact


def test_an_aircraft_that_moves():
    def flying(us):
        return 51.6 + (us - START) * 0.13 / 60e6, 0.1  # 470 knots
    assert Listening({0xA1: flying}).hear(150, {0xA1: {1, 3}}).found() == {0xA1: {1, 3}}


def test_a_contact_ends():
    listening = Listening().hear(125, {0xA1: {1}})
    assert listening.found() == {0xA1: {1}}
    assert listening.hear(75, {0xA1: set()}).found() == {}
    assert 0xA1 in listening.contacts.without(1)


def test_a_contact_does_not_flicker():
    listening = Listening().hear(125, {0xA1: {1}})
    for seed in range(20):  # just under what it takes to become one
        assert listening.hear(10, {0xA1: {1}}, heard=0.62, seed=seed).found() == {0xA1: {1}}


def test_an_aircraft_that_drops_out_starts_again():
    listening = Listening().hear(125, {0xA1: {1}, 0xA2: {1}})
    gone = listening.sky.pop(0xA1)
    assert 0xA1 not in listening.hear(25, {0xA2: {1}}).found()
    listening.sky[0xA1] = gone
    assert listening.hear(30, {0xA1: {1}, 0xA2: {1}}).found() == {0xA2: {1}}
    assert listening.hear(30, {0xA1: {1}, 0xA2: {1}}).found() == {0xA1: {1}, 0xA2: {1}}


def test_a_new_aircraft_does_not_take_over_what_was_kept_for_an_earlier_one():
    listening = Listening({0xA1: SKY[0xA1]}).hear(125, {0xA1: {1}})
    listening.sky = {}
    listening.hear(25, {})
    listening.sky = {0xA2: SKY[0xA1]}
    assert listening.hear(60, {0xA2: set()}).found() == {}


def test_a_radar_that_moves_or_is_lost_starts_again():
    listening = Listening().hear(125, {0xA1: {1, 2}})
    listening.moved = {1: listening.now + 1}
    assert listening.hear(5, {0xA1: {1, 2}}).found() == {0xA1: {2}}
    listening.beams = [b for b in BEAMS if b.radar_id != 2]
    assert listening.hear(5, {0xA1: {1}}).found() == {}
    listening.beams = BEAMS
    assert listening.hear(60, {0xA1: {1, 2}}).found() == {0xA1: {1, 2}}
    assert listening.contacts.listened_to(2) == 55 and listening.contacts.listened_to(3) == 190
    assert listening.contacts.listened_to(9) is None


def test_no_radars_and_no_aircraft():
    listening = Listening(beams=[]).hear(60, {0xA1: set()})
    assert listening.found() == {}
    listening = Listening(sky={}).hear(60, {})
    assert listening.found() == {} and listening.contacts.ask()["listened_s"] == 55


def test_a_radar_too_far_or_too_near_is_no_contact():
    far, near = beam(1, place=(58.5, 0.3)), beam(2, place=(51.71, 0.3))
    assert Listening({0xA1: SKY[0xA1]}, [far, near]).hear(125, {0xA1: {1, 2}}).found() == {}


def test_a_radar_below_the_horizon_of_a_low_aircraft_is_no_contact():
    listening = Listening({0xA1: SKY[0xA1]}, [beam(1, place=(53.5, 0.3)), beam(2)])
    height = 0.3
    listening.place = lambda icao, us: (*SKY[0xA1], height)
    assert listening.hear(125, {0xA1: {1, 2}}).found() == {0xA1: {2}}
    height = 9.0
    assert listening.hear(125, {0xA1: {1, 2}}).found() == {0xA1: {1, 2}}


def test_a_clock_restart_forgets_everything():
    listening = Listening().hear(125, {0xA1: {1}})
    listening.contacts.clear()
    assert listening.contacts.ask() == {"listened_s": None, "window_s": 120, "contacts": {}}
    listening.now = START
    assert listening.hear(60, {0xA1: {1}}).found() == {0xA1: {1}}


def test_it_works_only_while_asked():
    listening = Listening().hear(125, {0xA1: {1}})
    listening.hear(contacts.WANTED_S + 5, {0xA1: {1}}, ask=False)
    assert not listening.contacts.wanted
    assert listening.contacts._turns.size == 0 and listening.contacts._replies == []
    listening.contacts.add([(listening.now + 1, 0xA1)])
    assert listening.contacts._replies == []
    assert listening.found() == {}  # which asks again
    assert listening.hear(60, {0xA1: {1}}).found() == {0xA1: {1}}


def test_says_nothing_of_a_radar_that_would_not_stand_out():
    # So many answers to others that one asking on every turn looks the same as one that does not.
    listening = Listening().hear(125, {0xA1: set(), 0xA2: set()}, chance=40)
    assert listening.found() == {}
    assert 0xA1 not in listening.contacts.without(1) and 0xA3 in listening.contacts.without(1)


def test_never_asked_it_does_nothing():
    idle = Contacts()
    idle.add([(START, 0xA1)])
    idle.work(START, {0xA1: (51.7, 0.3, 3)}, None, BEAMS, {})
    assert idle._rows == {} and idle._replies == []


@pytest.mark.parametrize("aircraft", [300])
def test_many_aircraft(aircraft):
    rng = np.random.default_rng(2)
    sky = {i: (51.5 + rng.uniform(-1, 1), rng.uniform(-1, 1)) for i in range(1, aircraft + 1)}
    asking = {i: {1 + i % 4} for i in sky}
    found = Listening(sky).hear(125, asking).found()
    right = sum(found.get(i) == asking[i] for i in sky)
    assert right > 0.95 * aircraft and math.isfinite(right)


class Service:
    def __init__(self, found=None, reason=None):
        self.locator = found and type("L", (), {"core": type("C", (), {"contacts": found})})
        self._reason = reason

    def reason(self):
        return self._reason


def test_the_endpoint_says_why_there_is_nothing(monkeypatch):
    nothing = {"listened_s": None, "radar_s": None, "contacts": {}, "in_sight": None}
    monkeypatch.setattr(api, "_locate_service", None)
    assert asyncio.run(api.get_contacts([])) == {"reason": "off", **nothing}
    monkeypatch.setattr(api, "_locate_service", Service(reason="no_radar_worker"))
    assert asyncio.run(api.get_contacts([1])) == {"reason": "no_radar_worker", **nothing}


def test_the_endpoint_gives_contacts_and_those_in_sight_without_one(monkeypatch):
    listening = Listening().hear(125, {0xA1: {1}})
    asked = {}

    class Tracks:
        def overview(self):
            return [{"id": 8, "place": {"lat": None}}, {"id": 1, "place": {"lat": 51.5, "lon": -0.5}}]

    class Horizons:
        def seen_from(self, place, aircraft):
            asked.update(place=place, aircraft=aircraft)
            return [0xA3] if asked.get("known") else None

    monkeypatch.setattr(api, "_locate_service", Service(listening.contacts))
    monkeypatch.setattr(api, "_tracks", Tracks())
    monkeypatch.setattr(api, "horizons", Horizons())
    monkeypatch.setattr(api.config, "TERRAIN_ENABLED", True)
    got = asyncio.run(api.get_contacts([]))
    assert got == {"reason": None, "listened_s": 120, "window_s": 120, "radar_s": None, "contacts": {"0000A1": [1]},
                   "in_sight": None}
    assert asyncio.run(api.get_contacts([8, 1]))["radar_s"] == 120
    assert asyncio.run(api.get_contacts([8, 1]))["in_sight"] is None   # no line of sight worked out for it
    asked["known"] = True
    assert asyncio.run(api.get_contacts([8, 1]))["in_sight"] == ["0000A3"]
    assert asked["place"] == (51.5, -0.5) and asked["aircraft"].keys() == {0xA2, 0xA3}
    assert asked["aircraft"][0xA2][2] == pytest.approx(3 / 0.3048e-3)  # feet
    assert asyncio.run(api.get_contacts([77]))["in_sight"] is None
    monkeypatch.setattr(api.config, "TERRAIN_ENABLED", False)
    assert asyncio.run(api.get_contacts([1]))["in_sight"] is None

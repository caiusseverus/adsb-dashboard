"""The live locator and its routes, fed the worker's batches for a made-up sky."""
import json
import math
import time
from collections import deque
from dataclasses import asdict, replace
from collections import Counter
from types import SimpleNamespace

import numpy as np
import pytest
from fastapi import HTTPException

from radar import aircraft_locator
from radar.aircraft_locator import (AGAIN_S, FORGET_S, HOLD_LONGEST_S, HOLD_MOST, HOLD_ONE_IN, HOLD_S, MLAT_LATE_S, MLAT_TIME_S, SETTLE_S,
                                    AircraftLocator, HeldBack)
from radar.aircraft_ranging import C_KM_PER_US, Path, azimuth, ecef, slowed
from radar.aircraft_solver import Fix
from radar.locate_api import get_localise, get_localised_aircraft

RX = (51.5, 0.2)
RADARS = {1: (52.4, 0.6), 2: (51.0, -1.5), 3: (50.6, 2.4)}
FEET, HEIGHT = 30000, 30000 * 0.3048e-3
SKY = {0x401ABC: (51.9, -0.9), 0x402000: (51.93, -0.92), 0x403000: (51.87, -0.93)}
HIDDEN = 0x401ABC
START = 1e9  # µs since the receiver started


class Aircraft:
    """AircraftState as the locator sees it."""

    def __init__(self):
        self.age = 1.0
        self.individual_replies = None

    def without_adsb(self, heard_s):
        return [f"{HIDDEN:06X}"] if self.age <= heard_s else []

    def get_aircraft_live(self, icao):
        known = int(icao, 16) != HIDDEN
        return {"icao": icao, "age": self.age, "msg_count": 50, "altitude": FEET, "last_alt_age": 1.0,
                "pos_confident": known, "last_pos_age": 1.0 if known else None, "pos_source": "adsb" if known else None,
                "callsign": "TEST", "type_code": "B738", "military": False}


def path_km(radar, place):
    p = ecef(*place, HEIGHT)
    return math.dist(p, ecef(*radar, 0.05)) + math.dist(p, ecef(*RX, 0.05))


def batches(seconds):
    """Each second: every radar's beam, then the bursts of the aircraft its beam passed."""
    seq = 0
    for s in range(seconds):
        now = START + s * 1e6
        base = {"version": 2, "receiver": "local", "session": "a", "epoch": 1, "generation": 1, "dropped": 0}
        yield {**base, "events": [], "beams_at_us": now, "beams": [
            {"radar_id": i, "code": i, "lat": lat, "lon": lon, "pinned": True, "period_s": 4.0, "epoch_us": START,
             "offset_deg": 0.0, "fit_deg": 0.3, "beam_deg": 3.0} for i, (lat, lon) in RADARS.items()]}
        events = []
        for i, radar in RADARS.items():
            lead = float(azimuth(*radar, *SKY[HIDDEN])) % 360
            sent = START + lead / 360 * 4e6 + (s // 4) * 4e6
            if s % 4 != int(lead / 90):
                continue
            for icao, place in SKY.items():
                seq += 1
                first = sent + 128 + path_km(radar, place) / C_KM_PER_US
                events.append({"seq": seq, "burst_id": seq, "icao": icao, "code": i, "centroid_us": first,
                               "duration_us": 0, "replies": 2, "first_us": first, "gaps_us": [5000.0],
                               "reason": "used", "radar_id": i, "period_s": 4.0, "lat": radar[0], "lon": radar[1],
                               "origin_generation": 1, "model_generation": 1, "usable": True, "candidates": [],
                               "bearing_deg": float(azimuth(*radar, *place)) % 360})
        yield {**base, "events": sorted(events, key=lambda e: e["seq"])}


def positions(us):
    return [{"icao": f"{icao:06X}", "lat": lat, "lon": lon, "altitude": FEET, "pos_confident": True,
             "radar_position": {"time_basis": "native_beast", "ticks": us * 12, "epoch": 1}}
            for icao, (lat, lon) in SKY.items() if icao != HIDDEN]


@pytest.fixture
def locator():
    locator = AircraftLocator(Aircraft(), RX)
    # Both others held back for long enough to be checked: in this small sky none would be.
    held = locator._held
    held.choose = lambda sending, now: None
    held._since = dict.fromkeys((i for i in SKY if i != HIDDEN), -math.inf)
    for i, b in enumerate(batches(40)):
        locator.core.store.ingest_batch(b)
        if i % 4 == 1:
            locator.add_positions(positions(START + i / 2 * 1e6))
    return locator


def km(a, b):
    return math.dist(ecef(*a, 0), ecef(*b, 0))


def test_places_the_hidden_one_and_checks_itself_on_the_others(locator):
    locator.cycle()
    (row,) = locator.aircraft()
    assert (row["icao"], row["grade"], row["why"], row["range_radars"]) == ("401ABC", "good", "never_positioned", 3)
    assert km((row["place"]["lat"], row["place"]["lon"]), SKY[HIDDEN]) < 0.1
    assert len(row["trail"]) == 1
    status = locator.status()
    assert status["state"] == "running" and status["radars"] == 3
    assert status["cycle"]["solved"] == 1 and status["cycle"]["skipped"] == 0
    assert status["cycle"]["checked"] == 1
    locator.cycle()  # the other one's turn
    check = locator.status()["self_check"]
    assert check["aircraft"] == 2 and check["good"]["n"] == 2 and check["good"]["p90_km"] < 0.1
    assert check["good"]["within_estimate"] == 2


def test_an_altitude_too_old_to_solve_by_is_still_reported(locator):
    live = locator._aircraft.get_aircraft_live
    age = [40.0, FEET]
    locator._aircraft.get_aircraft_live = lambda icao: {**live(icao), "last_alt_age": age[0], "altitude": age[1]}
    locator.cycle()
    (row,) = locator.aircraft()
    assert row["altitude_ft"] is None and row["reported_altitude"]["ft"] == FEET
    assert time.time() - row["reported_altitude"]["ts"] == pytest.approx(40, abs=5)
    age[:] = None, None  # over a minute old: the dashboard no longer has it, the row does
    locator.cycle()
    assert locator.aircraft()[0]["reported_altitude"]["ft"] == FEET


def test_a_check_shows_where_the_aircraft_really_was(locator):
    locator.cycle()
    (check,) = locator.checks()
    icao = int(check["icao"], 16)
    (step,), true = check["trail"], SKY[icao]
    assert check["why"] == "check" and check["altitude_ft"] == FEET and step["known"]["source"] == "adsb"
    assert (step["known"]["lat"], step["known"]["lon"]) == pytest.approx(true)
    assert step["known"]["off_km"] == pytest.approx(km((step["lat"], step["lon"]), true)) and step["known"]["off_km"] < 0.1
    assert locator.detail(icao)["evidence"]
    assert [r["icao"] for r in locator.aircraft()] == ["401ABC"]


def test_a_place_is_compared_with_mlat_once_mlat_has_passed_it(locator, monkeypatch):
    live, clock, say = locator._aircraft.get_aircraft_live, [1e9], {}
    monkeypatch.setattr(locator._aircraft, "get_aircraft_live", lambda icao: {**live(icao), **say})
    monkeypatch.setattr("radar.aircraft_locator.time.time", lambda: clock[0])
    lat, lon = SKY[HIDDEN]
    say.update(pos_source="mlat", mlat=True, pos_confident=True, lat=lat - 0.01, lon=lon, last_pos_age=6.0)
    locator.cycle()
    (row,) = locator.aircraft()
    assert row["place"] and row["trail"][0]["known"] is None  # MLAT's newest position is older than the place
    assert locator.status()["mlat_check"]["all"]["n"] == 0
    say.update(lat=lat + 0.01, last_pos_age=0.0)
    ago = clock[0] - row["place"]["ts"]
    locator.cycle()
    known = locator.aircraft()[0]["trail"][0]["known"]
    assert known["lat"] == pytest.approx(lat - 0.01 + 0.02 * (6 + MLAT_LATE_S - ago) / 6, abs=1e-6)
    assert known["source"] == "mlat" and known["off_km"] == pytest.approx(
        km((row["place"]["lat"], row["place"]["lon"]), (known["lat"], known["lon"])))
    locator.cycle()
    assert locator.status()["mlat_check"]["all"]["n"] == 1  # each place once
    assert known["error_km"] == pytest.approx(MLAT_TIME_S * 0.02 * 111.2 / 6, rel=0.01)  # the way flown in that time


def test_mlat_is_allowed_its_timing_when_a_place_is_judged_by_it(locator):
    fast, wall = 0.25, time.time()
    step = {"ts": wall - 20, "lat": 51.0, "lon": 0.0, "grade": "good", "error_km": 0.1, "known": None}
    for late, counted in ((0.8, 1), (2.0, 0)):          # seconds of flying it is behind
        locator._rows, locator._mlat_checks = {1: {"trail": [{**step}]}}, deque()
        locator._mlat.clear()
        for s in range(-30, 0, 5):
            locator._mlat.add(1, (wall + s) * 1e6, 51.0 + fast * (s + 20 - late) / 111.2, 0.0, 0.0)
        check = {"error_km": None}
        locator._unmatched = [(locator._rows[1]["trail"][0], check)]
        locator._compare_with_mlat(time.monotonic())
        assert check["error_km"] == pytest.approx(fast * late, rel=0.02) and check["known_error_km"] == pytest.approx(fast * MLAT_TIME_S, rel=0.01)
        assert locator._measured(locator._mlat_checks)["good"]["within_estimate"] == counted


def test_no_comparison_across_a_long_mlat_gap(locator, monkeypatch):
    live, say = locator._aircraft.get_aircraft_live, {}
    monkeypatch.setattr(locator._aircraft, "get_aircraft_live", lambda icao: {**live(icao), **say})
    lat, lon = SKY[HIDDEN]
    for age in (8.0, 0.0):
        say.update(pos_source="mlat", mlat=True, pos_confident=True, lat=lat, lon=lon, last_pos_age=age)
        locator.cycle()
    assert locator.aircraft()[0]["trail"][0]["known"] is None


@pytest.fixture
def minutes(monkeypatch):
    """A wall clock that is a minute on at each cycle."""
    clock = [1_800_000_000.0]
    monkeypatch.setattr("radar.aircraft_locator.time.time", lambda: clock[0])
    return clock


def saved(locator):
    rows = []
    locator.record.save(rows.extend)
    return rows


def test_each_check_goes_to_the_record_without_an_address(locator, minutes):
    locator.cycle()
    (check,) = saved(locator)  # the aircraft without a position only just appeared
    assert check["source"] == "adsb" and check["grade"] == "good" and check["error_km"] < 0.1
    assert (check["lat"], check["lon"]) in [pytest.approx(p) for i, p in SKY.items() if i != HIDDEN]
    assert check["altitude_ft"] == FEET and "icao" not in check and "callsign" not in check
    minutes[0] += 60
    locator.cycle()
    locator.cycle()
    rows = [r for r in saved(locator) if r["source"] != "adsb"]
    assert [(r["source"], r["grade"], r["lat"], r["error_km"]) for r in rows] == [("none", "good", None, None)]
    assert saved(locator) == []


def test_a_place_with_mlat_is_recorded_once_mlat_has_passed_it(locator, minutes, monkeypatch):
    live, (lat, lon) = locator._aircraft.get_aircraft_live, SKY[HIDDEN]
    monkeypatch.setattr(locator._aircraft, "get_aircraft_live", lambda icao: {
        **live(icao), "pos_source": "mlat", "mlat": True, "pos_confident": True, "lat": lat, "lon": lon, "last_pos_age": age})
    age = 1.0
    locator.cycle()
    minutes[0] += 60
    locator._rows[HIDDEN]["trail"].clear()  # as if found just now
    age = 6.0
    locator.cycle()
    assert "mlat" not in {r["source"] for r in saved(locator)}
    age = 0.0
    locator.cycle()
    (row,) = [r for r in saved(locator) if r["source"] == "mlat"]
    assert row["lat"] == pytest.approx(lat) and row["error_km"] < 0.1


def test_a_place_mlat_never_passes_is_recorded_without_an_error(locator, minutes, monkeypatch):
    live, (lat, lon) = locator._aircraft.get_aircraft_live, SKY[HIDDEN]
    monkeypatch.setattr(locator._aircraft, "get_aircraft_live", lambda icao: {
        **live(icao), "pos_source": "mlat", "mlat": True, "pos_confident": True, "lat": lat, "lon": lon, "last_pos_age": 14.0})
    locator.cycle()
    minutes[0] += 60
    locator._rows[HIDDEN]["trail"].clear()
    locator.cycle()
    monkeypatch.setattr(locator._aircraft, "get_aircraft_live", live)
    minutes[0] += 100
    locator.cycle()
    (row,) = [r for r in saved(locator) if r["source"] == "mlat"]
    assert row["grade"] == "good" and row["error_km"] is None


def test_checks_wait_when_they_cannot_be_saved(locator):
    locator.cycle()

    def fail(rows):
        raise OSError("database is locked")

    with pytest.raises(OSError):
        locator.record.save(fail)
    assert len(saved(locator)) == 1


def quiet(locator, seconds):
    """Nothing more is heard of the aircraft for so long; others are."""
    locator.core._newest_us += seconds * 1e6


def test_a_confirmed_place_is_carried_on_and_then_dropped(locator):
    core = locator.core
    assert core.locate(HIDDEN, HEIGHT).basis == "measured"
    quiet(locator, 60)
    fix = core.locate(HIDDEN, HEIGHT)
    assert fix.basis == "carried" and fix.grade == "rough" and 55 < fix.carried_s < 65
    assert km((fix.lat, fix.lon), SKY[HIDDEN]) < fix.error_km
    assert core.locate(HIDDEN, HEIGHT, use_past=False).lat is None
    quiet(locator, 70)
    assert core.locate(HIDDEN, HEIGHT).lat is None
    core.prune()
    assert core.followed() == []


def far_place(core):
    """A rough place 200 km off the track, as a few wrong measurements can make it."""
    lat, lon = SKY[HIDDEN]
    return Fix("rough", us=core.newest_us - 5e6, lat=lat - 1.8, lon=lon, east_m_s=0.0, north_m_s=0.0, error_km=8.0,
               minor_km=4.0, major_deg=0.0, spread=np.diag([16.0, 64.0, 0.01, 0.01]))


def test_a_rough_place_far_off_a_confirmed_track_is_not_believed(locator, monkeypatch):
    core = locator.core
    core.locate(HIDDEN, HEIGHT)
    quiet(locator, 60)
    monkeypatch.setattr(aircraft_locator, "solve", lambda *a: far_place(core))
    monkeypatch.setattr(aircraft_locator, "follow", lambda *a: Fix("direction", "measurements_disagree"))
    monkeypatch.setattr(core, "_bursts", {HIDDEN: [{"centroid_us": core.newest_us - 5e6, "usable": True,
                                                    "radar_id": 1, "bearing_deg": 0.0}]})
    monkeypatch.setattr(aircraft_locator, "path_lengths", lambda *a: [])
    fix = core.locate(HIDDEN, HEIGHT)
    assert fix.basis == "carried" and km((fix.lat, fix.lon), SKY[HIDDEN]) < fix.error_km
    # Nor when the track joined the fit but was outvoted.
    monkeypatch.setattr(aircraft_locator, "follow", lambda *a: replace(far_place(core), basis="followed"))
    fix = core.locate(HIDDEN, HEIGHT)
    assert fix.basis == "carried" and all(km((e.lat, e.lon), SKY[HIDDEN]) < 1 for e in core._past[HIDDEN])
    # With no confirmed track there is nothing to hold against it.
    core._past.clear()
    assert core.locate(HIDDEN, HEIGHT).grade == "rough"


def test_a_good_place_away_from_its_track_is_rough_until_another_agrees(locator, monkeypatch):
    core = locator.core
    core.locate(HIDDEN, HEIGHT)
    track = core._past[HIDDEN][-1]
    away = lambda *a: replace(far_place(core), grade="good", error_km=0.5, spread=np.diag([0.1, 0.25, 1e-4, 1e-4]))
    monkeypatch.setattr(aircraft_locator, "solve", away)
    monkeypatch.setattr(aircraft_locator, "path_lengths", lambda *a: [])

    def heard_later(seconds):
        quiet(locator, seconds)
        monkeypatch.setattr(core, "_bursts", {HIDDEN: [{"centroid_us": core.newest_us - 5e6, "usable": True,
                                                        "radar_id": 1, "bearing_deg": 0.0}]})
        fix = core.locate(HIDDEN, HEIGHT)
        assert km((fix.lat, fix.lon), SKY[HIDDEN]) > 190      # shown all the same
        return fix.grade, core._past[HIDDEN][-1].confirmed

    assert heard_later(40) == ("rough", False) and track in core._past[HIDDEN]
    assert heard_later(10) == ("rough", False)                # it shares measurements with the one before
    assert heard_later(25) == ("good", True)


def test_an_unconfirmed_place_is_not_carried(locator):
    core = locator.core
    core.locate(HIDDEN, HEIGHT)
    core._past[HIDDEN][-1] = replace(core._past[HIDDEN][-1], confirmed=False)
    quiet(locator, 60)
    assert core.locate(HIDDEN, HEIGHT).lat is None


def test_a_place_that_rests_on_a_radar_since_moved_is_forgotten(locator, monkeypatch):
    core = locator.core
    core.locate(HIDDEN, HEIGHT)
    quiet(locator, 60)
    monkeypatch.setattr(core.store, "moved", lambda: {2: core.newest_us})
    assert core.locate(HIDDEN, HEIGHT).lat is None


def test_clearing_forgets_earlier_places(locator):
    locator.cycle()
    assert HIDDEN in locator.core.followed()
    locator.core.clear()
    assert locator.core.followed() == []


def test_an_aircraft_gone_quiet_stays_listed_while_carried_on(locator, minutes):
    locator.cycle()
    quiet(locator, 60)
    minutes[0] += 60
    locator.core.prune()
    assert HIDDEN not in locator.core.heard()
    locator.cycle()
    (row,) = locator.aircraft()
    assert row["place"]["basis"] == "carried" and row["trail"][-1]["basis"] == "carried"
    assert [r["reason"] for r in saved(locator) if r["source"] == "none"] == ["carried"]


def test_following_ends_when_adsb_starts(locator, monkeypatch):
    locator.cycle()
    live = locator._aircraft.get_aircraft_live
    monkeypatch.setattr(locator._aircraft, "get_aircraft_live", lambda icao: {
        **live(icao), "pos_source": "adsb", "pos_confident": True, "last_pos_age": 1.0})
    locator.cycle()
    assert locator.aircraft() == [] and HIDDEN not in locator.core.followed()


def test_a_checked_aircraft_is_looked_at_once_more(locator, monkeypatch):
    import time
    clock, looked = [time.monotonic()], []
    monkeypatch.setattr("radar.aircraft_locator.time.monotonic", lambda: clock[0])
    monkeypatch.setattr("radar.aircraft_locator.random.uniform", lambda low, high: low)
    monkeypatch.setattr(locator, "_check", lambda icao, *_: looked.append(icao))
    for _ in range(3):
        locator.cycle()
        clock[0] += 1
    assert len(looked) == len(set(looked)) == 2  # each once, then none until its time
    clock[0] += AGAIN_S[0]
    locator.cycle()
    locator.cycle()
    assert looked[2:] == looked[:2]


def test_detail_has_lines_to_draw(locator):
    locator.cycle()
    detail = locator.detail(HIDDEN)
    assert {r["code"] for r in detail["radars"]} == {1, 2, 3}
    lines = [e for e in detail["evidence"] if e.get("line")]
    assert sorted(e["kind"] for e in lines) == ["bearing"] * 3 + ["path"] * 3
    for e in lines:
        assert min(km(p, SKY[HIDDEN]) for p in e["line"]) < 25
        if e["kind"] == "path":
            for lat, lon in e["line"][::9]:
                assert path_km(RADARS[e["radar_id"]], (lat, lon)) == pytest.approx(e["value"], abs=0.1)
    assert locator.detail(0x404000) is None


def test_positions_from_another_clock_are_left_out(locator):
    before = locator.core.position(0x402000, START + 60e6)
    locator.add_positions(positions(START + 9e9))
    assert before is None and locator.core.position(0x402000, START + 9e9) is None


def test_too_many_take_turns_and_are_counted(locator, monkeypatch):
    monkeypatch.setattr("radar.aircraft_locator.MAX_TARGETS", 0)
    locator.cycle()
    (row,) = locator.aircraft()
    assert (row["reason"], row["place"], row["why"], row["altitude_ft"]) == ("waiting_turn", None, "never_positioned", FEET)
    assert locator.status()["cycle"]["skipped"] == 1


def test_an_aircraft_no_radar_questions_is_listed_and_can_be_opened(locator, monkeypatch):
    lost = 0x4CA123
    monkeypatch.setattr(locator._aircraft, "without_adsb", lambda *_: [f"{HIDDEN:06X}", f"{lost:06X}"], raising=False)
    real = locator._aircraft.get_aircraft_live
    monkeypatch.setattr(locator._aircraft, "get_aircraft_live", lambda icao: {
        **real(icao), **({"pos_confident": False, "last_pos_age": None, "pos_source": None} if int(icao, 16) == lost else {})})
    locator.cycle()
    rows = {row["icao"]: row for row in locator.aircraft()}
    assert rows[f"{HIDDEN:06X}"]["place"] and rows[f"{lost:06X}"]["reason"] == "not_answering"
    detail = locator.detail(lost)
    assert detail["evidence"] == [] and detail["radars"] == [] and detail["grade"] == "none"


def test_one_whose_beams_went_quiet_never_leaves_both_lists(locator, monkeypatch):
    locator.cycle()
    assert locator.aircraft()[0]["place"]
    locator._rows[HIDDEN]["heard"] -= aircraft_locator.FORGET_S + 1
    monkeypatch.setattr(locator.core.store, "silent_s", lambda: aircraft_locator.SILENT_S + 1)
    seen, real = [], locator._list_idle
    monkeypatch.setattr(locator, "_list_idle", lambda now: (seen.append(locator.detail(HIDDEN)), real(now)))
    locator.cycle()
    assert seen[0] and locator.detail(HIDDEN)["place"] is None


@pytest.mark.parametrize("sent, shown, reason, chosen", [
    (100, False, "adsb_lost", "not_answering"), (10, False, "adsb_unconfirmed", "adsb_unconfirmed"),
    (100, True, None, "not_answering"), (4000, False, "adsb_lost", "not_answering")])
def test_an_aircraft_that_sends_adsb_is_only_placed_when_chosen(locator, monkeypatch, sent, shown, reason, chosen):
    lost = 0x4CA123
    monkeypatch.setattr(locator._aircraft, "without_adsb", lambda *_: [f"{lost:06X}"])
    real = locator._aircraft.get_aircraft_live
    monkeypatch.setattr(locator._aircraft, "get_aircraft_live", lambda icao: {
        **real(icao), "pos_confident": shown, "pos_source": "mlat" if shown else "global_cpr",
        "last_pos_age": 5 if shown else sent, "adsb_age_s": sent, "adsb_sent_s": sent})
    listed = lambda: next((r["reason"] for r in locator.aircraft() if r["icao"] == f"{lost:06X}"), None)
    locator.cycle()
    assert listed() == reason                # one that MLAT shows is left to it
    locator.watched = frozenset([lost])
    locator.cycle()
    assert listed() == chosen


def test_one_out_of_range_is_placed_while_it_is_open(locator, monkeypatch):
    monkeypatch.setattr(locator._aircraft, "without_adsb", lambda *_: [f"{HIDDEN:06X}"])
    real = locator._aircraft.get_aircraft_live
    say = {"adsb_age_s": 100.0, "adsb_sent_s": 100.0}
    monkeypatch.setattr(locator._aircraft, "get_aircraft_live", lambda icao: {**real(icao), **say})
    locator.cycle()
    (row,) = locator.aircraft()
    assert (row["reason"], row["why"], row["place"]) == ("adsb_lost", "stale_adsb", None)
    assert locator.status()["cycle"]["targets"] == 0
    locator.detail(HIDDEN)                   # as the page does for the one selected
    say.update(adsb_sent_s=1.0)              # half a position does not stop it
    locator.cycle()
    (row,) = locator.aircraft()
    assert row["place"]
    locator._opened[HIDDEN] -= aircraft_locator.OPEN_S
    listed, real_list = [], locator._list_idle
    monkeypatch.setattr(locator, "_list_idle", lambda now: (listed.append(locator.aircraft()), real_list(now)))
    locator.cycle()
    assert len(listed[0]) == 1               # on the list all the time, or the page would let go of it
    (row,) = locator.aircraft()
    assert row["reason"] == "adsb_lost" and row["place"] is None and locator.status()["cycle"]["targets"] == 0


def order(locator, monkeypatch, about, budget=99, waiting=()):
    """Which aircraft are solved, in order, for {address: (what the dashboard says of it, seconds since its last turn)}."""
    now, done = time.monotonic(), []
    known = {"pos_confident": False, "last_pos_age": None, "pos_source": None}
    monkeypatch.setattr(locator._aircraft, "get_aircraft_live", lambda icao: {
        "icao": icao, "age": 1.0, "msg_count": 50, "altitude": FEET, "last_alt_age": 1.0, **known, **about[int(icao, 16)][0]})
    monkeypatch.setattr(locator.core, "heard", lambda: dict.fromkeys(about, 5))
    monkeypatch.setattr(locator.core, "questioned", list)
    monkeypatch.setattr(locator.core, "locate", lambda icao, *_, **__: done.append(icao) or Fix("none", "one_radar"))
    monkeypatch.setattr("radar.aircraft_locator.BUDGET_S", budget)
    locator._held._since = {}
    locator._waiting = dict(waiting)
    locator._rows = {i: {"trail": [], "place": None, "noted": 0, "solved": now - ago, "heard": now} for i, (_, ago) in about.items()
                     if ago is not None}
    locator._solve_all(time.perf_counter(), now)
    return done


MLAT = {"pos_source": "mlat", "last_pos_age": 1.0, "lat": 51.0, "lon": 0.0, "pos_confident": True}


def test_the_watched_go_first_and_of_the_others_those_with_mlat_last(locator, monkeypatch):
    locator.watched = frozenset({5})
    locator._opened = {6: time.monotonic()}
    assert order(locator, monkeypatch, {1: (MLAT, 5), 2: ({}, 5), 3: ({"military": True}, 5), 4: ({"interesting": True}, 6),
                                        5: (MLAT, 5), 6: ({}, 6)}) == [6, 2, 5, 1, 4, 3]


def test_a_long_watchlist_takes_no_more_than_half(locator, monkeypatch):
    locator.watched = frozenset(range(1, 9))
    done = order(locator, monkeypatch, {**{i: ({}, 5) for i in range(1, 9)}, **{i: (MLAT, 5) for i in range(11, 16)}})
    assert sum(i < 10 for i in done[:10]) == 5 and len(done) == 13


def test_whoever_has_waited_long_enough_comes_before_a_better_kind(locator, monkeypatch):
    locator.watched = frozenset({2})
    assert order(locator, monkeypatch, {1: (MLAT, 200), 2: ({}, 5), 3: ({}, None), 4: ({}, 5)}) == [1, 3, 2, 4]


def test_one_never_tried_comes_sooner_the_longer_it_waits(locator, monkeypatch):
    about = {1: (MLAT, None), 2: ({}, 30)}
    assert order(locator, monkeypatch, about) == [2, 1]
    waiting = {1: time.monotonic() - 60 - aircraft_locator.NEW_S}
    assert order(locator, monkeypatch, about, waiting=waiting) == [1, 2]


def test_everyone_gets_turns_for_as_long_as_they_are_there(locator, monkeypatch):
    clock, spent, done = [1e6], [0.0], Counter()
    monkeypatch.setattr("radar.aircraft_locator.time", SimpleNamespace(
        monotonic=lambda: clock[0], time=lambda: clock[0], perf_counter=lambda: spent[0]))
    about = range(1, 51)
    known = {"pos_confident": False, "last_pos_age": None, "pos_source": None}
    monkeypatch.setattr(locator._aircraft, "get_aircraft_live", lambda icao: {
        "icao": icao, "age": 1.0, "msg_count": 50, "altitude": FEET, "last_alt_age": 1.0, **known})
    monkeypatch.setattr(locator._aircraft, "without_adsb", lambda *_: [])
    monkeypatch.setattr(locator.core, "heard", lambda: dict.fromkeys(about, 5))
    for name in ("learn", "prune", "place_a_radar"):
        monkeypatch.setattr(locator.core, name, lambda: None)
    silent = [0.0]
    monkeypatch.setattr(locator.core.store, "silent_s", lambda: silent[0])

    def locate(icao, *_, **__):
        spent[0] += 0.51
        done[icao] += 1
        return Fix("none", "one_radar")
    monkeypatch.setattr(locator.core, "locate", locate)
    for cycle in range(500):  # each waits over FORGET_S for its next turn, so its row goes meanwhile
        silent[0] = 10.1 if cycle % 12 == 11 else 0.0
        locator.cycle()
        clock[0] += 5
    turns = [done[i] for i in about]
    assert min(turns) >= max(turns) - 1 > 10


def test_no_check_in_spare_time_while_aircraft_are_left_out(locator, monkeypatch):
    monkeypatch.setattr("radar.aircraft_locator.MAX_TARGETS", 0)
    monkeypatch.setattr(locator, "_last_check", time.monotonic())
    locator._cycle, looked = {"skipped": 1}, []
    monkeypatch.setattr(locator, "_check", lambda icao, *_: looked.append(icao))
    locator.cycle()
    assert locator.status()["cycle"]["skipped"] == 1 and not looked


def test_checks_give_way_as_soon_as_there_are_too_many(locator, monkeypatch):
    monkeypatch.setattr("radar.aircraft_locator.MAX_TARGETS", 0)
    monkeypatch.setattr(locator, "_last_check", time.monotonic())
    looked = []
    monkeypatch.setattr(locator, "_check", lambda icao, *_: looked.append(icao))
    locator.cycle()  # the cycle before left out none
    assert locator.status()["cycle"]["skipped"] == 1 and not looked


def test_a_checked_aircraft_that_loses_adsb_is_in_one_list_only(locator, monkeypatch):
    locator.cycle()
    (check,) = locator.checks()
    lost = int(check["icao"], 16)
    monkeypatch.setattr(locator._aircraft, "without_adsb", lambda *_: [check["icao"]])
    real = locator._aircraft.get_aircraft_live
    monkeypatch.setattr(locator._aircraft, "get_aircraft_live", lambda icao: {
        **real(icao), "pos_confident": False, "pos_source": "global_cpr", "last_pos_age": 90.0, "adsb_age_s": 90.0})
    locator._list_idle(time.monotonic())
    assert check["icao"] in {r["icao"] for r in locator.aircraft()} and locator.checks() == []
    assert locator.detail(lost)["why"] == "stale_adsb" and locator.detail(lost)["evidence"] == []


def test_asking_for_one_that_is_not_listed_does_not_put_it_first(locator):
    locator.cycle()
    assert locator.detail(0x123456) is None and not locator._opened


def test_the_quiet_wait_longer_unless_they_are_watched(locator, monkeypatch):
    locator.watched = frozenset({9})
    assert (locator._wait_s(8, {}, "never_positioned", True) > locator._wait_s(8, {}, "never_positioned", False)
            > locator._wait_s(9, {}, "mlat", True))


def test_checks_are_few_while_aircraft_are_left_out(locator, monkeypatch):
    clock, looked = [1e6], []
    monkeypatch.setattr("radar.aircraft_locator.time.monotonic", lambda: clock[0])
    monkeypatch.setattr("radar.aircraft_locator.BUDGET_S", -1)    # no time to spare at the end
    monkeypatch.setattr(locator, "_check", lambda icao, *_: looked.append(clock[0]))
    for skipped, expected in ((0, 13), (3, 1)):
        looked.clear()
        for _ in range(13):
            locator._cycle, locator._again = {"skipped": skipped}, {}
            locator.cycle()
            clock[0] += 5
        assert len(looked) == expected, skipped


def test_reading_the_details_keeps_an_aircraft_first_for_a_while(locator, monkeypatch):
    locator.cycle()
    locator.detail(HIDDEN)
    assert HIDDEN in locator._opened
    later = time.monotonic() + aircraft_locator.OPEN_S + 1
    monkeypatch.setattr("radar.aircraft_locator.time.monotonic", lambda: later)
    locator.cycle()
    assert not locator._opened


def test_shared_pulses_get_their_time_in_a_full_cycle(locator, monkeypatch):
    done = []
    monkeypatch.setattr("radar.aircraft_locator.BUDGET_S", 0)
    monkeypatch.setattr(locator.core, "place_a_radar", lambda: done.append("sequence"))
    monkeypatch.setattr(locator.core, "place_by_pairs", done.append)
    locator.cycle()
    assert done == [aircraft_locator.PAIRS_S]


def test_an_aircraft_with_adsb_stays_out_when_mlat_takes_over(locator, monkeypatch):
    live = locator._aircraft.get_aircraft_live
    say = {}
    monkeypatch.setattr(locator._aircraft, "get_aircraft_live", lambda icao: {**live(icao), **say})
    say.update(pos_source="mlat", mlat=True, pos_confident=True, last_pos_age=2.0)
    locator.cycle()
    assert [r["why"] for r in locator.aircraft()] == ["mlat"]
    say.update(pos_source="adsb", mlat=False)
    locator.cycle()
    assert locator.aircraft() == []
    say.update(pos_source="mlat", mlat=True, adsb_sent_s=3.0)
    locator.cycle()
    assert locator.aircraft() == [] and locator.status()["cycle"]["targets"] == 0


def test_clock_restart_clears_the_evidence_and_silence_forgets(locator, monkeypatch):
    locator.cycle()
    locator.core.store.ingest_batch({"version": 2, "receiver": "local", "session": "a", "epoch": 2,
                                     "generation": 1, "dropped": 0, "events": []})
    assert locator.core.newest_us == 0 and locator.status()["state"] == "waiting"
    assert len(locator.aircraft()) == 1
    import time
    later = time.monotonic() + FORGET_S + 5
    monkeypatch.setattr("radar.aircraft_locator.time.monotonic", lambda: later)
    locator.cycle()
    assert [r["reason"] for r in locator.aircraft()] == ["not_answering"] and locator.checks() == []


def test_routes(locator):
    service = SimpleNamespace(locator=None, enabled=False, reason=lambda: "off")
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(locate_service=service)))

    def refused(call, *args):
        with pytest.raises(HTTPException) as error:
            call(*args, request)
        return error.value.status_code

    assert get_localise(request)["status"] == {"state": "unavailable", "reason": "off"}
    assert refused(get_localised_aircraft, "401abc") == 409
    locator.cycle()
    service.locator = locator
    body = json.loads(json.dumps(get_localise(request), allow_nan=False))
    assert body["status"]["state"] == "running" and body["aircraft"][0]["icao"] == "401ABC"
    assert len(body["checks"]) == 1
    assert json.loads(json.dumps(get_localised_aircraft("401abc", request), allow_nan=False))["evidence"]
    assert refused(get_localised_aircraft, "404000") == 404
    assert refused(get_localised_aircraft, "zz") == 422


def new_list(core, moved=None):
    """A radar list update: the worker counts it in generation, then reports every beam again."""
    beams = [{**asdict(b), "lat": b.lat + (0.1 if i == moved else 0)}
             for i, (*_, b) in core.store.beams().items()]
    core.store.ingest_batch({"version": 2, "receiver": "local", "session": "a", "epoch": 1, "generation": 2,
                             "dropped": 0, "events": [], "beams_at_us": core.newest_us + 1, "beams": beams})


def test_a_new_radar_list_keeps_the_evidence(locator):
    before = locator.core.locate(HIDDEN, HEIGHT)
    new_list(locator.core)
    after = locator.core.locate(HIDDEN, HEIGHT)
    assert (after.grade, after.lat, after.lon, after.range_radars) == ("good", before.lat, before.lon, 3)


def test_a_moved_radar_loses_only_its_own_evidence(locator):
    moved = next(iter(RADARS))
    locator.core.locate(HIDDEN, HEIGHT)
    new_list(locator.core, moved)
    fix = locator.core.locate(HIDDEN, HEIGHT)
    assert fix.range_radars == 2 and moved not in {e["radar_id"] for e in fix.evidence}
    assert km((fix.lat, fix.lon), SKY[HIDDEN]) < 0.1


def test_reports_a_little_out_of_order_keep_the_beam_history(locator):
    store = locator.core.store
    before = store.beams()
    (*_, last) = before[1]
    batch = {"version": 2, "receiver": "local", "session": "a", "epoch": 1, "generation": 1, "dropped": 0, "events": []}
    store.ingest_batch({**batch, "beams_at_us": last.at_us - 9000, "beams": [asdict(last)]})
    assert len(before[1]) == 40 and store.beams()[1] == before[1]


def test_bursts_the_worker_could_not_sort_reach_the_solver_as_hints(locator, monkeypatch):
    for bursts in locator.core._bursts.values():
        for b in bursts:
            b.update(usable=False, reason="no_spacing")
    seen = []
    monkeypatch.setattr("radar.aircraft_locator.solve", lambda bearings, paths, *_: seen.append((bearings, _[-1])) or Fix("none"))
    locator.core.locate(HIDDEN, HEIGHT)
    (bearings, hints), = seen
    assert bearings == [] and {h.options[0][0] for h in hints} == set(RADARS)
    for h in hints:
        (i, deg), = h.options
        assert abs(deg - float(azimuth(*RADARS[i], *SKY[HIDDEN])) % 360) < 1
    locator.core.locate(HIDDEN, HEIGHT, use_hints=False)
    assert seen[1][1] == []


def test_a_burst_of_a_shared_code_gets_its_distance_from_the_pulses(locator, monkeypatch):
    core = locator.core
    for bursts in core._bursts.values():
        for b in bursts:
            b.update(usable=False, reason="no_spacing", radar_id=0, code=9)
    monkeypatch.setattr(core.store, "beams", lambda: {i: [SimpleNamespace(
        code=9, lat=lat, lon=lon, pinned=True, period_s=4.0, agreed_us=None, at_us=core.newest_us, radar_id=i,
        azimuth=lambda us: (us - START) / 4e6 * 360 % 360)] for i, (lat, lon) in RADARS.items()})
    monkeypatch.setattr(core.store, "moved", dict)

    def path_lengths(event, radar_id, reports, measured, height_km=None):
        """The pulses explain a burst only as that of the radar pointing at the aircraft."""
        deg, there = reports[-1].azimuth(event["first_us"]), float(azimuth(*RADARS[radar_id], *SKY[HIDDEN])) % 360
        return [Path(event["first_us"], radar_id, path_km(RADARS[radar_id], SKY[HIDDEN]), deg, 1)] if abs(deg - there) < 1 else []
    without = core.locate(HIDDEN, HEIGHT)
    core._paths.clear(), core._past.clear()
    monkeypatch.setattr(core.pulses, "path_lengths", path_lengths)
    fix = core.locate(HIDDEN, HEIGHT)
    assert without.range_radars == 0 and fix.range_radars == 3
    assert km((fix.lat, fix.lon), SKY[HIDDEN]) < 0.5


def test_a_few_aircraft_are_held_back_in_turn():
    sky, held = set(range(1, 101)), HeldBack()
    held.choose(sky, 0.0)
    first = held.held()
    assert len(first) == HOLD_MOST and not held.settled(SETTLE_S - 1) and held.settled(SETTLE_S) == first
    held.choose(sky, HOLD_S - 1)
    assert held.held() == first
    held.choose(sky, HOLD_S)
    assert len(held.held()) == HOLD_MOST and len(held.held() & first) == HOLD_MOST - 1
    held.choose(sky, HOLD_S + SETTLE_S - 1)
    assert len(held.held() & first) == HOLD_MOST - 1, "the new one must settle before the next goes"
    held.choose(sky, HOLD_S + SETTLE_S)
    assert len(held.held()) == HOLD_MOST and len(held.held() & first) == HOLD_MOST - 2
    gone = next(iter(held.held()))
    held.choose(sky - {gone}, HOLD_S + SETTLE_S + 1)
    assert gone not in held.held() and len(held.held()) == HOLD_MOST


def test_once_settled_there_is_always_one_to_check():
    sky, held, seen = set(range(1, 101)), HeldBack(), set()
    for now in range(0, 4 * 3600, 2):
        held.choose(sky, float(now))
        seen |= held.held()
        assert now < SETTLE_S or len(held.settled(now)) >= HOLD_MOST - 1
    assert len(seen) > 60, "they still take turns"


def test_none_is_held_for_ever_where_others_keep_leaving():
    # A new one every 3 s, each for one to three minutes: one of those held back has always just come.
    held = HeldBack()
    held._since = {1: 0.0}
    for now in range(0, 3000, 10):
        held.choose({1, *(i for i in range(2, 1200) if 0 <= now + 180 - 3 * i < 60 + i % 5 * 30)}, float(now))
        if 1 not in held.held():
            break
    assert HOLD_S <= now <= HOLD_LONGEST_S


def test_checks_have_their_share_in_a_busy_sky(locator, monkeypatch):
    # Every fit takes a second: the budget is gone after one, so the check must come before.
    clock, live = [0.0], locator.core.locate
    monkeypatch.setattr("radar.aircraft_locator.time.perf_counter", lambda: clock[0])
    def slow(took):
        def locate(icao, *args, **more):
            clock[0] += took if icao != HIDDEN else 1.1
            return live(icao, *args, **more)
        return locate
    def checked(cycles):
        out = []
        for _ in range(cycles):
            locator._again.clear()
            locator.cycle()
            cycle = locator.status()["cycle"]
            assert cycle["solved"] == 1, "the others still get their turn"
            out.append(cycle["checked"])
        return out
    monkeypatch.setattr(locator.core, "locate", slow(0.05))
    assert checked(4) == [1, 1, 1, 1]
    monkeypatch.setattr(locator.core, "locate", slow(0.35))  # a slow machine: a tenth of the time all the same
    assert sum(checked(20)) in (5, 6)


def test_a_failing_check_does_not_stop_the_rest(locator, monkeypatch):
    live = locator.core.locate
    def locate(icao, *args, **more):
        if icao != HIDDEN:
            raise ValueError("broken")
        return live(icao, *args, **more)
    monkeypatch.setattr(locator.core, "locate", locate)
    locator.cycle()
    assert [r["icao"] for r in locator.aircraft()] == ["401ABC"]
    first = set(locator._checked)
    locator.cycle()
    assert len(first) == 1 and set(locator._checked) - first, "the other's turn, not the failing one's again"
    assert not locator._again


def test_none_is_held_back_when_none_can_be_spared():
    held = HeldBack()
    held.choose(set(range(HOLD_ONE_IN - 1)), 0.0)
    assert not held.held()
    held.choose(set(range(HOLD_ONE_IN)), 1.0)
    (one,) = held.held()
    held.choose({one, 99}, 2.0)  # the sky empties: it stays until its time is up, or it would never settle
    assert held.held() == {one}
    held.choose({one, 99}, 1.0 + HOLD_S)
    assert not held.held()


def learnt_from(monkeypatch, change):
    """What reaches the pulse sequences when the worker's batches are changed first."""
    locator, taught = AircraftLocator(Aircraft(), RX), []
    locator._held.choose = lambda sending, now: None
    monkeypatch.setattr(locator.core.pulses, "learn", taught.extend)
    for i, b in enumerate(batches(40)):
        change(b)
        locator.core.store.ingest_batch(b)
        if i % 4 == 1:
            locator.add_positions(positions(START + i / 2 * 1e6))
            locator.core.learn()
    return [(radar, code, site, round(sent, 3)) for radar, code, site, sent in taught]


def unnamed(b, reason="period_conflict"):
    for e in b["events"]:
        for k in ("lat", "lon", "bearing_deg"):
            del e[k]
        e.update(radar_id=0, usable=False, reason=reason, method="", period_s=0)


def twin(b, offset, at=RADARS[1]):
    """Another radar on code 1 that turns alike, so many degrees ahead."""
    if b.get("beams"):
        b["beams"].append({**b["beams"][0], "radar_id": 9, "lat": at[0], "lon": at[1], "offset_deg": offset})


def test_a_burst_the_worker_named_no_radar_for_teaches_the_one_in_whose_beam_it_was(monkeypatch):
    named = learnt_from(monkeypatch, lambda b: None)
    assert {row[0] for row in named} == set(RADARS)
    assert learnt_from(monkeypatch, unnamed) == named
    assert learnt_from(monkeypatch, lambda b: (unnamed(b), twin(b, 90.0))) == named


def test_a_burst_two_radars_may_have_asked_for_teaches_neither(monkeypatch):
    for offset in (0.0, 5.0):                # both in beam, and the other's close by
        rows = learnt_from(monkeypatch, lambda b: (unnamed(b), twin(b, offset)))
        assert {row[0] for row in rows} == {2, 3}


def test_a_burst_in_no_beam_or_of_no_listed_radar_teaches_nothing(monkeypatch):
    def turned(b):
        unnamed(b)
        for beam in b.get("beams", ()):
            beam["offset_deg"] = 20.0
    assert learnt_from(monkeypatch, turned) == []
    assert learnt_from(monkeypatch, lambda b: unnamed(b, "unlisted")) == []


def test_an_aircraft_held_back_reaches_no_radar_and_teaches_no_sequence(monkeypatch):
    locator, taught = AircraftLocator(Aircraft(), RX), []
    monkeypatch.setattr(aircraft_locator, "HOLD_ONE_IN", 2)
    monkeypatch.setattr(locator.core.pulses, "learn", taught.extend)
    sent = []
    for i, b in enumerate(batches(40)):
        locator.core.store.ingest_batch(b)
        if i % 4 == 1:
            sent.append(locator.add_positions(positions(START + i / 2 * 1e6)))
            locator.core.learn()
    (held,) = locator.core.held
    (other,) = set(SKY) - {HIDDEN, held}
    assert {ac["icao"] for ac in sent[-1]} == {f"{other:06X}"}
    assert taught and locator.core.position(held, locator.core.newest_us - 5e6)
    sites = {(row[0], round(row[3])) for row in taught}
    assert len(sites) == len(taught)  # each pulse from one aircraft: the two hear the same ones
    locator.cycle()
    assert not locator.checks()  # not until the radars have forgotten it
    monkeypatch.setattr("radar.aircraft_locator.time.monotonic", lambda at=time.monotonic(): at + SETTLE_S)
    locator.cycle()
    (check,) = locator.checks()
    assert check["icao"] == f"{held:06X}"


def reply_place(core, off=0.0, error_km=4.0):
    lat, lon = SKY[HIDDEN]
    return Fix("rough", us=core.newest_us - 20e6, lat=lat + off, lon=lon, east_m_s=0.0, north_m_s=0.0, error_km=error_km,
               minor_km=2.0, major_deg=0.0, bearing_radars=5, basis="clusters", spread=np.diag([4.0, 16.0, 0.01, 0.01]))


def answers(locator, icao, seconds=30):
    """Individual replies up to now, as the decoder hands them over."""
    newest = locator.core.newest_us
    locator._aircraft.individual_replies = aircraft_locator.deque(
        (int((newest - s * 1e6) * 12), icao) for s in range(seconds, -1, -1))


def combined_place(monkeypatch, core, asked=None, **place):
    """The combined fit answers this, by its own rule: less error than the place there is."""
    def answer(key, until, height, times, beams, *measured):
        over = measured[-1] if measured else None
        if asked is not None:
            asked.append((key, measured))
        fix = reply_place(core, **place)
        return fix if over is None or fix.error_km < over else None
    monkeypatch.setattr(core.combined, "place", answer)


def test_the_combined_fit_never_touches_a_good_place(locator, monkeypatch):
    core, asked = locator.core, []
    combined_place(monkeypatch, core, asked)
    assert core.locate(HIDDEN, HEIGHT).basis == "measured" and not asked
    quiet(locator, 45)
    carried = core.locate(HIDDEN, HEIGHT)
    assert asked and carried.basis == ("carried" if carried.error_km <= 4.0 else "clusters")
    combined_place(monkeypatch, core, error_km=1e-6)
    assert core.locate(HIDDEN, HEIGHT).basis == "clusters"
    assert core.locate(HIDDEN, HEIGHT, use_combined=False).basis == "carried"


def test_after_a_combined_fit_that_found_nothing_the_next_cycle_leaves_it_out(locator, monkeypatch):
    core, asked, found = locator.core, [], None
    monkeypatch.setattr(core.combined, "place", lambda key, *_: asked.append(key) or found)
    monkeypatch.setattr(aircraft_locator, "solve", lambda *_: Fix("none", "no_measurement"))

    def tried(icao=HIDDEN):
        before = len(asked)
        core.locate(icao, HEIGHT, use_past=False)
        return len(asked) > before

    assert tried() and tried()               # the same moment, to compare two ways
    found = reply_place(core)
    assert tried()
    found = None
    core._newest_us += 5e6
    assert tried()                           # the last one at that moment did find it
    steps = []
    for _ in range(4):
        core._newest_us += 5e6
        core.prune()
        steps.append(tried())
    assert steps == [False, True, False, True]
    core._newest_us += 5e6
    assert tried(0xABCDEF) and not tried()   # each aircraft for itself
    core._newest_us += 12e6
    assert tried()                           # it waited for its turn meanwhile
    found = reply_place(core)
    core._newest_us += 10e6
    assert tried()
    core._newest_us += 5e6
    assert tried()                           # one that is found is followed every cycle
    found = None
    core._newest_us += 5e6
    assert tried()
    core._newest_us -= 60e6                  # the receiver's clock started again
    assert tried()


def test_what_a_combined_fit_did_not_find_is_forgotten_with_the_evidence(locator, monkeypatch):
    core, newest = locator.core, locator.core.newest_us
    monkeypatch.setattr(core.combined, "place", lambda *_: None)
    monkeypatch.setattr(aircraft_locator, "solve", lambda *_: Fix("none", "no_measurement"))
    core.locate(HIDDEN, HEIGHT)
    assert core._nothing
    core.clear()
    assert not core._nothing

    def cleared_meanwhile(*_):
        core.clear()
    core._newest_us = newest
    monkeypatch.setattr(core.combined, "place", cleared_meanwhile)
    with pytest.raises(aircraft_locator.EvidenceCleared):
        core.locate(HIDDEN, HEIGHT)
    assert not core._nothing                 # nothing of the time before holds back the first fit after it

    core._newest_us = newest
    monkeypatch.setattr(core.combined, "place", lambda *_: None)
    core.locate(HIDDEN, HEIGHT)
    core._newest_us += 8e6
    core.prune()
    assert not core._nothing


def test_the_combined_fit_never_touches_a_doubted_place(locator, monkeypatch):
    """It would come from the same measurements, and say less error than is known of them."""
    core, asked = locator.core, []
    combined_place(monkeypatch, core, asked, error_km=1e-6)
    monkeypatch.setattr(aircraft_locator, "solve", lambda *a: replace(far_place(core), doubted=True))
    assert core.locate(HIDDEN, HEIGHT).doubted and not asked


def test_nothing_is_built_on_a_combined_place(locator, monkeypatch):
    core = locator.core
    core._bursts.clear()
    combined_place(monkeypatch, core)
    assert core.locate(HIDDEN, HEIGHT).basis == "clusters"
    assert core.followed() == [] or not core._past[HIDDEN]
    monkeypatch.setattr(core.combined, "place", lambda *a: None)
    assert core.locate(HIDDEN, HEIGHT).lat is None


def test_the_combined_fit_gets_only_a_track_from_before_its_measurements(locator, monkeypatch):
    core, asked = locator.core, []
    assert core.locate(HIDDEN, HEIGHT).grade == "good"
    combined_place(monkeypatch, core, asked)
    quiet(locator, 10)
    monkeypatch.setattr("radar.aircraft_locator.solve", lambda *_: Fix("none", "no_measurement"))
    core.locate(HIDDEN, HEIGHT)
    assert asked[-1][1][-2] is None          # that place shares measurements with these
    quiet(locator, 30)
    core.locate(HIDDEN, HEIGHT)
    earlier = asked[-1][1][-2]
    assert earlier.confirmed and earlier.us <= core.newest_us - 35e6
    core.locate(HIDDEN, HEIGHT, use_past=False)
    assert asked[-1][1][-2] is None


def test_a_radar_that_moved_is_left_out_of_reply_times(locator, monkeypatch):
    core, seen = locator.core, []
    monkeypatch.setattr(core.combined, "place", lambda key, until, height, times, beams, *_: seen.append({b.radar_id for b in beams}))
    core.by_replies(HIDDEN, HEIGHT)
    monkeypatch.setattr(core.store, "moved", lambda: {next(iter(RADARS)): core.newest_us - 10e6})
    core.by_replies(HIDDEN, HEIGHT)
    assert seen[0] == set(RADARS) and seen[1] == set(RADARS) - {next(iter(RADARS))}


def test_late_in_a_cycle_only_the_usual_fit_is_made(locator, monkeypatch):
    asked = []
    monkeypatch.setattr(locator.core, "locate", lambda icao, height, use_combined=True: asked.append(use_combined) or Fix("none"))
    locator.cycle()
    monkeypatch.setattr(aircraft_locator, "COMBINE_S", 0.0)
    locator.cycle()
    assert [a for a in asked if a is False] and asked[0] is True


def test_an_aircraft_that_only_answers_questions_is_tried(locator, minutes, monkeypatch):
    core = locator.core
    core._bursts.pop(HIDDEN)
    locator.cycle()
    assert [r["reason"] for r in locator.aircraft()] == ["not_answering"]
    answers(locator, HIDDEN)
    monkeypatch.setattr(core.combined, "place", lambda *a: reply_place(core))
    locator.cycle()
    (row,) = locator.aircraft()
    assert row["place"]["basis"] == "clusters" and row["bursts"] == 0 and len(locator._aircraft.individual_replies) == 0
    minutes[0] += 60
    locator.cycle()
    assert [r["reason"] for r in saved(locator) if r["source"] == "none"] == ["clusters"]


def test_one_with_adsb_that_only_answers_questions_is_no_check(locator):
    other = next(i for i in SKY if i != HIDDEN)
    for icao in SKY:
        if icao != HIDDEN:
            locator.core._bursts.pop(icao)
    answers(locator, other)
    locator.cycle()
    assert locator.status()["self_check"]["tried"] == 0 and [r["icao"] for r in locator.aircraft()] == ["401ABC"]


def test_checks_by_reply_times_are_kept_apart(locator, monkeypatch):
    core = locator.core
    monkeypatch.setattr(core.combined, "place", lambda key, *a: replace(reply_place(core), lat=SKY[key[1]][0] + 0.02, lon=SKY[key[1]][1]))
    monkeypatch.setattr(core, "questioned", lambda: [i for i in SKY if i != HIDDEN])
    locator.cycle()
    status = locator.status()
    assert status["self_check"]["tried"] == status["cluster_check"]["tried"] == 1
    assert status["self_check"]["good"]["p90_km"] is None or status["self_check"]["good"]["n"] == 1
    assert status["cluster_check"]["rough"]["median_km"] is None or status["cluster_check"]["rough"]["n"] == 1
    rows = {r["source"]: r for r in saved(locator)}
    assert rows["adsb"]["error_km"] < 0.1 and rows["clusters"]["error_km"] == pytest.approx(2.2, abs=0.1)


def test_replies_from_another_clock_are_not_taken(locator):
    newest = locator.core.newest_us
    locator.core.add_replies([(newest - 3600e6, 1)] * 5 + [(newest - 1e6, 2)] * 5 + [(newest + 3600e6, 3)] * 5)
    assert locator.core.questioned() == [2]
    locator.core.clear()
    locator.core.add_replies([(newest, 2)] * 5)  # nothing heard yet to go by
    assert locator.core.questioned() == []


def test_replies_are_collected_only_while_it_runs(locator):
    locator.start()
    assert locator._aircraft.individual_replies.maxlen == aircraft_locator.REPLIES_WAITING
    locator.stop()
    assert locator._aircraft.individual_replies is None


class Places:
    """Stands for PlaceBlocks: keeps what it is given."""

    def __init__(self, fails=False):
        self.rows, self.fails, self.turns = [], fails, 0

    def add(self, replies, sequences):
        self.rows += replies
        if self.fails:
            raise ValueError("no")

    def solve_next(self):
        self.turns += 1

    def take(self, save):
        save(self.rows)


def test_radar_places_are_learnt_from_aircraft_that_teach(locator):
    places = locator.core.radar_places = Places()
    locator.core.held = frozenset({0x402000})
    locator.cycle()
    assert {r[4] for r in places.rows} == {0x403000} and places.turns
    for radar_id, code, site, sent, icao, place, us, turn_s in places.rows:
        assert site == RADARS[radar_id]
        assert place[:2] == pytest.approx(SKY[icao]) and turn_s == 4.0 and code == radar_id
        assert us - sent == pytest.approx(path_km(RADARS[radar_id], SKY[icao]) / C_KM_PER_US, abs=0.5)
    saved = []
    locator.save_radar_places(saved.extend)
    assert saved


class Pairs:
    def __init__(self, fails=False):
        self.rows, self.fails, self.worked, self.stopped = [], fails, 0, 0

    def add(self, replies):
        self.rows += replies
        if self.fails:
            raise ValueError("not this either")

    def work(self, seconds):
        self.worked += 1

    def stop(self):
        self.stopped += 1

    def take(self, save):
        save(self.rows)


def test_pairs_come_from_every_burst_of_aircraft_that_teach_sorted_or_not(locator):
    core = locator.core
    pairs = core.pair_places = Pairs()
    bursts = [e for own in core._bursts.values() for e in own]
    core._unpaired = [{**e, "usable": False} for e in bursts]
    core.held = frozenset({0x402000})
    locator.cycle()
    assert pairs.worked == 1 and {r[1] for r in pairs.rows} == {0x403000}
    us, icao, lat, lon, height, code = pairs.rows[0]
    assert (lat, lon) == pytest.approx(SKY[icao]) and code in RADARS and [r[0] for r in pairs.rows] == sorted(r[0] for r in pairs.rows)
    saved = []
    locator.save_pair_places(saved.extend)
    assert saved == pairs.rows
    before = pairs.stopped
    core.clear()
    core.learn()
    core.learn()
    assert pairs.stopped == before + 1 and not core._unpaired


def test_nothing_is_kept_for_pairs_when_they_are_off(locator):
    locator.cycle()
    assert locator.core.pair_places is None and not locator.core._unpaired


def test_faults_of_both_are_told_once_each(locator, caplog):
    locator.core.radar_places, locator.core.pair_places = Places(fails=True), Pairs(fails=True)
    for _ in range(3):
        locator.cycle()
    assert any(row["place"] for row in locator.aircraft())
    assert sum("Radar places" in r.message for r in caplog.records) == 2


def test_the_time_of_a_cycle_has_the_radar_places_in_it(locator):
    places = locator.core.radar_places = Places()
    places.solve_next = lambda: time.sleep(0.05)
    locator.cycle()
    cycle = locator.status()["cycle"]
    assert cycle["whole_ms"] >= cycle["ms"] + 49


def test_a_fault_with_radar_places_stops_no_aircraft_and_is_told_once(locator, caplog):
    locator.core.radar_places = Places(fails=True)
    locator.cycle()
    locator.cycle()
    assert any(row["place"] for row in locator.aircraft())
    assert sum("Radar places" in r.message for r in caplog.records) == 1


@pytest.fixture
def silence(locator, monkeypatch):
    """Both clocks go on while the worker sends nothing."""
    wall, passed = 1e9, [0.0]
    began = locator.core.store._latest_at
    locator.core.store._clock = lambda: began + passed[0]
    monkeypatch.setattr("radar.aircraft_locator.time.time", lambda: wall + passed[0])
    return passed


def test_a_silent_worker_gives_no_new_places(locator, silence):
    locator.cycle()
    (row,), checks = locator.aircraft(), locator.status()["self_check"]["tried"]
    for silence[0] in (5.0, 60.0):
        locator.cycle()
    (later,) = locator.aircraft()
    assert [p["ts"] for p in later["trail"]] == [p["ts"] for p in row["trail"]]
    assert later["place"]["ts"] == pytest.approx(row["place"]["ts"]), "not made to look newer"
    assert locator.status()["self_check"]["tried"] <= checks + 1
    silence[0] = 130.0
    locator.cycle()
    assert locator.status()["state"] == "waiting" and not locator.core.followed() and not locator.core.store.beams()


def test_a_place_from_before_a_restart_is_not_kept(locator, monkeypatch):
    real = aircraft_locator.solve

    def restarted(*a):
        locator.core.store.reconnect()
        return real(*a)
    monkeypatch.setattr(aircraft_locator, "solve", restarted)
    locator.cycle()
    assert [r["reason"] for r in locator.aircraft()] == ["waiting_turn"] and locator.core.followed() == [] and locator.checks() == []


def test_a_code_without_radars_any_more_says_nothing(locator, monkeypatch):
    asked = []
    monkeypatch.setattr(aircraft_locator, "solve", lambda b, p, radars, rx, height, hints=(): asked.append((b, p, hints)) or Fix("none"))
    core = locator.core
    for reason in ("waiting", "unlisted"):
        for event in core._bursts[HIDDEN]:
            event.update(reason=reason, usable=False)
        core._paths.clear()
        core.locate(HIDDEN, HEIGHT)
    (_, paths, hints), after = asked
    assert paths and hints and after == ([], [], [])


def test_an_aircraft_with_replies_only_leaves_nothing_behind(locator):
    core = locator.core
    core.locate(0xABCDEF, HEIGHT)
    assert 0xABCDEF not in core._paths
    core.locate(HIDDEN, HEIGHT)
    assert HIDDEN in core._paths


def test_aircraft_held_back_stay_so_while_the_evidence_is_cleared(locator):
    positions = [{"icao": f"{i:06X}"} for i in (1, 2, 3)]
    locator._held._since = {2: 0.0}
    locator.core.clear()
    assert [p["icao"] for p in locator.add_positions(positions)] == ["000001", "000003"]


def test_checks_waiting_for_mlat_are_kept_when_it_stops(locator):
    locator._unmatched.append(({"known": None}, {"source": "mlat"}))
    locator.stop()
    assert [r["source"] for r in saved(locator)] == ["mlat"]


def test_adsb_sent_before_mlat_took_over_counts_even_if_never_seen_here(locator, monkeypatch):
    live = locator._aircraft.get_aircraft_live
    say = dict(pos_source="mlat", mlat=True, pos_confident=True, last_pos_age=2.0, adsb_age_s=25.0, adsb_sent_s=25.0)
    monkeypatch.setattr(locator._aircraft, "get_aircraft_live", lambda icao: {**live(icao), **say})
    locator.cycle()
    assert locator.aircraft() == [] and locator.status()["cycle"]["targets"] == 0
    locator.watched = frozenset([HIDDEN])
    locator.cycle()
    assert locator.aircraft() == []          # its own position is still shown
    say.update(adsb_age_s=61.0, adsb_sent_s=61.0)
    locator.cycle()
    assert [r["why"] for r in locator.aircraft()] == ["mlat"]


def test_a_listed_aircraft_gone_quiet_leaves_once_it_sends_adsb(locator, monkeypatch):
    locator.cycle()
    del locator.core._bursts[HIDDEN]
    locator.core._past.clear()
    locator.cycle()                          # nothing new, but it stays a while
    assert len(locator.aircraft()) == 1 and locator.status()["cycle"]["targets"] == 0
    live = locator._aircraft.get_aircraft_live
    monkeypatch.setattr(locator._aircraft, "get_aircraft_live", lambda icao: {
        **live(icao), "pos_source": "adsb", "pos_confident": True, "last_pos_age": 1.0})
    locator.cycle()
    assert locator.aircraft() == []


def test_one_aircraft_that_fails_stops_no_other_work(locator, monkeypatch, caplog):
    real = locator.core.locate

    def locate(icao, *a, **k):
        if icao == HIDDEN:
            raise KeyError(1)
        return real(icao, *a, **k)
    monkeypatch.setattr(locator.core, "locate", locate)
    locator.cycle()
    assert locator.checks() and locator.status()["cycle"]["checked"] == 1 and "401ABC" in caplog.text


def test_a_place_by_a_clock_since_restarted_is_not_dated(locator):
    fix = locator.core.locate(HIDDEN, HEIGHT)
    assert locator._place(fix)
    for newest in (1e6, fix.us + 1e9):
        locator.core._newest_us = newest
        assert locator._place(fix) is None


def test_lines_of_an_aircraft_at_zero_feet_are_drawn_there(locator, monkeypatch):
    locator.cycle()
    row, heights = locator._rows[HIDDEN], []
    real = aircraft_locator.path_outline
    monkeypatch.setattr(aircraft_locator, "path_outline", lambda *a: heights.append(a[3]) or real(*a))
    row["fix"] = replace(row["fix"], height_km=None)
    for row["altitude_ft"] in (0, None):
        locator.detail(HIDDEN)
    assert set(heights) == {0.0, 20000 * 0.3048e-3} and heights[0] == 0


def test_contacts_for_the_map_are_worked_out_only_while_asked_and_never_stop_the_locator(locator, monkeypatch):
    core = locator.core
    locator.cycle()
    assert core.contacts._since is None
    assert core.contacts.ask().listened_s is None
    locator.cycle()
    assert core.contacts.ask().listened_s == 0
    assert set(core.contacts._rows) == {i for i in SKY if i != HIDDEN}      # those held back too
    assert set(core.contacts._columns) == set(RADARS)
    core.add_replies([(core.newest_us, HIDDEN), (core.newest_us + 1e9, HIDDEN)])
    assert core.contacts._replies == [(core.newest_us, HIDDEN)]
    monkeypatch.setattr(core.contacts, "work", lambda *a: 1 / 0)
    locator.cycle()
    assert locator.status()["cycle"]["solved"] == 1
    core.clear()
    assert core.contacts.ask().listened_s is None


@pytest.mark.parametrize("slow", [False, True])
def test_sequences_are_studied_after_the_aircraft_however_long_those_took(locator, monkeypatch, slow):
    done, clock, locate, study = [], [0.0], locator.core.locate, locator.core.pulses.study

    def placed(*args, **kw):
        done.append("placed")
        clock[0] += 2 * aircraft_locator.BUDGET_S if slow else 0
        return locate(*args, **kw)
    monkeypatch.setattr("radar.aircraft_locator.time.perf_counter", lambda: clock[0])
    monkeypatch.setattr(locator.core, "locate", placed)
    monkeypatch.setattr(locator.core.pulses, "study", lambda: (done.append("studied"), study()))
    locator.cycle()
    assert "placed" in done and done.index("studied") == len(done) - 1 and done.count("studied") == 1

"""Path lengths and the position solver, on a made-up sky with exact answers."""
import math
from dataclasses import replace

import numpy as np
import pytest

from radar.aircraft_ranging import (BEAM_AGE_US, BEAM_TRUST_US, C_KM_PER_US, STRAY_US, Path, PositionLog,
                                    ReplyLog, arrivals, azimuth, beam_at, ecef, path_lengths, slowed, slowed_point)
from radar.aircraft_solver import Bearing, Earlier, Hint, Radar, _swayed, borne_out, carry, follow, solve, solve_with
from radar.localise_observations import Beam

RX = (51.5, 0.2)
RADARS = {1: Radar(52.4, 0.6), 2: Radar(51.0, -1.5), 3: Radar(50.6, 2.4)}
HEIGHT = 9.0
RX_XYZ = ecef(*RX, 0.05)


def path_km(radar, lat, lon, height=HEIGHT):
    p = ecef(lat, lon, height)
    return math.dist(p, ecef(radar.lat, radar.lon, 0.05)) + math.dist(p, RX_XYZ)


def bearing(radar, lat, lon):
    return float(azimuth(radar.lat, radar.lon, lat, lon))


def apart_km(fix, lat, lon):
    return math.dist(ecef(fix.lat, fix.lon, 0), ecef(lat, lon, 0))


def moving(us, lat=51.9, lon=-0.9, east=0.2, north=-0.1):
    """Where it is at us, for a place at 30 s and km/s."""
    dt = (us - 30e6) / 1e6
    return lat + north * dt / 111.195, lon + east * dt / (111.195 * math.cos(math.radians(lat)))


def sky(turns=6, ids=(1, 2, 3), paths=True, bearing_error=0.0):
    b, p = [], []
    for i in ids:
        for k in range(turns):
            us = 30e6 - k * 4e6 - i * 1e5
            at = moving(us)
            deg = bearing(RADARS[i], *at) + bearing_error
            b.append(Bearing(us, i, deg))
            if paths:
                p.append(Path(us, i, path_km(RADARS[i], *at), deg, 1))
    return b, p


def test_moving_aircraft_is_placed_with_its_velocity():
    b, p = sky()
    fix = solve(b, p, RADARS, RX, HEIGHT)
    assert fix.grade == "good" and fix.range_radars == 3
    assert apart_km(fix, *moving(fix.us)) < 0.2
    assert fix.east_m_s == pytest.approx(200, abs=25) and fix.north_m_s == pytest.approx(-100, abs=25)
    assert all(row["agrees"] for row in fix.evidence)


def test_one_radar_with_range_is_enough():
    b, p = sky(ids=(1,), bearing_error=0.5)
    fix = solve(b, p, RADARS, RX, HEIGHT)
    assert fix.grade == "rough" and fix.range_radars == 1
    # Half a degree across the beam at this range is about a km; along it the range holds.
    assert apart_km(fix, *moving(fix.us)) < 3 * fix.error_km
    assert fix.error_km < 5
    # Its bearing alone gives a direction only.
    alone = solve(b, [], RADARS, RX, HEIGHT)
    assert (alone.grade, alone.reason, alone.lat) == ("direction", "one_radar", None)


@pytest.mark.parametrize("apart_km_", [0.0, 1.0])
def test_radars_on_one_airfield_are_one_place(apart_km_):
    """Two ids for what one radar measured make it no surer."""
    b, p = sky(ids=(1,), bearing_error=0.5)
    one = solve(b, p, RADARS, RX, HEIGHT)
    radars = {**RADARS, 9: Radar(RADARS[1].lat + apart_km_ / 111.195, RADARS[1].lon)}
    split = [[replace(m, radar_id=9) if k % 2 else m for k, m in enumerate(kind)] for kind in (b, p)]
    two = solve(*split, radars, RX, HEIGHT)
    assert two.grade == one.grade == "rough" and two.error_km > 0.95 * one.error_km
    assert two.range_radars == 2, "both are still named as what it rests on"


def test_bearings_alone_still_cross_but_are_never_good():
    b, _ = sky(paths=False)
    fix = solve(b, [], RADARS, RX)
    assert fix.grade == "rough" and fix.range_radars == 0
    assert apart_km(fix, *moving(fix.us)) < fix.error_km < 5


def test_a_wrong_radars_measurements_lose_their_weight():
    b, p = sky()
    b[0] = Bearing(b[0].us, 1, b[0].deg + 120)
    p[1] = Path(p[1].us, 1, p[1].km + 90, p[1].beam_deg, 1)
    fix = solve(b, p, RADARS, RX, HEIGHT)
    assert fix.grade == "good" and apart_km(fix, *moving(fix.us)) < 0.3
    assert sum(not row["agrees"] for row in fix.evidence) == 2


def test_one_turn_or_a_range_from_elsewhere_is_no_place():
    b, p = sky(turns=1, ids=(1,))
    assert solve(b, p, RADARS, RX, HEIGHT).reason == "too_few_turns"
    # Radar 2's range holds on its ellipse, but radar 2 was not pointing there.
    b, p = sky(turns=2, ids=(1, 2))
    b = [Bearing(x.us, x.radar_id, x.deg + (60 if x.radar_id == 2 else 0)) for x in b]
    fix = solve(b, p, RADARS, RX, HEIGHT)
    assert (fix.lat, fix.reason) == (None, "measurements_disagree")


def test_bearing_picks_between_the_places_two_ellipses_share():
    b, p = sky(ids=(1, 2))
    fix = solve(b, p, RADARS, RX, HEIGHT)
    assert apart_km(fix, *moving(fix.us)) < 0.5


def test_height_is_found_when_not_reported():
    b, p = sky()
    fix = solve(b, p, RADARS, RX, None)
    assert not fix.height_reported
    assert apart_km(fix, *moving(fix.us)) < 1.5
    assert solve(b, p, RADARS, RX, HEIGHT).height_reported


# Radars 11-16 each share a code with one of 21-26, which point somewhere else.
SHARED = {11: Radar(52.4, 0.6), 12: Radar(51.0, -1.5), 13: Radar(50.6, 2.4), 14: Radar(53.2, -2.5), 15: Radar(51.4, 1.6),
          16: Radar(50.4, -3.0), 21: Radar(49.0, 2.0), 22: Radar(54.0, 0.0), 23: Radar(52.0, 4.5), 24: Radar(50.0, 0.5),
          25: Radar(53.5, 2.5), 26: Radar(48.8, -1.0)}


def hints(ids, turns=2):
    out = []
    for i in ids:
        for k in range(turns):
            us = 30e6 - k * 8e6 - i * 1e5
            out.append(Hint(us, ((i, bearing(SHARED[i], *moving(us)) + (1 if k else -1)), (i + 10, (i * 67 + k * 131) % 360))))
    return out


def test_bursts_of_unknown_radars_make_a_place_only_when_enough_radars_agree():
    fix = solve([], [], SHARED, RX, HEIGHT, hints(range(11, 17)))
    assert fix.grade == "rough" and fix.bearing_radars >= 5
    assert apart_km(fix, *moving(fix.us)) < fix.error_km < 12
    assert {e["radar_id"] for e in fix.evidence if e["agrees"]} <= set(range(11, 17))
    few = solve([], [], SHARED, RX, HEIGHT, hints((11, 12, 13), turns=4))
    assert (few.grade, few.lat) == ("none", None)


def test_bursts_of_unknown_radars_refine_a_rough_place_and_leave_a_good_one():
    radars = {**RADARS, **SHARED}
    b, p = sky(ids=(1,), bearing_error=1.0)
    rough = solve(b, p, radars, RX, HEIGHT)
    better = solve(b, p, radars, RX, HEIGHT, hints(range(12, 17)))
    assert better.error_km < rough.error_km
    assert apart_km(better, *moving(better.us)) < apart_km(rough, *moving(rough.us))
    b, p = sky()
    good = solve(b, p, radars, RX, HEIGHT)
    assert good.grade == "good" and solve(b, p, radars, RX, HEIGHT, hints(range(12, 17))) == good


def test_bursts_pointing_nowhere_near_change_nothing():
    b, p = sky(ids=(1,))
    stray = [Hint(30e6 - k * 1e6, ((21, (k * 97 + 40) % 360),)) for k in range(8)]
    with_stray, without = solve(b, p, {**RADARS, **SHARED}, RX, HEIGHT, stray), solve(b, p, RADARS, RX, HEIGHT)
    assert apart_km(with_stray, without.lat, without.lon) < 3
    assert solve([], [], SHARED, RX, HEIGHT, stray).lat is None


def test_nothing_or_nonsense_gives_a_reason():
    assert solve([], [], RADARS, RX).reason == "no_measurement"
    assert solve([Bearing(0, 99, 10)], [], RADARS, RX).reason == "no_measurement"
    rng = np.random.default_rng(1)
    b = [Bearing(30e6 - i * 1e6, 1 + i % 3, float(rng.uniform(0, 360))) for i in range(15)]
    fix = solve(b, [], RADARS, RX)
    assert fix.lat is None and fix.reason


def test_only_the_latest_window_counts():
    b, p = sky(turns=2)
    old = [Bearing(-60e6, 2, 10.0)]
    assert len(solve(b + old, p, RADARS, RX, HEIGHT).evidence) == len(b) + len(p)


def mistimed(km, k=2):
    """Two turns of two radars, one of the four ranges km too long: a partner's reply was timed wrongly."""
    b, p = sky(turns=2, ids=(1, 3))
    p[k] = replace(p[k], km=p[k].km + km)
    return solve(b, p, RADARS, RX, HEIGHT)


def test_an_impossible_speed_is_no_place():
    fix = mistimed(2, k=0)  # agrees best at far over any airliner's speed
    assert (fix.grade, fix.reason, fix.lat, fix.east_m_s) == ("direction", "too_fast", None, None)


def test_the_error_grows_when_one_turn_decides_the_answer():
    """At this speed it could be right, so only what one turn does to the answer shows that it is not."""
    sure, unsure = mistimed(0), mistimed(1)
    off = math.hypot(unsure.east_m_s - 200, unsure.north_m_s + 100) / 1000
    assert off > 0.2 and unsure.error_km > 1.2 * sure.error_km
    minute = [carry(Earlier.of(f, True), f.us + 60e6) for f in (sure, unsure)]
    truth = moving(unsure.us + 60e6)
    assert minute[0].error_km < 10 and (minute[1] is None or apart_km(minute[1], *truth) < 1.5 * minute[1].error_km)


def test_many_turns_that_agree_keep_their_small_error():
    b, p = sky()
    assert solve(b, p, RADARS, RX, HEIGHT).error_km < 0.3


def test_what_one_turn_does_is_worked_out_as_if_solved_without_it():
    rng = np.random.default_rng(1)
    slope, miss, turn = rng.normal(size=(12, 3)), rng.normal(size=12) * 1e-3, np.repeat([-1, 0, 1, 2], 3)
    miss -= slope @ np.linalg.lstsq(slope, miss, rcond=None)[0]   # as at a fit's answer
    for k, moved in enumerate(_swayed(slope, miss, turn)):
        kept = turn != k
        assert moved == pytest.approx(np.linalg.lstsq(slope[kept], -miss[kept], rcond=None)[0], rel=1e-3)


def later(us, ids=(2,), paths=False):
    """One turn of each radar, long after sky()."""
    b, p = [], []
    for i in ids:
        at, t = moving(us - i * 1e5), us - i * 1e5
        b.append(Bearing(t, i, bearing(RADARS[i], *at)))
        if paths:
            p.append(Path(t, i, path_km(RADARS[i], *at), b[-1].deg, 1))
    return b, p


def test_with_an_earlier_place_one_radar_turn_is_enough():
    earlier = Earlier.of(solve(*sky(), RADARS, RX, HEIGHT), True)
    b, p = later(90e6)
    assert solve(b, p, RADARS, RX, HEIGHT).lat is None
    fix = follow(b, p, RADARS, RX, earlier, HEIGHT)
    alone = carry(earlier, fix.us)
    assert fix.basis == "followed" and apart_km(fix, *moving(fix.us)) < min(1.5, fix.error_km)
    assert fix.minor_km < alone.minor_km


def test_follow_uses_nothing_from_before_the_earlier_place():
    b, p = sky()
    earlier = Earlier.of(solve(b, p, RADARS, RX, HEIGHT), True)
    assert follow(b, p, RADARS, RX, earlier, HEIGHT).reason == "no_measurement"


def test_measurements_beat_an_earlier_place_that_is_wrong():
    b, p = sky(ids=(1, 2))
    wrong = Earlier(-10e6, 52.6, 1.4, 0.0, 0.0, np.diag([0.1, 0.1, 1e-3, 1e-3]), True)
    fix = follow(b, p, RADARS, RX, wrong, HEIGHT)
    assert fix.lat is None or apart_km(fix, *moving(fix.us)) < 1
    assert not wrong.agrees(solve(b, p, RADARS, RX, HEIGHT))


def test_a_low_aircraft_is_not_placed_where_it_could_not_be_heard():
    b, p = [], []
    for turn in range(4):
        for i in RADARS:
            at = moving(-turn * 4e6 - i * 1e5, 52.6, -2.6)  # about 230 km from the receiver
            b.append(Bearing(-turn * 4e6 - i * 1e5, i, bearing(RADARS[i], *at)))
            p.append(Path(b[-1].us, i, path_km(RADARS[i], *at, height=0.67), b[-1].deg, 1))
    fix = solve(b, p, RADARS, RX, 0.67)
    assert (fix.lat, fix.reason) == (None, "out_of_range")
    # Without a height it may be high enough.
    assert solve(b, p, RADARS, RX).lat is not None


def test_a_carried_place_is_less_sure_the_longer_it_is_carried():
    earlier = Earlier.of(solve(*sky(), RADARS, RX, HEIGHT), True)
    fixes = [carry(earlier, earlier.us + s * 1e6) for s in (10, 30, 60, 120)]
    errors = [f.error_km for f in fixes]
    assert errors == sorted(errors) and errors[0] < 1 < errors[-1]
    assert all(f.grade == "rough" and f.basis == "carried" and f.range_radars == 0 for f in fixes)
    assert fixes[2].carried_s == 60 and apart_km(fixes[2], *moving(fixes[2].us)) < errors[2]
    assert carry(earlier, earlier.us + 600e6) is None


def beam(radar_id, at_us=0.0, deg=0.0, code=7, period=4.0):
    """A radar pointing at deg at at_us."""
    r = RADARS[radar_id]
    return Beam(at_us, radar_id, code, r.lat, r.lon, True, period, at_us, deg, 0.4, 3.0)


def pulse(radar_id, sent_us, *aircraft):
    """The replies of aircraft (icao, lat, lon) to one pulse."""
    return [dict(icao=icao, code=7, gaps_us=[],
                 first_us=sent_us + 128 + path_km(RADARS[radar_id], lat, lon) * slowed(HEIGHT) / C_KM_PER_US)
            for icao, lat, lon in aircraft]


def ranging(beams, events, places):
    replies, positions = ReplyLog(), PositionLog()
    for e in events:
        replies.add(e)
    for icao, lat, lon in places:
        for us in (0, 2e6, 4e6):
            positions.add(icao, us, lat, lon, HEIGHT)
    return lambda event: path_lengths(event, replies, beams, positions, RX_XYZ, HEIGHT)


def test_air_slows_a_signal_less_the_higher_it_goes():
    assert slowed(0) == pytest.approx(1 + 315e-6, abs=1e-6)
    # 315 ppm falling to 1/e in 7.35 km, averaged up to 11 km in small steps
    assert slowed(11) - 1 == pytest.approx(315e-6 * np.exp(-np.linspace(0, 11, 100001) / 7.35).mean(), rel=1e-4)
    assert slowed(np.array([1.0, 11.0])).shape == (2,)
    for height in (-0.2, 0.0, 3.3, 11.0):
        assert slowed_point(height) == pytest.approx(slowed(height), rel=1e-15)


PARTNER = (100, 51.8, -0.2)
TARGET = (200, 51.2, -0.9)


def test_replies_to_one_pulse_give_the_path_length():
    deg = bearing(RADARS[1], *PARTNER[1:])
    events = pulse(1, 1e6, PARTNER, TARGET)
    measure = ranging({1: [beam(1, 1e6, deg)]}, events, [PARTNER, TARGET])
    (path,) = measure(events[1])
    assert path.radar_id == 1 and path.km == pytest.approx(path_km(RADARS[1], *TARGET[1:]), abs=1e-3)
    assert path.beam_deg == pytest.approx(deg % 360, abs=0.5)
    # The aircraft's own position is never used.
    assert ranging({1: [beam(1, 1e6, deg)]}, events, [TARGET])(events[1]) == []


def test_partner_must_be_in_the_beam_and_known_at_the_time():
    deg = bearing(RADARS[1], *PARTNER[1:])
    events = pulse(1, 1e6, PARTNER, TARGET)
    assert ranging({1: [beam(1, 1e6, deg + 10)]}, events, [PARTNER])(events[1]) == []
    assert ranging({1: [beam(1, 30e6, deg)]}, events, [PARTNER])(events[1]) == []
    assert ranging({1: [beam(1, 1e6, deg, code=8)]}, events, [PARTNER])(events[1]) == []
    assert ranging({1: [beam(1, 1e6, deg)]}, events, [])(events[1]) == []
    late = pulse(1, 5e6, PARTNER, TARGET)  # after its last report
    assert ranging({1: [beam(1, 5e6, deg)]}, late, [PARTNER])(late[1]) == []


def test_a_pulse_that_fits_two_radars_is_dropped():
    events = pulse(1, 1e6, PARTNER, TARGET)
    both = {i: [beam(i, 1e6, bearing(RADARS[i], *PARTNER[1:]))] for i in (1, 2)}
    assert ranging(both, events, [PARTNER])(events[1]) == []


def test_later_replies_of_a_burst_are_paired_too():
    deg = bearing(RADARS[1], *PARTNER[1:])
    events = pulse(1, 1e6, PARTNER, TARGET)
    first = dict(events[1], first_us=events[1]["first_us"] - 9830.0, gaps_us=[9830.0])
    paths = ranging({1: [beam(1, 1e6, deg)]}, [events[0], first], [PARTNER])(first)
    assert [round(p.km, 2) for p in paths] == [round(path_km(RADARS[1], *TARGET[1:]), 2)]


def test_a_reply_far_from_the_rest_of_its_burst_is_left_out():
    far = STRAY_US + 1
    assert arrivals(dict(first_us=5.0, gaps_us=[])) == [5.0], "one alone has nothing to be far from"
    assert arrivals(dict(first_us=5.0)) == [5.0] and arrivals(dict(gaps_us=[])) == []
    assert arrivals(dict(first_us=10.0, gaps_us=[far, far])) == [10.0, 10.0 + far, 10.0 + 2 * far], "none is the odd one"
    assert arrivals(dict(first_us=10.0, gaps_us=[5000.0, far])) == [10.0, 5010.0]
    assert arrivals(dict(first_us=10.0, gaps_us=[far, 5000.0])) == [10.0 + far, 5010.0 + far]
    assert arrivals(dict(first_us=10.0, gaps_us=[5000.0, far, 5000.0])) == [10.0, 5010.0, 5010.0 + far, 10010.0 + far]


def test_a_partner_that_heard_another_pulse_does_not_count():
    # Three heard this pulse, one the radar's next, 2.2 ms later: 330 km less by that one.
    deg = bearing(RADARS[1], *PARTNER[1:])
    others = [(100 + i, PARTNER[1] + i * 1e-3, PARTNER[2]) for i in range(3)]
    events = pulse(1, 1e6, *others, TARGET) + pulse(1, 1e6 + 1000, (110, *PARTNER[1:]))
    (path,) = ranging({1: [beam(1, 1e6, deg)]}, events, [*others, (110, *PARTNER[1:])])(events[3])
    assert path.partners == 3 and path.km == pytest.approx(path_km(RADARS[1], *TARGET[1:]), abs=0.01)


def test_a_path_to_where_nothing_can_be_heard_is_refused():
    deg = bearing(RADARS[1], *PARTNER[1:])
    for late_us, n in ((0, 1), (2200, 0)):  # 660 km further: beyond the horizon of the radar and the receiver
        events = pulse(1, 1e6, PARTNER) + pulse(1, 1e6 + late_us, TARGET)
        assert len(ranging({1: [beam(1, 1e6, deg)]}, events, [PARTNER])(events[1])) == n


@pytest.mark.parametrize("radar, rx, target, partner, height, turn_deg", [
    ((51.0, 0.0), (54.0, 0.0), (52.5, 0.0), (52.48, 0.0), 1.0, 2.0),  # between radar and receiver, a degree is many km
    ((51.0, 0.0), (49.5, 0.0), (48.7, 0.0), (48.72, 0.0), 0.6, 0.0),  # a radar on a mountain, 256 km off
    ((51.5, 0.2), (51.5, 0.2), (52.0, 0.2), (52.02, 0.2), 1.0, 2.0),  # a radar where the receiver is
])
def test_a_path_that_can_be_is_kept(radar, rx, target, partner, height, turn_deg):
    rx_xyz, site = ecef(*rx, 0.05), ecef(*radar, 0.05)
    away = lambda at: sum(math.dist(ecef(*at, height), x) for x in (site, rx_xyz))
    first = [1e6 + away(at) * slowed(height) / C_KM_PER_US for at in (partner, target)]
    deg = float(azimuth(*radar, *partner)) + turn_deg
    report = replace(beam(1, first[0], deg), lat=radar[0], lon=radar[1])
    replies, positions = ReplyLog(), PositionLog()
    replies.add(dict(icao=5, code=7, first_us=first[0]))
    for us in (0, 2e6):
        positions.add(5, us, *partner, height)
    (path,) = path_lengths(dict(icao=6, code=7, first_us=first[1]), replies, {1: [report]}, positions, rx_xyz, height)
    assert path.km == pytest.approx(away(target), abs=0.01)


def test_a_path_longer_than_both_can_hear_is_refused_in_a_wide_beam():
    # One edge of the beam suits the receiver and the other the radar, but no place suits both.
    rx, site, partner, low = ecef(53.7, 0, 0.05), ecef(51, 0, 0.05), (52, 0.6, HEIGHT), 0.15
    report = replace(beam(1, 1e6, 21), lat=51, lon=0)
    replies, positions = ReplyLog(), PositionLog()
    replies.add(dict(icao=5, code=7, first_us=1e6))
    for us in (0, 2e6):
        positions.add(5, us, *partner)
    theirs = (math.dist(ecef(*partner), site) + math.dist(ecef(*partner), rx)) * slowed(HEIGHT)
    for km, n in ((340, 1), (370, 0)):       # at most 351 km together
        event = dict(icao=6, code=7, first_us=1e6 + (km * slowed(low) - theirs) / C_KM_PER_US)
        assert len(path_lengths(event, replies, {1: [report]}, positions, rx, low)) == n


def test_logs_keep_order_and_forget():
    log = PositionLog()
    for us, lat in ((4e6, 52.0), (0, 50.0), (2e6, 51.0), (2e6, 99.0), (20e6, 53.0)):
        log.add(5, us, lat, 179.9 if lat < 51 else -179.9, 10)
    assert log.at(5, 1e6)[0] == pytest.approx(50.5) and abs(log.at(5, 1e6)[1]) == pytest.approx(180)
    assert log.at(5, 2e6)[0] == 51.0
    assert log.at(5, 10e6) is None and log.at(5, -1) is None and log.at(5, 21e6) is None
    log.prune(30e6)
    assert len(log) == 0
    replies = ReplyLog()
    replies.add(dict(icao=1, code=7, first_us=10.0, gaps_us=[5000.0]))
    replies.add(dict(icao=2, code=7, first_us=20.0, gaps_us=[]))
    replies.add(dict(icao=3, code=7, gaps_us=[]))
    assert [i for _, i, _ in replies.near(7, 15.0)] == [1, 2] and replies.near(8, 15.0) == []
    replies.prune(100.0)
    assert [i for _, i, _ in replies.near(7, 5000.0)] == [1]


def test_beam_report_in_force():
    reports = [beam(1, 10e6), beam(1, 12e6)]
    assert beam_at(reports, 11e6).at_us == 10e6 and beam_at(reports, 13e6).at_us == 12e6
    assert beam_at(reports, 9e6).at_us == 10e6
    assert beam_at(reports, 40e6) is None and beam_at([], 1) is None


def test_a_beam_that_nothing_confirms_is_not_used():
    # The worker goes on sending a beam for half an hour after the last burst that agreed with it.
    events = pulse(1, 1e6, PARTNER, TARGET)
    for agreed_us, used in ((None, True), (1e6 - BEAM_TRUST_US + 1e6, True), (1e6 - BEAM_TRUST_US - 1e6, False)):
        report = replace(beam(1, 1e6, bearing(RADARS[1], *PARTNER[1:])), agreed_us=agreed_us)
        assert (beam_at([report], 1e6) is report) == used
        assert len(ranging({1: [report]}, events, [PARTNER])(events[1])) == used


def test_a_reply_just_past_the_last_beam_report_has_no_path():
    # The partner's reply is the last the beam still covers; the aircraft's comes 50 us later.
    end = BEAM_AGE_US
    at = (51.9, -0.9)
    beams = {2: [beam(2, deg=bearing(RADARS[2], *at) - 360 * end / 4e6)]}
    replies, positions = ReplyLog(), PositionLog()
    replies.add({"code": 7, "icao": 5, "first_us": end - 10})
    for us in (end - 1e6, end + 1e6):
        positions.add(5, us, *at, HEIGHT)
    for us, n in ((end - 5, 1), (end + 40, 0)):
        event = {"code": 7, "icao": 1, "first_us": us}
        assert len(path_lengths(event, replies, beams, positions, RX_XYZ, HEIGHT)) == n


def test_a_burst_known_to_answer_one_radar_is_not_measured_from_another():
    events = pulse(1, 1e6, PARTNER, TARGET)
    beams = {i: [beam(i, 1e6, bearing(RADARS[i], *PARTNER[1:]) + (0 if i == 2 else 90))] for i in (1, 2)}
    (path,) = ranging(beams, events, [PARTNER])(events[1])
    assert path.radar_id == 2, "nothing says which radar was answered, and only 2 points there"
    mine, theirs = (dict(usable=True, radar_id=i) for i in (1, 2))
    assert ranging(beams, events, [PARTNER])({**events[1], **mine}) == []
    assert len(ranging(beams, events, [PARTNER])({**events[1], **theirs})) == 1
    assert ranging(beams, [{**events[0], **mine}, events[1]], [PARTNER])(events[1]) == []


def guessed(paths, off_km=0.0, turn_deg=0.0):
    return [replace(p, km=p.km + off_km, beam_deg=p.beam_deg + turn_deg, guess=True) for p in paths]


def test_guessed_path_lengths_make_a_rough_place_better():
    b, _ = sky(bearing_error=1.0)
    fix = solve(b, [], RADARS, RX, HEIGHT)
    assert fix.grade == "rough"
    better = solve_with(guessed(sky()[1]), fix, b, [], RADARS, RX, HEIGHT)
    assert better.range_radars == 3 and better.error_km < fix.error_km
    assert apart_km(better, *moving(better.us)) < min(0.5, apart_km(fix, *moving(fix.us)))


def test_guesses_make_no_place_good_that_a_start_near_it_leads_away_from():
    radars, rx, b, p = {1: Radar(53.2, 0.0), 2: Radar(50.8, 0.0), 3: Radar(52.0, -1.0)}, (52.15, 0.0), [], []
    here = ecef(52.0, 0.08, HEIGHT)
    for s in (10, 14, 18):
        for i in (1, 2):
            r, us = radars[i], s * 1e6 + i * 1e5
            b.append(Bearing(us, i, bearing(r, 52.0, -0.025 if s == 18 else 0.025)))
            km = math.dist(here, ecef(r.lat, r.lon, 0.05)) + math.dist(here, ecef(*rx, 0.05))
            p.append(Path(us - 2e6, i, km, bearing(r, 52.0, -0.02 if i == 1 else 0.02), 1, guess=True))
        b.append(Bearing(s * 1e6, 3, bearing(radars[3], 52.0, 0.0)))
    fix = solve(b, [], radars, rx, HEIGHT)
    assert len(borne_out(p, fix, radars, rx, HEIGHT)) == 6 and solve(b, p, radars, rx, HEIGHT).reason == "two_places_fit"
    assert solve_with(p, fix, b, [], radars, rx, HEIGHT) is fix


def test_a_rough_place_is_kept_where_guesses_fit_two():
    radars, rx, b, p = {1: Radar(54.5, 0.0), 2: Radar(49.5, 0.0), 3: Radar(52.0, -1.0)}, (52.15, 0.0), [], []
    here = ecef(52.0, -0.12, HEIGHT)
    km = math.dist(here, ecef(49.5, 0.0, 0.05)) + math.dist(here, ecef(*rx, 0.05))
    for s in (10, 14, 18):
        for i, lon in enumerate((0.01, -0.06 if s == 18 else 0.06, 0.0), 1):
            us, deg = s * 1e6 + i * 1e5, bearing(radars[i], 52.0, lon)
            b.append(Bearing(us, i, deg))
            if i == 2:
                p.append(Path(us, i, km, deg, 0, guess=True))
    fix = solve(b, [], radars, rx, HEIGHT)
    assert solve(b, p, radars, rx, HEIGHT).reason == "two_places_fit"
    assert solve_with(p, fix, b, [], radars, rx, HEIGHT) is fix


def test_a_hint_makes_no_place_good_where_another_fits_as_well():
    radars = {1: Radar(54.5, 0.0), 2: Radar(49.5, 0.0), 3: Radar(52.0, -1.0), 4: Radar(54.0, 0.0)}
    rx, here, b, p = (52.15, 0.0), ecef(52.0, 0.095, HEIGHT), [], []
    for s in (10, 14, 18):
        for i in (1, 2):
            r, us = radars[i], s * 1e6 + i * 1e5
            b.append(Bearing(us, i, bearing(r, 52.0, -0.025 if s == 18 else 0.025)))
            km = math.dist(here, ecef(r.lat, r.lon, 0.05)) + math.dist(here, ecef(*rx, 0.05))
            p.append(Path(us - 2e6, i, km, bearing(r, 52.0, -0.08 if i == 1 else 0.08), 0, guess=True))
        b.append(Bearing(s * 1e6, 3, bearing(radars[3], 52.0, 0.0)))
    b.append(Bearing(24e6, 3, bearing(radars[3], 52.0, 0.0)))
    hints = [Hint(24.1e6, ((4, bearing(radars[4], 52.0, 0.02)),))]
    fix = solve(b, [], radars, rx, HEIGHT, hints)
    assert len(borne_out(p, fix, radars, rx, HEIGHT)) == 6
    assert solve_with(p, fix, b, [], radars, rx, HEIGHT, hints).grade == "rough"


def test_a_hint_newer_than_the_rest_still_counts_with_guesses():
    b, p = sky(turns=2, ids=(1, 2))
    at = moving(31e6)
    hints = [Hint(31e6, ((3, bearing(RADARS[3], *at)),))]
    fix = solve(b, [], RADARS, RX, HEIGHT, hints)
    better = solve_with(guessed([x for x in p if x.radar_id == 1]), fix, b, [], RADARS, RX, HEIGHT, hints)
    assert fix.us == better.us == 31e6 and better.bearing_radars == 3


@pytest.mark.parametrize("off_km, turn_deg", [(150.0, 0.0), (0.0, 40.0)])
def test_a_guess_that_does_not_fit_changes_nothing(off_km, turn_deg):
    b, p = sky()
    fix = solve(b, [], RADARS, RX, HEIGHT)
    wrong = guessed(p, off_km, turn_deg)
    assert fix.lat is not None and borne_out(wrong, fix, RADARS, RX, HEIGHT) == []
    assert solve_with(wrong, fix, b, [], RADARS, RX, HEIGHT) is fix


def test_guesses_never_touch_a_good_place():
    b, p = sky()
    fix = solve(b, p, RADARS, RX, HEIGHT)
    assert fix.grade == "good"
    assert solve_with(guessed(p), fix, b, p, RADARS, RX, HEIGHT) is fix


@pytest.mark.parametrize("seed", range(20))
def test_the_fit_ends_where_scipy_finds_nothing_better(seed):
    """Distances from places round a moving aircraft, a tenth of them far off."""
    from scipy.optimize import least_squares
    from radar.aircraft_solver import ROBUST, _fit
    chance = np.random.default_rng(seed)
    n = 30
    sites, t = chance.uniform(-150, 150, (n, 2)), chance.uniform(-30, 0, n)
    true = np.array([*chance.uniform(-4, 4, 2), *chance.uniform(-0.2, 0.2, 2)])

    def km(x):
        return np.hypot(x[0] + x[2] * t - sites[:, 0], x[1] + x[3] * t - sites[:, 1])
    true_x = np.append(true, 0.0)
    measured = km(true) + chance.normal(0, 0.1, n) + np.where(np.arange(n) % 10 == 0, 8.0, 0.0)

    def misses(x):
        """Columns of tries, as _solve gives them."""
        known = np.stack([x[2] / 0.3, x[3] / 0.3, x[4]], -1).reshape(*x.shape[1:-1], 3)
        return np.concatenate([(km(x) - measured) / 0.1, known], -1)
    ours = _fit(misses)
    on, anew = (least_squares(lambda x: misses(x[:, None]), start, loss="cauchy", f_scale=ROBUST, xtol=1e-12, ftol=1e-12,
                              max_nfev=500) for start in (ours.x, np.zeros(5)))
    assert ours.cost <= min(on.cost, anew.cost) + 1e-3   # from the same start scipy ends worse on two of these
    assert np.hypot(*(ours.x - on.x)[:2]) < 0.005 and np.hypot(*(ours.x - true_x)[:2]) < 0.3
    spread, theirs = np.linalg.inv(ours.curvature()), np.linalg.inv(on.jac.T @ on.jac)
    assert np.allclose(np.sqrt(np.diag(spread)), np.sqrt(np.diag(theirs)), rtol=0.05)


def test_a_fit_of_nonsense_is_no_place():
    from radar.aircraft_solver import _fit
    assert not math.isfinite(_fit(lambda x: np.full((6, 8), np.nan)).cost)


def test_a_fit_that_creeps_on_is_let_finish():
    """One range 1.5 km too long. Stopped after 30 looks, this was 0.9 km off and called good."""
    angles = {1: [-65.17898, -60.85004, -62.51050, -59.78370, -57.88928, -55.99881],
              2: [31.70095, 32.62230, 31.68573, 32.94628, 31.20305, 32.64218]}
    lengths = {1: [158.04214, 156.68859, 156.67169, 156.82419, 156.91235, None],
               2: [None, 323.56670, 325.08003, 326.52502, None, 329.52208]}
    b, p = [], []
    for i in angles:
        for k, (deg, km) in enumerate(zip(angles[i], lengths[i])):
            us = (30 - 4 * k - 0.5 * (i - 1)) * 1e6
            b.append(Bearing(us, i, deg))
            if km is not None:
                p.append(Path(us, i, km, deg, 2))
    fix = solve(b, p, RADARS, RX, 10.10571)
    assert fix.grade == "good" and apart_km(fix, 52.5473058, 0.0951445) < 0.2


def test_a_fit_that_never_settles_is_no_place(monkeypatch):
    monkeypatch.setattr("radar.aircraft_solver.LOOKS", 3)
    b, p = sky()
    assert solve(b, p, RADARS, RX, HEIGHT).reason == "no_convergence"


def test_measurements_that_say_nothing_about_north_are_no_error():
    radars = {i: Radar(49 + .2 * i, 0.) for i in range(5)} | {5: Radar(50., -1.)}
    pointing = [Hint(i * 1e6, ((i, 0.),)) for i in range(1, 5)] + [Hint(6e6, ((5, 90.), (0, 0.)))]
    assert solve([], [], radars, (50., 0.), hints=pointing).lat is None


def test_two_radars_at_one_place_do_not_cross():
    from radar.aircraft_solver import Radar, _crossing
    assert _crossing(Radar(52.0, 1.0), 1.0, Radar(52.0, 1.0), 21.0) is None
    assert _crossing(Radar(52.0, 1.0), 1.0, Radar(52.0, 2.0), 330.0) == pytest.approx((53.0078, 1.0292), abs=1e-3)

"""Places from the times of individual replies, for made-up radars and an aircraft they ask."""
import math

import numpy as np
import pytest

from radar.aircraft_clusters import CLEAR_LEAD, FEWEST, KEEP_US, LATE_DEG, LEAD, ReplyClusters, _each_radar
from radar.aircraft_ranging import azimuth, ecef
from radar.localise_observations import Beam

RX = (51.5, 0.2)
START, UNTIL = 1e9, 1e9 + 30e6
#        place, seconds per turn
RADARS = [((52.4, 0.6), 4.0), ((51.0, -1.5), 5.02), ((50.6, 2.4), 6.01), ((52.1, -0.4), 4.51), ((51.2, 1.4), 7.98),
          ((53.0, -0.9), 5.51)]
PLACE, HEIGHT = (51.9, -0.6), 3.0


def beams(radars=RADARS, turned=lambda i: 0.0):
    return {i: [Beam(UNTIL, i, i, *place, True, period, START - 7e6 * i, 40.0 * i + turned(i), 0.3, 3.0)]
            for i, (place, period) in enumerate(radars, 1)}


def passes(place, start=START, until=UNTIL, asking=None, radars=RADARS, motion=(0.0, 0.0)):
    """When each radar's beam is on the aircraft: a pair of replies each time."""
    out = []
    for i, (b,) in beams(radars).items():
        if asking and i not in asking:
            continue
        us = start
        while us < until:
            s = (us - (START + UNTIL) / 2) / 1e6
            at = place[0] + motion[0] * s, place[1] + motion[1] * s
            to_go = (float(azimuth(b.lat, b.lon, *at)) - LATE_DEG - b.azimuth(us)) % 360
            us += to_go / 360 * b.period_s * 1e6
            if us < until:
                out += [us - 4e3, us + 4e3]
            us += 0.5 * b.period_s * 1e6
    return sorted(out)


def heard(times, icao=1):
    clusters = ReplyClusters(RX)
    clusters.add([(us, icao) for us in times])
    return clusters


def km(fix, place):
    return math.dist(ecef(fix.lat, fix.lon, 0), ecef(*place, 0))


def test_an_aircraft_is_found_by_when_it_answers():
    fix = heard(passes(PLACE)).place(1, UNTIL, beams(), HEIGHT)
    assert km(fix, PLACE) < 1 and fix.grade == "rough" and fix.basis == "clusters"
    assert fix.bearing_radars == len(RADARS) and fix.range_radars == 0
    assert fix.us == START + 15e6 and km(fix, PLACE) < fix.error_km
    assert {e["radar_id"] for e in fix.evidence} == set(range(1, 7))
    assert np.median([abs(e["miss"]) for e in fix.evidence]) < 0.1  # more where two beams passed at the same time


def test_other_questions_in_between_do_not_hide_it():
    noise = np.random.default_rng(2).uniform(START, UNTIL, 12).tolist()
    fix = heard(sorted(passes(PLACE, asking={1, 2, 3, 4, 6}) + noise)).place(1, UNTIL, beams(), HEIGHT)
    assert km(fix, PLACE) < 2


def test_movement_is_part_of_the_place():
    fix = heard(passes(PLACE, motion=(0.001, 0.0015))).place(1, UNTIL, beams(), HEIGHT)
    assert km(fix, PLACE) < 1.5 and fix.north_m_s > 40 and fix.east_m_s > 40


def test_beams_that_point_elsewhere_give_no_place():
    turned = np.random.default_rng(1).uniform(20, 340, 7)
    clusters = heard(passes(PLACE))
    assert clusters.place(1, UNTIL, beams(turned=lambda i: turned[i]), HEIGHT) is None


def test_too_few_replies_or_no_beams_give_no_place():
    assert heard(passes(PLACE)[:FEWEST - 1]).place(1, UNTIL, beams(), HEIGHT) is None
    clusters = heard(passes(PLACE))
    assert clusters.place(1, UNTIL, {}, HEIGHT) is None and clusters.place(2, UNTIL, beams(), HEIGHT) is None
    old = {i: [Beam(UNTIL - 60e6, *(getattr(b, f) for f in b.__slots__[1:]))] for i, (b,) in beams().items()}
    assert clusters.place(1, UNTIL, old, HEIGHT) is None


def test_a_low_aircraft_is_not_put_beyond_its_horizon():
    far = (53.6, -1.4)
    assert km(heard(passes(far)).place(1, UNTIL, beams(), 9.0), far) < 3
    fix = heard(passes(far)).place(1, UNTIL, beams(), 0.3)
    assert fix is None or km(fix, RX) < 4.12 * math.sqrt(300) + 45


def test_a_radar_listed_on_two_codes_has_one_vote():
    twice = beams([*RADARS, RADARS[0]])
    b = twice[1][0]
    twice[7] = [Beam(b.at_us, 7, 7, b.lat, b.lon, True, b.period_s, b.epoch_us, b.offset_deg, 0.3, 3.0)]
    assert len(ReplyClusters(RX)._pointing(twice, UNTIL)) == len(RADARS)
    other = {**beams(), 7: [Beam(UNTIL, 7, 7, *RADARS[0][0], True, 9.7, START, 0.0, 0.3, 3.0)]}  # another on that site
    assert len(ReplyClusters(RX)._pointing(other, UNTIL)) == len(RADARS) + 1


def test_a_small_lead_needs_an_earlier_place_that_agrees(monkeypatch):
    monkeypatch.setattr("radar.aircraft_clusters.CLEAR_LEAD", 1e9)
    clusters = heard(passes(PLACE, until=UNTIL + 35e6))
    assert clusters.place(1, UNTIL, beams(), HEIGHT) is None      # nothing earlier
    assert clusters.place(1, UNTIL + 5e6, beams(), HEIGHT) is None  # shares replies with it
    assert km(clusters.place(1, UNTIL + 31e6, {i: [Beam(UNTIL + 31e6, *(getattr(b, f) for f in b.__slots__[1:]))]
                                             for i, (b,) in beams().items()}, HEIGHT), PLACE) < 1
    clusters._tried[1].clear()
    clusters._tried[1].append((START + 15e6, (300.0, 0.0)))
    assert clusters.place(1, UNTIL + 31e6, beams(), HEIGHT) is None  # the earlier one was somewhere else


def test_a_radar_scores_where_replies_come_on_each_turn():
    radars = [b for (b,) in beams().values()]
    times = np.array(passes(PLACE, asking={1})[::2]) + 4e3
    parts = _each_radar(times, radars, START, UNTIL)
    towards = round(float(azimuth(*RADARS[0][0], *PLACE)) % 360)
    assert parts.shape == (6, 360) and parts[0].argmax() in range(towards - 2, towards + 3) and parts[0].max() > 3
    assert parts[0][(towards + 180) % 360] < 0 and LEAD < CLEAR_LEAD


def test_old_replies_go_and_clearing_forgets_everything():
    clusters = heard(passes(PLACE))
    clusters.place(1, UNTIL, beams(), HEIGHT)
    assert clusters.heard(START) == [1] and clusters.heard(UNTIL) == []
    clusters.prune(UNTIL + KEEP_US)
    assert clusters.heard(START) == [] and clusters._times == {} and clusters._tried
    clusters.prune(UNTIL + KEEP_US + 130e6)
    assert clusters._tried == {}
    clusters.add([(START, 1)] * FEWEST)
    clusters.clear()
    assert clusters.heard(START) == []


@pytest.mark.parametrize("height", [None, 3.0])
def test_the_height_may_be_unknown(height):
    assert km(heard(passes(PLACE)).place(1, UNTIL, beams(), height), PLACE) < 1

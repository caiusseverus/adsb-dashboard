"""Places from everything known at once, for made-up radars and an aircraft they ask."""
import math

import numpy as np
import pytest

from radar import aircraft_combined, combined_native
from radar.aircraft_clusters import FEWEST, KEEP_US, LATE_DEG, Asking, ReplyClusters, one_per_radar
from radar.aircraft_combined import CLEAR_LEAD, LEAD, CombinedFit
from radar.aircraft_ranging import Path, azimuth, ecef
from radar.aircraft_solver import KM_PER_DEG, Bearing, Earlier, Hint, Radar, solve
from radar.localise_observations import Beam

RX = (51.5, 0.2)
START, UNTIL = 1e9, 1e9 + 30e6
#        place, seconds per turn
RADARS = [((52.4, 0.6), 4.0), ((51.0, -1.5), 5.02), ((50.6, 2.4), 6.01), ((52.1, -0.4), 4.51), ((51.2, 1.4), 7.98),
          ((53.0, -0.9), 5.51)]
PLACE, HEIGHT = (51.9, -0.6), 3.0


@pytest.fixture(autouse=True, params=["native", "python"])
def library(request, monkeypatch):
    """Everything here holds for both: the map in C, and the Python it must equal."""
    if request.param == "python":
        monkeypatch.setattr(combined_native, "available", False)
    elif not combined_native.available:
        pytest.skip("libdecode.so unavailable or older")
    return request.param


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


class Heard:
    """Replies, and the fit that looks for who sent them."""

    def __init__(self, times, icao=1):
        self.replies, self.fit = ReplyClusters(), CombinedFit(RX)
        self.replies.add([(us, icao) for us in times])

    def place(self, icao, until, beams, height, *measured):
        times = self.replies.between(icao, until - 30e6, until)
        return self.fit.place(icao, until, height, times, one_per_radar(beams, until), *measured)


def heard(times, icao=1):
    return Heard(times, icao)


def km(fix, place):
    return math.dist(ecef(fix.lat, fix.lon, 0), ecef(*place, 0))


def test_a_place_by_replies_alone_is_stated_less_sure(monkeypatch):
    stated = heard(passes(PLACE)).place(1, UNTIL, beams(), HEIGHT).error_km
    monkeypatch.setattr(aircraft_combined, "ALONE", 1.0)
    assert stated == pytest.approx(1.4 * heard(passes(PLACE)).place(1, UNTIL, beams(), HEIGHT).error_km)


def test_an_aircraft_is_found_by_when_it_answers():
    fix = heard(passes(PLACE)).place(1, UNTIL, beams(), HEIGHT)
    assert km(fix, PLACE) < 1 and fix.grade == "rough" and fix.basis == "clusters"
    assert fix.bearing_radars == len(RADARS) and fix.range_radars == 0
    assert fix.reply_radars == len(RADARS) and not fix.tracked
    assert fix.us == UNTIL and km(fix, PLACE) < fix.error_km
    assert {e["radar_id"] for e in fix.evidence} == set(range(1, 7))
    assert np.median([abs(e["miss"]) for e in fix.evidence]) < 0.1  # more where two beams passed at the same time


def test_other_questions_in_between_do_not_hide_it():
    noise = np.random.default_rng(2).uniform(START, UNTIL, 12).tolist()
    fix = heard(sorted(passes(PLACE, asking={1, 2, 3, 4, 6}) + noise)).place(1, UNTIL, beams(), HEIGHT)
    assert km(fix, PLACE) < 2


def test_movement_is_part_of_the_place():
    fix = heard(passes(PLACE, motion=(0.001, 0.0015))).place(1, UNTIL, beams(), HEIGHT)
    assert km(fix, (PLACE[0] + 0.015, PLACE[1] + 0.0225)) < fix.error_km and fix.east_m_s > 10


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
    assert len(one_per_radar(twice, UNTIL)) == len(RADARS)
    other = {**beams(), 7: [Beam(UNTIL, 7, 7, *RADARS[0][0], True, 9.7, START, 0.0, 0.3, 3.0)]}  # another on that site
    assert len(one_per_radar(other, UNTIL)) == len(RADARS) + 1


def test_a_small_lead_needs_an_earlier_place_that_agrees(monkeypatch):
    monkeypatch.setattr("radar.aircraft_combined.CLEAR_LEAD", 1e9)
    clusters = heard(passes(PLACE, until=UNTIL + 35e6))
    assert clusters.place(1, UNTIL, beams(), HEIGHT) is None      # nothing earlier
    assert clusters.place(1, UNTIL + 5e6, beams(), HEIGHT) is None  # shares replies with it
    assert km(clusters.place(1, UNTIL + 31e6, {i: [Beam(UNTIL + 31e6, *(getattr(b, f) for f in b.__slots__[1:]))]
                                             for i, (b,) in beams().items()}, HEIGHT), PLACE) < 1
    clusters.fit._tried[1].clear()
    clusters.fit._tried[1].append((START + 15e6, (300.0, 0.0), START + 29e6))
    assert clusters.place(1, UNTIL + 31e6, beams(), HEIGHT) is None  # the earlier one was somewhere else


def test_a_radar_scores_where_replies_come_on_each_turn():
    radars = [b for (b,) in beams().values()]
    times = np.array(passes(PLACE, asking={1})[::2]) + 4e3
    parts = Asking(times, radars, START, UNTIL).alone
    towards = round(float(azimuth(*RADARS[0][0], *PLACE)) % 360)
    assert parts.shape == (6, 360) and parts[0].argmax() in range(towards - 2, towards + 3) and parts[0].max() > 3
    assert parts[0][(towards + 180) % 360] < 0 and LEAD < CLEAR_LEAD


# Four radars that turn alike, as around San Francisco: what one of them asked fits all the others somewhere.
ALIKE = [(place, period) for (place, _), period in zip(RADARS, (4.617, 4.616, 4.6163, 4.622))]


def test_what_one_radar_asked_is_no_place_for_radars_that_turn_alike():
    for i in range(1, 5):
        assert heard(passes(PLACE, asking={i}, radars=ALIKE)).place(1, UNTIL, beams(ALIKE), HEIGHT) is None


def test_two_radars_are_not_enough_but_more_are():
    for radars in (ALIKE, RADARS):
        assert heard(passes(PLACE, asking={1, 4}, radars=radars)).place(1, UNTIL, beams(radars), HEIGHT) is None
    fix = heard(passes(PLACE, asking={1, 2, 3, 4}, radars=ALIKE)).place(1, UNTIL, beams(ALIKE), HEIGHT)
    assert km(fix, PLACE) < 2 and fix.reply_radars == 4


def test_a_cluster_counts_for_one_radar_only():
    radars = [b for (b,) in beams(ALIKE).values()]
    asking = Asking(np.array(passes(PLACE, asking={1}, radars=ALIKE)[::2]) + 4e3, radars, START, UNTIL)
    best = asking.alone.argmax(1)[:, None]    # where each radar fits best: all by the same clusters
    assert (asking.alone.max(1) > 3).all()
    scores = asking.together(best, np.ones((4, 1), bool))[0][:, 0]
    assert (scores > 3).sum() == 1 and scores.max() == asking.alone.max()
    far = asking.together(best, np.array([[False], [True], [False], [False]]))[0][:, 0]  # out of reach: it takes none
    assert far[1] == asking.alone[1].max() and far[[0, 2, 3]].tolist() == [0, 0, 0]


def test_a_cluster_fits_over_the_whole_width_of_the_beam():
    radar = [beams()[1][0]]
    for off in np.arange(0, 1, 0.1):
        alone = Asking(np.array([START + (100 + off) / 360 * 4e6 + i * 4e6 for i in range(7)]), radar, START, UNTIL).alone[0]
        fits = np.flatnonzero(alone > 0)
        pointed = float(radar[0].azimuth(START + (100 + off) / 360 * 4e6)) + LATE_DEG
        assert fits.tolist() == [d for d in range(360) if abs(d - pointed % 360) <= 1.75]


def test_no_place_scores_more_than_with_each_radar_alone():
    radars = [b for (b,) in beams().values()]
    asking = Asking(np.random.default_rng(3).uniform(START, UNTIL, 40), radars, START, UNTIL)
    degrees = np.random.default_rng(4).integers(0, 360, (6, 500))
    alone = asking.alone[np.arange(6)[:, None], degrees]
    assert (asking.together(degrees, np.ones(degrees.shape, bool))[0] <= alone + 1e-9).all()


def test_two_clusters_of_one_turn_are_one_hit():
    slow = [Beam(UNTIL, 1, 1, 52.4, 0.6, True, 10.0, START, 0.0, 0.3, 3.0)]
    def best(*seconds):
        return Asking(START + np.array(seconds) * 1e6, slow, START, UNTIL).alone.max()
    assert best(0.96, 1.04, 11) == pytest.approx(best(1, 11, 11.0001))  # equally many clusters, two of three turns
    assert best(0.96, 1.04, 11) < best(1, 11, 21) - 3


def test_a_turn_heard_at_the_edge_of_the_time_does_not_hide_a_missed_one():
    slow = [Beam(UNTIL, 1, 1, 52.4, 0.6, True, 10.0, START, 0.0, 0.3, 3.0)]
    # Towards 359 degrees the beam is there at 9.97, 19.97 and 29.97 s, and was just before the start.
    missed = Asking(START + np.array([0.0, 9.96, 19.96]) * 1e6, slow, START, UNTIL).alone[0, 359]
    assert missed < Asking(START + np.array([9.96, 19.96, 29.96]) * 1e6, slow, START, UNTIL).alone[0, 359] - 1


def test_the_fit_uses_each_cluster_once():
    radars = [(RADARS[0][0], 4.0), (RADARS[1][0], 5.0), (RADARS[2][0], 6.0), (RADARS[3][0], 4.5)]
    placed = 0
    for north in np.arange(-0.6, 0.6, 0.2):
        for east in np.arange(-1.2, 1.2, 0.3):
            fix = heard(passes((RX[0] + north, RX[1] + east), radars=radars)).place(1, UNTIL, beams(radars), HEIGHT)
            if fix:
                placed += 1
                used = [e["us"] for e in fix.evidence]
                assert len(used) == len(set(used))
    assert placed > 10


@pytest.mark.parametrize("off, enough", [(0, True), (4, False)])
def test_three_radars_must_agree_with_the_place_itself(off, enough):
    asked = []
    for (b,) in list(beams(turned=lambda i: off * (i == 3)).values())[:3]:
        true = beams()[b.radar_id][0]
        turn = (float(azimuth(b.lat, b.lon, *PLACE)) - LATE_DEG - true.azimuth(START)) % 360 / 360
        asked.append((b, START + (turn + np.arange(4)) * b.period_s * 1e6))
    fit = CombinedFit(RX)
    fix, _ = fit._refine(*fit._xy(*PLACE), UNTIL, asked, (), (), (), {}, None, HEIGHT, False)
    assert (fix is not None) == enough and (not enough or fix.reply_radars == 3)


def test_old_replies_go_and_clearing_forgets_everything():
    all_ = heard(passes(PLACE))
    all_.place(1, UNTIL, beams(), HEIGHT)
    replies, fit = all_.replies, all_.fit
    assert replies.heard(START) == [1] and replies.heard(UNTIL) == []
    replies.prune(UNTIL + KEEP_US)
    fit.prune(UNTIL + KEEP_US)
    assert replies.heard(START) == [] and replies._times == {} and fit._tried
    fit.prune(UNTIL + KEEP_US + 130e6)
    assert fit._tried == {}
    replies.add([(START, 1)] * FEWEST)
    replies.clear()
    all_.place(1, UNTIL, beams(), HEIGHT)
    fit.clear()
    assert replies.heard(START) == [] and fit._tried == {}


@pytest.mark.parametrize("height", [None, 3.0])
def test_the_height_may_be_unknown(height):
    assert km(heard(passes(PLACE)).place(1, UNTIL, beams(), height), PLACE) < 1


# -- with measurements

SITES = {i: Radar(*place, True, period) for i, (place, period) in enumerate(RADARS, 1)}


def towards(i, place=PLACE):
    return float(azimuth(*RADARS[i - 1][0], *place)) % 360


def bearing(i, s, place=PLACE, off=0.0):
    return Bearing(START + s * 1e6, i, towards(i, place) + off)


def hint(ids, s, place=PLACE, elsewhere=77.0):
    """A burst one of the ids sent, the first; the others pointed somewhere else."""
    return Hint(START + s * 1e6, tuple((i, towards(i, place) if n == 0 else elsewhere) for n, i in enumerate(ids)))


def path(i, s, place=PLACE, off=0.0, height=HEIGHT):
    here = ecef(*place, height)
    km_ = math.dist(here, ecef(*RADARS[i - 1][0], 0.05)) + math.dist(here, ecef(*RX, 0.05))
    return Path(START + s * 1e6, i, km_ + off, towards(i, place), 1)


def track(place=PLACE, s=-20, confirmed=True, km_off=1.0):
    return Earlier(START + s * 1e6, *place, 0.0, 0.0, np.diag([km_off ** 2, km_off ** 2, 1e-4, 1e-4]), confirmed)


def combined(bearings=(), paths=(), hints=(), earlier=None, over=None, times=(), beams=(), height=HEIGHT):
    return CombinedFit(RX).place(1, UNTIL, height, np.array(times), beams, bearings, paths, SITES, hints, earlier, over)


def test_weak_evidence_of_each_kind_adds_up():
    """None of these is enough alone."""
    asked = passes(PLACE, asking={6})
    times = heard(asked).replies.between(1, START, UNTIL)
    pointing = one_per_radar(beams(), UNTIL)
    parts = {"bearings": [bearing(1, 5)], "paths": [path(2, 12)],
             "hints": [hint((3, 4), 8), hint((3, 4), 20), hint((4,), 25)]}
    assert all(combined(**{k: v}) is None for k, v in parts.items())
    assert combined(times=times, beams=pointing) is None
    fix = combined(**parts, times=times, beams=pointing)
    assert km(fix, PLACE) < min(1.0, fix.error_km) and fix.basis == "combined" and fix.grade == "rough"
    assert fix.range_radars == 1 and fix.bearing_radars >= 4 and fix.reply_radars >= 1 and not fix.tracked
    kinds = {(e["kind"], e["hint"]) for e in fix.evidence if e["agrees"]}
    assert kinds == {("bearing", False), ("bearing", True), ("path", False)}


def test_an_earlier_place_helps_but_does_not_drag_it_along():
    few = {"paths": [path(1, 5), path(2, 12)], "bearings": [bearing(3, 9), bearing(4, 14)]}
    good = combined(**few, earlier=track())
    assert km(good, PLACE) < 0.5 and good.tracked
    beside = PLACE[0] + 8 / KM_PER_DEG, PLACE[1]   # it turned: the track is surer of itself than it should be
    assert km(combined(**few, earlier=track(beside, km_off=0.3)), PLACE) < 4


def test_what_contradicts_a_confirmed_track_is_no_place():
    few = {"paths": [path(1, 5), path(2, 12)], "bearings": [bearing(3, 9), bearing(4, 14), bearing(5, 20), bearing(6, 22)]}
    away = PLACE[0] + 60 / KM_PER_DEG, PLACE[1]
    assert combined(**few, earlier=track(away)) is None
    unsure = combined(**few, earlier=track(away, confirmed=False))
    assert km(unsure, PLACE) < 1 and not unsure.tracked


def test_an_earlier_place_that_nothing_new_agrees_with_is_not_shown_as_a_new_one():
    elsewhere = PLACE[0] - 1.5, PLACE[1] + 1
    before = {"earlier": track(s=-1), "over": 50.0}
    assert combined(hints=[hint((1,), 10, elsewhere)], **before) is None
    assert combined(hints=[hint((1,), 10)], **before).tracked


def test_no_place_moves_faster_than_aircraft_do():
    def seen(speed):
        """Its speed when all that is measured says so many km/s to the north-east."""
        def at(s):
            km_ = speed * (s - 15) / math.sqrt(2)
            return PLACE[0] + km_ / KM_PER_DEG, PLACE[1] + km_ / KM_PER_DEG / math.cos(math.radians(PLACE[0]))
        fix = combined(bearings=[bearing(i, s, at(s)) for i, s in ((3, 6), (4, 12), (5, 20), (6, 26))],
                       paths=[path(i, s, at(s)) for i in (1, 2) for s in (2, 9, 16, 23, 29)])
        return math.hypot(fix.east_m_s, fix.north_m_s)
    assert seen(0.35) == pytest.approx(350, abs=15) and seen(0.45) < 400.001


def test_a_place_most_distances_disagree_with_is_none():
    bearings = [bearing(i, 4 * i) for i in range(1, 7)]
    assert combined(bearings=bearings, paths=[path(1, 6), path(2, 9)]).range_radars == 2
    assert combined(bearings=bearings, paths=[path(1, 6, off=25), path(2, 9, off=-20), path(3, 11)]) is None


def test_a_fit_that_leaves_its_spot_on_the_map_is_no_place(monkeypatch):
    few = {"bearings": [bearing(i, 4 * i) for i in range(1, 7)]}
    assert combined(**few)
    monkeypatch.setattr("radar.aircraft_combined.MOST_MOVED_KM", 0.0)
    assert combined(**few) is None


def test_it_replaces_a_place_only_if_it_states_less_error():
    few = {"bearings": [bearing(i, 4 * i) for i in range(1, 7)]}
    error = combined(**few).error_km
    assert combined(**few, over=error * 1.01) and combined(**few, over=error * 0.99) is None


def test_measurements_of_a_radar_no_longer_known_are_left_out():
    few = {"bearings": [bearing(i, 4 * i) for i in range(1, 7)], "paths": [path(1, 6)], "hints": [hint((2, 3), 10)]}
    known = {i: r for i, r in SITES.items() if i not in (1, 2)}
    fix = CombinedFit(RX).place(1, UNTIL, HEIGHT, np.empty(0), [], few["bearings"], few["paths"], known, few["hints"])
    assert km(fix, PLACE) < 1 and fix.range_radars == 0 and {e["radar_id"] for e in fix.evidence} == set(known)


def test_nothing_to_go_on_gives_nothing():
    assert combined() is None and combined(earlier=track()) is None
    assert combined(bearings=[bearing(1, 5)]) is None


def test_an_unknown_height_leaves_room_in_the_distances():
    few = {"bearings": [bearing(i, 4 * i) for i in range(1, 5)], "paths": [path(1, 6, height=10.0), path(2, 9, height=10.0)]}
    fix = combined(**few, height=None)
    assert km(fix, PLACE) < fix.error_km


def test_a_hint_that_points_elsewhere_makes_replies_no_surer():
    def place(asking, *hints):
        clusters = heard(passes(PLACE, asking=asking))
        return clusters.place(1, UNTIL, {i: b for i, b in beams().items() if i in asking}, HEIGHT, (), (), sites, hints)
    sites = {i: Radar(*at, seconds) for i, (at, seconds) in enumerate(RADARS, 1)}
    astray = Hint(START + 12e6, ((1, float(azimuth(*RADARS[0][0], *PLACE)) + 90),))
    for two in ({1, 2}, {2, 3}, {3, 4}, {1, 5}, {4, 6}):
        assert place(two) is None and place(two, astray) is None
    alone, with_it = place({2, 3, 4, 5}), place({2, 3, 4, 5}, astray)
    assert with_it.error_km == pytest.approx(alone.error_km) and with_it.basis == alone.basis == "clusters"


def test_what_agrees_is_judged_where_the_fit_ended():
    rng, fit = np.random.default_rng(5), CombinedFit(RX)
    sites = {i: Radar(*fit._latlon(x, y)) for i, (x, y) in enumerate([(90, 50), (30, -60), (-90, 40), (40, 60)])}
    found = 0
    for key in range(120):
        bearings, paths = [], []
        for i, r in sites.items():
            s = rng.uniform(0, 30)
            at = fit._latlon(60 + .18 * s, 45 - .1 * s)
            deg = float(azimuth(r.lat, r.lon, *at)) + rng.normal() * 2
            if i:
                bearings.append(Bearing(s * 1e6, i, deg))
            else:
                xyz = ecef(*at, 8)
                km_ = math.dist(xyz, ecef(*RX, .05)) + math.dist(xyz, ecef(r.lat, r.lon, .05)) + rng.normal() * 3
                paths.append(Path(s * 1e6, i, km_, deg, 1))
        if (fix := fit.place(key, 30e6, 8, np.array([]), [], bearings, paths, sites)) is None:
            continue
        found += 1
        x, y = fit._xy(fix.lat, fix.lon)
        for e in (e for e in fix.evidence if e["kind"] == "bearing"):
            s, r = (e["us"] - 30e6) / 1e9, sites[e["radar_id"]]
            off = e["value"] - float(azimuth(r.lat, r.lon, *fit._latlon(x + s * fix.east_m_s, y + s * fix.north_m_s)))
            assert (off + 180) % 360 - 180 == pytest.approx(e["miss"], abs=0.02)
    assert found > 20


def test_the_same_bursts_do_not_confirm_their_own_place():
    fit = CombinedFit(RX)
    at = fit._latlon(30, 30)
    sites = {i: Radar(*fit._latlon(30 + 40 * x, 30 + 40 * y)) for i, (x, y) in enumerate([(0, -1), (-1, 0), (0, 1), (1, 0)])}

    def place(until, *since):
        hints = [Hint(us + i * 1e5, ((i, float(azimuth(r.lat, r.lon, *at))),)) for us in since for i, r in sites.items()]
        return fit.place(1, until, 8, np.array([]), [], radars=sites, hints=hints)
    assert place(30e6, 29.6e6) is None and place(59.5e6, 29.6e6) is None
    assert km(place(75e6, 74e6), at) < 5     # new ones that agree do


def test_measurements_of_a_radar_without_a_beam_are_left_out():
    sites = {i: Radar(i / 10, 1, 5.0) for i in range(1, 6)}
    hints = [Hint(i * 1e6, ((i, 90.0),)) for i in sites]
    gone = [Bearing(6e6, 9, 15.0)], [Path(6e6, 9, 300.0, 15.0, 1)]
    assert solve(*gone, sites, (0.0, 0.0), hints=hints) == solve([], [], sites, (0.0, 0.0), hints=hints)


def test_a_place_across_the_date_line():
    def turned(lon):
        return (lon + 179.5 - PLACE[1] + 180) % 360 - 180          # the aircraft at 179.5 or, below, at -179.9
    for more in (0.0, 0.6):
        def place(at):
            return at[0], turned(at[1] + more)
        there = [(place(at), seconds) for at, seconds in RADARS]
        clusters = heard(passes(place(PLACE), radars=there))
        clusters.fit = CombinedFit(place(RX))
        fix = clusters.place(1, UNTIL, beams(there), HEIGHT)
        assert km(fix, place(PLACE)) < 1 and -180 <= fix.lon < 180


def test_the_native_map_gives_the_same_as_python(library):
    """Any mix of what may be known, near and far, high and low."""
    if library != "native":
        pytest.skip("compares both itself")
    chance = np.random.default_rng(7)
    native, python = CombinedFit(RX), CombinedFit(RX, native=False)
    seen, leads, asked_any, by_c = [], 0, 0, native._best_native
    def both(n, *known):
        a, b = (fit_best(n, *known) for fit_best in (by_c, python._best))
        assert a[0] == b[0] and (a[1] == pytest.approx(b[1], abs=2e-4) or min(a[1], b[1]) > CLEAR_LEAD)
        if b[1] >= LEAD:
            assert [(r.radar_id, t.tolist()) for r, t in a[2]] == [(r.radar_id, t.tolist()) for r, t in b[2]]
        seen.append(known)
        nonlocal leads, asked_any
        leads += b[1] >= LEAD
        asked_any += bool(b[2])
        return b
    native._best_native = both
    for turn in range(60):
        place = PLACE[0] + chance.uniform(-1.5, 1), PLACE[1] + chance.uniform(-2, 2)
        some = lambda most: chance.integers(0, most + 1)
        ids = lambda n: tuple(int(i) for i in chance.permutation(6)[:n] + 1)
        asking = set(ids(some(6)))
        times = np.array(passes(place, asking=asking)[::2] if asking else []) + 4e3
        times = np.sort(np.concatenate([times, chance.uniform(START, UNTIL, some(8))]))
        native.place(turn, UNTIL, [None, 0.3, 3.0, 11.0][turn % 4], times, one_per_radar(beams(), UNTIL),
                     [bearing(*ids(1), 3 * i, place, chance.normal()) for i in range(some(3))],
                     [path(*ids(1), 3 * i, place, chance.normal()) for i in range(some(3))], SITES,
                     [hint(ids(1 + some(3)), 2 * i, place) for i in range(some(5))],
                     [None, track(place), track(place, confirmed=False)][turn % 3])
    assert len(seen) > 50 and leads > 15 and asked_any > 10
    assert all(any(known[i] for known in seen) for i in (0, 1, 2, 6, 7))


def test_without_the_library_or_memory_python_does_it(monkeypatch, caplog):
    monkeypatch.setenv("LIBDECODE_PATH", "/nowhere/libdecode.so")
    assert combined_native._load() is None and "runs in Python" in caplog.text
    monkeypatch.setattr(combined_native.Known, "best", lambda *a, **k: None)
    assert km(heard(passes(PLACE)).place(1, UNTIL, beams(), HEIGHT), PLACE) < 1

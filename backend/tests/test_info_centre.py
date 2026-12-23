import math

import numpy as np
import pytest

from radar.info_centre import InfoCentre


def evidence(bearing=0., weak=.01, strong=.05, count=40, residual=.005):
    return dict(v=1, weak_bearing_deg=bearing, weak_us_m=weak, strong_us_m=strong,
                occurrences=count, median_residual_s=residual)


def place(fits):
    centre = InfoCentre()
    for fit in fits:
        centre.add(*fit)
    return centre.position()


def metres(a, b):
    return math.hypot((a[0] - b[0]) * 110540, (a[1] - b[1]) * 111320 * math.cos(math.radians(a[0])))


def test_one_fit_is_its_own_place():
    assert place([(50.1, -3.2, evidence())]) == pytest.approx([50.1, -3.2], abs=1e-9)
    assert place([(50.1, -3.2, None)]) == pytest.approx([50.1, -3.2], abs=1e-9)


def test_each_fit_decides_the_direction_it_resolves():
    # The first resolves east-west well (weak axis north), the second north-south.
    lat, lon = place([(50., 1., evidence(0)), (50.01, 1.01, evidence(90))])
    assert lat > 50.009 and lon < 1.001


def test_more_observations_and_smaller_residuals_count_for_more():
    near, far = (50., 1.), (50.01, 1.)
    assert place([(*near, evidence(count=90)), (*far, evidence(count=10))])[0] < 50.005
    assert place([(*near, evidence(residual=.02)), (*far, evidence(residual=.005))])[0] > 50.005


def test_far_fit_cannot_pull_the_place_away():
    rng = np.random.default_rng(1)
    fits = [(50 + a, 1 + b, evidence(rng.uniform(0, 180))) for a, b in rng.normal(0, .002, (40, 2))]
    assert metres(place(fits), place([*fits, (51., 2., evidence())])) < 60


def test_one_fit_that_looks_far_too_exact_cannot_take_over():
    # II-3/2, 23 Dec 2026: strong_us_m was 520 where its neighbours had 0.9, and moved the place 4 km.
    rng = np.random.default_rng(3)
    fits = [(50 + a, 1 + b, evidence(rng.uniform(0, 180))) for a, b in rng.normal(0, .002, (40, 2))]
    for odd in (dict(strong=50.), dict(weak=50., strong=50.), dict(residual=1e-6)):
        assert metres(place(fits), place([*fits, (50.04, 1.04, evidence(**odd))])) < 60


@pytest.mark.parametrize("bad", [None, {}, {"v": 2}, evidence(weak=0), evidence(residual=0),
                                 evidence(bearing=math.nan), {"v": 1, "weak_us_m": "x"}])
def test_fit_without_usable_evidence_still_counts(bad):
    lat, lon = place([(50., 1., bad), (50.01, 1.02, bad)])
    assert lat == pytest.approx(50.005, abs=1e-6) and lon == pytest.approx(1.01, abs=1e-6)


def test_collinear_and_repeated_fits():
    assert place([(50 + i * .001, 1., evidence()) for i in range(5)]) == pytest.approx([50.002, 1.], abs=1e-5)
    assert place([(50., 1., evidence())] * 6) == pytest.approx([50., 1.], abs=1e-9)


def test_across_the_date_line():
    lat, lon = place([(10., 179.999, None), (10., -179.999, None)])
    assert lat == pytest.approx(10.) and abs(lon) == pytest.approx(180., abs=1e-6)


def test_same_place_whether_updated_or_computed_at_once():
    rng = np.random.default_rng(2)
    fits = [(50 + a, 1 + b, evidence(rng.uniform(0, 180), residual=rng.uniform(.003, .01)))
            for a, b in rng.normal(0, .005, (60, 2))]
    running = InfoCentre()
    for fit in fits:
        running.add(*fit)
        step = running.position()
    assert step == place(fits)

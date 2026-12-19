"""Pin-free parallel site estimators."""

import json

import numpy as np
import pytest

from radar.fit_estimators import estimate


def test_rolling_window_and_cumulative_coordinates():
    points = [(50 + i * 0.0001, 2.) for i in range(201)]
    result = estimate(points)
    assert result["roll100"] == pytest.approx([50.01505, 2.])
    assert result["geomed"] == pytest.approx([50.01, 2.])


def test_geometric_median_is_spatial_and_handles_coincidence():
    # Right isosceles triangle in the local frame. Both coordinate medians
    # are zero while the Fermat point is in the interior.
    points = [(0., 0.), (.01, 0.), (0., .01)]
    result = estimate(points)
    assert result["roll100"] == [0., 0.]
    assert result["geomed"] == pytest.approx([.01 * (3 - 3 ** .5) / 6] * 2, abs=1e-7)
    assert estimate(points + [(0., 0.)])["geomed"] == [0., 0.]


def test_recovery_from_json_matches_full_filter_and_spatial_median():
    points = np.random.default_rng(0).normal([52., 1.], .01, (25, 2)).tolist()
    state = None
    for i in range(1, len(points) + 1):
        state = json.loads(json.dumps(estimate(points[:i], state), allow_nan=False))
        cold = estimate(points[:i])
        assert state["kalman"] == cold["kalman"]
        assert state["kalman_p"] == cold["kalman_p"]
        assert state["geomed"] == pytest.approx(cold["geomed"], rel=0, abs=1e-6)


def test_filter_tracks_variance_and_limits_isolated_jumps():
    points = [(51., 2.)] * 20
    quiet = estimate(points)
    assert quiet["kalman"] == [51., 2.]
    jump = estimate(points + [(51.05, 2.)], quiet)
    assert 51 < jump["kalman"][0] < 51.00001
    noisy = estimate([(51 + .001 * (-1)**i, 2.) for i in range(20)])
    assert noisy["kalman_p"] > quiet["kalman_p"]


def test_startup_and_dateline():
    with pytest.raises(ValueError):
        estimate([])
    points = [(1., 179.99), (1., -179.99)]
    first = estimate(points[:1])
    second = estimate(points, first)
    for name in ("kalman", "geomed", "roll100"):
        assert first[name] == list(points[0])
        assert abs(second[name][1]) == pytest.approx(180)


def test_four_fit_median_independent_of_previous_vertex():
    # The three-fit centre is a vertex. Starting the next solve there can
    # take hundreds of steps to move away in a long, thin rectangle.
    points = [(0., 0.), (0., .03), (.001, 0.), (.001, .03)]
    previous = estimate(points[:3])
    assert estimate(points, previous)["geomed"] == pytest.approx([.0005, .015], abs=1e-9)

"""The rotation period must not drift with traffic, and must match the Go worker."""

import json
import random
import statistics

import pytest

from radar.models import BurstRecord
from radar.rotation_analysis import _analyse_burst_records
from tests.rotation_period_cases import CASES_PATH, PERIOD_S, flights, mixed

CASES = json.loads(CASES_PATH.read_text()) if CASES_PATH.exists() else []


def _analyse(bursts):
    return _analyse_burst_records([
        BurstRecord(iid=1, icao=f"{icao:06X}", centroid_us=t, n_replies=3)
        for icao, times in bursts for t in times
    ])


def _mean_error_pct(make, runs):
    rng = random.Random(1)
    return statistics.mean(
        (_analyse(make(rng).items()).dominant_period_s - PERIOD_S) / PERIOD_S * 100 for _ in range(runs)
    )


@pytest.mark.parametrize("count, runs", [(8, 60), (40, 20), (80, 10)])
def test_period_is_not_biased_by_traffic(count, runs):
    assert abs(_mean_error_pct(lambda rng: flights(count, rng), runs)) < 0.05


@pytest.mark.parametrize("other", [10, 18])
def test_second_radar_does_not_pull_the_period(other):
    assert abs(_mean_error_pct(lambda rng: mixed(40, other, rng), 20)) < 0.05


def test_shared_cases_exist():
    assert len(CASES) == 8


@pytest.mark.parametrize("case", CASES, ids=lambda case: case["name"])
def test_period_matches_the_shared_cases(case):
    model = _analyse(case["bursts"])
    assert model.dominant_period_s == pytest.approx(case["period_s"], abs=1e-6)
    assert model.period_std_s == pytest.approx(case["period_std_s"], abs=2e-6)
    assert model.n_residual == case["residual"]


def test_burst_order_does_not_change_the_period():
    bursts = list(mixed(40, 18, random.Random(3)).items())
    expected = _analyse(bursts).dominant_period_s
    random.Random(4).shuffle(bursts)
    assert _analyse(bursts).dominant_period_s == expected

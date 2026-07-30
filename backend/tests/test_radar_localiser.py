import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from radar.localiser import RadarLocaliser
from radar.models import CalibrationPair


def test_filter_consistent_pairs_keeps_locally_stable_repeated_family():
    localiser = RadarLocaliser()
    pairs = [
        CalibrationPair(
            iid=1,
            ts=1_000.0 + idx * 30.0,
            icao_a="AAAAAA",
            icao_b="BBBBBB",
            lat_a=51.2,
            lon_a=-1.1,
            lat_b=51.0,
            lon_b=-0.7,
            tdoa_us=100.0 + offset,
            receiver_lat=51.0,
            receiver_lon=-1.0,
        )
        for idx, offset in enumerate((0.0, 120.0, -80.0, 90.0))
    ]
    pairs.append(
        CalibrationPair(
            iid=1,
            ts=1_010.0,
            icao_a="CCCCCC",
            icao_b="DDDDDD",
            lat_a=51.3,
            lon_a=-1.2,
            lat_b=50.9,
            lon_b=-0.8,
            tdoa_us=4200.0,
            receiver_lat=51.0,
            receiver_lon=-1.0,
        )
    )

    filtered = localiser.filter_consistent_pairs(pairs)

    assert len(filtered) == 4
    assert {(pair.icao_a, pair.icao_b) for pair in filtered} == {("AAAAAA", "BBBBBB")}


def test_filter_consistent_pairs_rejects_unstable_repeated_family():
    localiser = RadarLocaliser()
    pairs = [
        CalibrationPair(
            iid=1,
            ts=1_000.0 + idx * 20.0,
            icao_a="AAAAAA",
            icao_b="BBBBBB",
            lat_a=51.2,
            lon_a=-1.1,
            lat_b=51.0,
            lon_b=-0.7,
            tdoa_us=tdoa_us,
            receiver_lat=51.0,
            receiver_lon=-1.0,
        )
        for idx, tdoa_us in enumerate((-1800.0, 2200.0, -2600.0, 3100.0))
    ]

    filtered = localiser.filter_consistent_pairs(pairs)

    assert filtered == []


def test_solve_coincident_estimates_radar_from_repeated_bearing_lines():
    localiser = RadarLocaliser()
    receiver_lat = 51.0
    receiver_lon = -1.0
    true_lat = 51.25
    true_lon = -0.85

    families = [
        ("AAAAAA", "AAA001", (51.05, -1.20), (51.45, -0.60)),
        ("BBBBBB", "BBB001", (51.00, -0.80), (51.50, -0.90)),
        ("CCCCCC", "CCC001", (51.15, -1.25), (51.35, -0.45)),
        ("DDDDDD", "DDD001", (50.95, -1.05), (51.55, -0.65)),
    ]

    pairs = []
    for family_idx, (icao_a, icao_b, a, b) in enumerate(families):
        for repeat_idx, offset in enumerate((0.0, 40.0, -35.0)):
            pairs.append(
                CalibrationPair(
                    iid=1,
                    ts=1_000.0 + family_idx * 30.0 + repeat_idx * 5.0,
                    icao_a=icao_a,
                    icao_b=icao_b,
                    lat_a=a[0],
                    lon_a=a[1],
                    lat_b=b[0],
                    lon_b=b[1],
                    tdoa_us=120.0 + offset,
                    receiver_lat=receiver_lat,
                    receiver_lon=receiver_lon,
                )
            )

    lat, lon, cep_m, n_pairs = localiser.solve_coincident(pairs)

    assert lat == pytest.approx(true_lat, abs=0.08)
    assert lon == pytest.approx(true_lon, abs=0.08)
    assert cep_m < 25_000.0
    assert n_pairs == 12

from pathlib import Path
import importlib

import pytest


@pytest.fixture
def support(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "tools"))
    return importlib.import_module("localise_support")


def ray(radar, lat, lon, bearing):
    return dict(icao=1, radar_id=radar, code=radar, lat=lat, lon=lon,
                bearing_deg=bearing, jitter_deg=2, centroid_us=1e6)


def test_crossing_direction_and_conditioning(support):
    a, b = ray(1, 0, -1, 90), ray(2, -1, 0, 0)
    assert support.crossing(a, b) == pytest.approx((0, 0))
    for angle in (180, 90, 89, 270):
        assert support.crossing(a, dict(b, bearing_deg=angle)) is None


def test_leave_out(support):
    a, b = ray(1, 0, -1, 90), ray(2, -1, 0, 0)
    target = ray(24, 0, 2, 270)
    sites = {1: 1, 2: 2, 24: 24, 25: 25}
    check = support.agreement
    assert check(target, [a, b], sites, 5) == "agree"
    assert check(dict(target, bearing_deg=170), [a, b], sites, 5) == "conflict"
    assert check(dict(target, bearing_deg=250), [a, b], sites, 5) == "ambiguous"
    for change in (dict(code=24), dict(code=1), dict(icao=3), dict(radar_id=25), dict(jitter_deg=14)):
        assert check(target, [a, dict(b, **change)], sites, 5) == "no_crossing"
    for site in (1, 24):
        assert check(target, [a, b], sites | {2: site}, 5) == "no_crossing"


def test_phase_requires_distinct_bracketed_non_target_references(support):
    event = dict(ray(25, 0, 0, 0), origin_generation=3, phase_offset_deg=0,
                 phase_epoch_us=1e6, centroid_us=5e6, effective_period_s=4)
    a = dict(event, icao=2, centroid_us=1e6)
    b = dict(a, icao=3)
    tracks = {i: [(0, 1, 0), (2e6, 1, 0)] for i in range(1, 5)}
    check = support.phase_support
    assert check(event, [a, b], tracks) == "supported"
    for change in (dict(icao=1), dict(icao=2), dict(origin_generation=2), dict(radar_id=24)):
        assert check(event, [a, dict(b, **change)], tracks) == "insufficient"
    assert check(dict(event, phase_offset_deg=161), [a, b], tracks) == "contradicted"
    tracks[3] = [(0.9e6, 1, 0), (5.1e6, 1, 0)]
    assert check(event, [a, b], tracks) == "insufficient"

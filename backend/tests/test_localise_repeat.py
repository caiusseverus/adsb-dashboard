import importlib
from pathlib import Path

import pytest


@pytest.fixture
def repeat(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "tools"))
    return importlib.import_module("localise_repeat")


EVEN = (0, 0, 93000, 51372, 9, 10, 38000)
ODD = (1e6, 1, 74158, 50194, 8, 7, 38100)


def test_early_even_frame_uses_own_time_and_conservative_quality(repeat):
    point, = repeat.recover([EVEN, ODD], set())
    assert point[:3] == pytest.approx((0, 52.257202, 3.919373), abs=1e-5)
    assert point[3:] == (8, 7, 38000)


def test_early_odd_frame_and_quality_downgrade(repeat):
    late_even = (11e6, *EVEN[1:5], 0, 38000)
    point, = repeat.recover([ODD, late_even], set())
    assert point[:3] == pytest.approx((1e6, 52.26578, 3.93891), abs=1e-5)
    assert point[3:] == (8, 0, 38100)


def test_no_overwrite_no_extrapolation(repeat):
    assert not list(repeat.recover([EVEN, ODD], {0}))
    assert not list(repeat.recover([EVEN, (10e6+1, *ODD[1:])], set()))
    assert not list(repeat.recover([EVEN, (0, *ODD[1:])], set()))
    assert not list(repeat.recover([EVEN, (2e6, *EVEN[1:])], set()))


def test_scale_only_preserves_snapshot(repeat):
    ellipse = importlib.import_module("localise_ellipse")
    def ray(seq, lat, lon, angle):
        return dict(seq=seq, radar_id=seq, icao=7, lat=lat, lon=lon, bearing_deg=angle,
                    centroid_us=5e6, usable=True, reason="used", origin_source="pin")
    rays = [ray(1, 0, -1, 90), ray(2, -1, 0, 0)]
    model = dict(version="stage44-v1", scales={"two_compact": 1.})
    before = ellipse.estimate(rays, 5e6, {}, model)
    model["scales"]["two_compact"] = 1.4071263405818843
    after = ellipse.estimate(rays, 5e6, {}, model)
    old, new = before.pop("ellipse"), after.pop("ellipse")
    assert before == after
    assert new["heading_deg"] == old["heading_deg"]
    for axis in ("major_m", "minor_m"):
        assert new[axis]/old[axis] == pytest.approx(1.4071263405818843)

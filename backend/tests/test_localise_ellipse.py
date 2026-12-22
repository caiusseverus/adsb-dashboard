import importlib
import math
from pathlib import Path

import numpy as np
import pytest


@pytest.fixture
def ellipse(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "tools"))
    return importlib.import_module("localise_ellipse")


@pytest.fixture
def calibration(ellipse):
    return importlib.import_module("localise_calibrate")


def ray(seq, y, x, bearing):
    return dict(seq=seq, radar_id=seq, icao=7, lat=y, lon=x, bearing_deg=bearing,
                centroid_us=5e6, usable=True, reason="used", origin_source="pin")


A = ray(1, 0, -1, 90)
B = ray(2, -1, 0, 0)


def test_geographic_gradient(ellipse):
    point = (52., 1.)
    site = ray(1, 50., -2., 0)
    degree = math.degrees(1 / ellipse.EARTH_M)
    deltas = [(0, degree / math.cos(math.radians(point[0]))), (degree, 0)]
    numeric = []
    for dy, dx in deltas:
        angles = [ellipse.residual(site, (point[0]+k*dy, point[1]+k*dx)) for k in (-1, 1)]
        numeric.append(math.radians(angles[0] - angles[1])/2)
    assert ellipse.bearing_gradient(site, point) == pytest.approx(numeric, rel=1e-6)


def test_ellipse_geometry_and_origin(ellipse):
    raw = ellipse.raw_ellipse([A, B], (0, 0), 5e6)
    assert 5000 < raw["minor_m"] <= raw["major_m"] < 7000
    assert raw["heading_deg"] == pytest.approx(135)
    assert ellipse.raw_ellipse([A, A], (0, 0), 5e6) is None
    assert ellipse.raw_ellipse([A, dict(B, origin_sigma_m=-1)], (0, 0), 5e6) is None
    wide = ellipse.raw_ellipse([A, dict(B, origin_sigma_m=30000)], (0, 0), 5e6)
    assert wide["major_m"] > raw["major_m"]
    assert wide["group"] == "two_elongated"
    assert min(wide["heading_deg"], 180-wide["heading_deg"]) > 80
    moved = ellipse.raw_ellipse([A, dict(B, centroid_us=1e6)], (0, 0), 5e6)
    assert moved["major_m"] > raw["major_m"]


def test_axis_containment_and_dateline(ellipse):
    e = dict(major_m=2000, minor_m=1000, heading_deg=90)
    assert ellipse.ellipse_radius(e, (0, 0), (0, 0)) == 0
    assert ellipse.ellipse_radius(e, (0, 179.995), (0, -179.995)) == pytest.approx(.556, abs=.001)
    assert ellipse.ellipse_radius(e, (0, 0), (.01, 0)) > 1


def test_scaled_output_preserves_fix(ellipse):
    original = ellipse.snapshot([A, B], 5e6, {})
    raw = ellipse.estimate([A, B], 5e6, {})
    assert {k: raw[k] for k in original} == original
    model = dict(version="stage44-v1", scales={"two_compact": 2})
    scaled = ellipse.estimate([A, B], 5e6, {}, model)
    assert scaled["ellipse"]["major_m"] == 2 * raw["ellipse"]["major_m"]
    assert scaled["point"] == original["point"]
    assert scaled["uncertainty"] == "development_scaled"
    assert "confidence" not in scaled
    assert "ellipse" not in ellipse.estimate([A], 5e6, {}, model)
    with pytest.raises(ValueError):
        ellipse.estimate([A, B], 5e6, {}, dict(model, version="wrong"))


def test_quality_checks(calibration):
    track = [(i*1e6, 0., i*.001) for i in range(4)]
    assert calibration.quality_truth(track, 1.5e6)[0] == pytest.approx((0, .0015))
    assert calibration.quality_truth(track, .5e6)[1] == "missing_context"
    for last, expected in [((8e6, 0, .003), "gap"), ((3e6, 91, 0), "coordinates"),
                           ((3e6, 0, .1), "speed"), ((3e6, 0, .001), "manoeuvre")]:
        assert calibration.quality_truth(track[:3]+[last], 1.5e6)[1] == expected


def test_address_balanced_scale(calibration):
    rows = [("a", 1, .1, 10)] * 100 + [("b", 2, 3, 10)]
    assert calibration.scale(rows) == 3
    assert calibration.scale(rows[:100]) == 1

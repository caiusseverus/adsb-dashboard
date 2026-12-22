import importlib
from pathlib import Path
from types import SimpleNamespace

import pytest


@pytest.fixture
def solver(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "tools"))
    return importlib.import_module("localise_snapshot")


def ray(radar, lat, lon, angle, time=5e6):
    return dict(icao=7, seq=radar, radar_id=radar, lat=lat, lon=lon, bearing_deg=angle,
                centroid_us=time, usable=True, reason="used")


A = ray(1, 0, -1, 90)
B = ray(2, -1, 0, 0)
C = ray(3, 0, 2, 270)


def test_raw_crossing_and_leave_out(solver):
    result = solver.snapshot([A, B, C], 5e6, {}, sensitivity=True)
    assert result["point"] == pytest.approx((0, 0), abs=1e-7)
    assert result["reason"] == "tentative"
    assert result["leave_out_m"][2] is None
    assert result["leave_out_m"][1] < 1
    assert result["uncertainty"] == "uncalibrated"
    assert solver.snapshot([A, ray(8, -6, 0, 360)], 5e6, {})["reason"] == "tentative"


def test_rejects_bad_geometry_and_outliers(solver, monkeypatch):
    for angle in (89, 270, 180):
        result = solver.snapshot([A, dict(B, bearing_deg=angle)], 5e6, {})
        assert result["reason"] == "no_forward_crossing"
    assert solver.snapshot([A, B, dict(C, bearing_deg=170)], 5e6, {})["reason"] == "contradiction"
    monkeypatch.setattr(solver, "least_squares", lambda *a, **k: SimpleNamespace(success=False))
    assert solver.snapshot([A, B], 5e6, {})["reason"] == "non_convergence"


def test_motion_time_and_sites(solver):
    early = dict(B, centroid_us=1e6, bearing_deg=359.5)
    result = solver.snapshot([A, early, ray(4, 0, -1.001, 90, 4e6)], 5e6, {})
    assert result["excluded"] == {4: "duplicate_site"}
    assert result["reference_us"] == 5e6 and result["span_us"] == 4e6
    assert result["reason"] == "tentative"
    assert solver.angular_scale(early, (0, 0), 5e6) > 3
    assert solver.snapshot([A, early], 7e6, {})["reason"] == "insufficient_sites"
    assert solver.snapshot([A, ray(8, -0.01, 0, 0, 1e6)], 5e6, {})["reason"] == "motion_uncertain"
    with pytest.raises(ValueError):
        solver.snapshot([A, dict(B, icao=8)], 5e6, {})


def test_support_gates_fail_closed_and_never_double_count(solver):
    phase = ray(25, -1, 0, 0)
    check = ray(24, 0, 2, 270)
    for status in ("insufficient", "contradicted", "missing"):
        result = solver.snapshot([A, phase, check], 5e6, {25: status, 24: "agree"})
        assert result["inputs"] == [1]
        assert result["reason"] == "insufficient_sites"
    result = solver.snapshot([A, phase, check], 5e6, {25: "supported", 24: "agree"})
    assert set(result["inputs"]) == {1, 25} and result["checks"] == [24]
    assert result["reason"] == "tentative"
    bad = dict(check, bearing_deg=170)
    assert solver.snapshot([A, B, bad], 5e6, {24: "agree"})["reason"] == "check_contradiction"
    assert solver.snapshot([A, B, bad], 5e6, {24: "conflict"})["reason"] == "tentative"


def test_unresolved_lane_cannot_create_or_destabilise_a_fix(solver):
    disputed = ray(24, 0, 2, 170)
    result = solver.snapshot([A, B, disputed], 5e6, {24: "no_crossing"})
    assert result["reason"] == "unstable_with_probe"
    assert result["probe_seq"] == 24 and "point" not in result
    assert solver.snapshot([A, disputed], 5e6, {24: "ambiguous"})["reason"] == "insufficient_sites"
    stable = solver.snapshot([A, B, dict(disputed, bearing_deg=270)], 5e6, {24: "ambiguous"})
    assert stable["probe_shift_m"] < 1
    assert stable["point"] == pytest.approx((0, 0), abs=1e-7)


def test_reference_and_moving_target(solver):
    # 250 m/s due east for four seconds, first observation from due south.
    initial = dict(B, centroid_us=1e6)
    last = ray(5, 1, 1, 0)
    final = (0, 0.009)
    last["bearing_deg"] = -solver.residual(last, final) % 360
    result = solver.snapshot([initial, last], 5e6, {})
    assert result["reference_us"] == 5e6
    assert solver.distance_m(result["point"], final) < 1600

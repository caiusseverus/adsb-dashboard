import importlib
from pathlib import Path

import pytest


@pytest.fixture
def audit(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "tools"))
    return importlib.import_module("localise_site_audit")


def ray(seq, y, x, bearing, t):
    return dict(seq=seq, radar_id=seq, icao=1, lat=y, lon=x, bearing_deg=bearing,
                centroid_us=t, usable=True, reason="used")


def test_rolling_uses_available_sites_across_boundary(audit):
    current = [ray(1, 0, -1, 90, 6e6), ray(2, -1, 0, 0, 7e6)]
    older = [ray(3, 1, 0, 180, 3e6), ray(4, 0, 1, 270, 2e6),
             ray(5, 0, -2, 90, 2e6-1)]
    fixed = audit.snapshot(current, 10e6, {})
    result = audit.rolling(older, current, {}, fixed)
    assert set(result["inputs"]) == {1, 2, 3, 4}
    assert result["span_us"] == 5e6
    assert result["reference_us"] == fixed["reference_us"]
    assert result["point"] == pytest.approx((0, 0), abs=1e-7)


def test_rolling_keeps_phase_and_duplicate_gates(audit):
    current = [ray(1, 0, -1, 90, 6e6), ray(2, -1, 0, 0, 7e6)]
    fixed = audit.snapshot(current, 10e6, {})
    older = [ray(25, 1, 0, 180, 4e6), ray(9, 0, -1.001, 90, 3e6)]
    trial = audit.rolling(older, current, {}, fixed)
    assert trial["inputs"] == fixed["inputs"]
    assert trial["excluded"] == {25: "phase_missing", 9: "duplicate_site"}
    assert audit.rolling(older, [], {}, fixed) is fixed


def test_reference_check_excludes_self_and_future(audit):
    module = importlib.import_module("localise_reference_diagnostic")
    event = dict(ray(72, 0, 0, 0, 5e6), origin_generation=1,
                 phase_offset_deg=0, phase_epoch_us=1e6, effective_period_s=4)
    history = [dict(event, icao=a, centroid_us=1e6) for a in (1, 2, 3)]
    refs = {a: [(0, 1, 0), (2e6, 1, 0)] for a in (1, 2, 3)}
    assert module.reference_check(event, history, refs) == "supported"
    refs[3] = [(0.9e6, 1, 0), (5.1e6, 1, 0)]
    assert module.reference_check(event, history, refs) == "insufficient"
    assert module.reference_check(dict(event, phase_offset_deg=55), history, refs) == "contradicted"


def test_receiver_clock_alignment_requires_multiple_unique_matches(audit):
    module = importlib.import_module("localise_receiver_overlap")
    a = {1: [(i*1e6, 51., i/1000.) for i in range(22)]}
    b = {1: [(t+250000, y, x) for t, y, x in a[1]]}
    assert module.offsets(a, b) == {0: -250000}
    b[1].extend(b[1])
    assert not module.offsets(a, b)


def test_arrival_updates_each_site_and_expires_old_rays(audit):
    module = importlib.import_module("localise_arrival_audit")
    history = []
    a, b, c = ray(1, 0, -1, 90, 4e6), ray(2, -1, 0, 0, 6e6), ray(3, 1, 0, 180, 7e6)
    assert module.arrival(history, a, {})["reason"] == "insufficient_sites"
    assert set(module.arrival(history, b, {})["inputs"]) == {1, 2}
    assert set(module.arrival(history, c, {})["inputs"]) == {1, 2, 3}
    assert module.arrival(history, ray(4, 0, 2, 270, 6.5e6), {}) is None
    assert module.arrival(history, ray(25, 0, 2, 270, 8e6), {}) is None
    assert module.arrival(history, ray(6, 0, -2, 90, 14e6), {})["inputs"] == [6]

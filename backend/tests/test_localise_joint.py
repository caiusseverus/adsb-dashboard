import importlib
from pathlib import Path

import pytest


@pytest.fixture
def joint(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "tools"))
    return importlib.import_module("localise_joint")


def record(seq, lat, lon, angle, *, strict=False, single=False, turns=2, time=None):
    ray = dict(radar_id=seq, lat=lat, lon=lon, bearing_deg=angle, turns=turns,
               sorted=False, pattern=not single, jitter_deg=2)
    event = dict(seq=seq, code=seq, icao=1, centroid_us=time if time is not None else seq*1e6,
                 replies=1 if single else 3, usable=strict, reason="used" if strict else "no_clear_match",
                 **ray)
    return dict(strict=event, rays=[ray])


def test_cadence_does_not_promote_a_lone_reply(joint):
    single = record(3, 1, 0, 180, single=True)
    assert joint.options(single, True) and not joint.options(single, False)
    single["rays"][0]["turns"] = 1
    assert not joint.options(single, True)
    multi = record(4, 0, -1, 90, turns=0)
    multi["rays"][0]["pattern"] = False
    assert not joint.options(multi, True)
    multi["rays"][0]["sorted"] = True
    assert joint.options(multi, True)
    for radar in (24, 25):
        multi["rays"][0]["radar_id"] = radar
        assert not joint.options(multi, True)


def test_joint_location_without_strict_and_single_ablation(joint):
    records = [record(1, 0, -1, 90), record(2, -1, 0, 0), record(3, 1, 1, 225, single=True)]
    records[0]["rays"].append(dict(records[0]["rays"][0], radar_id=8, bearing_deg=10))
    base = dict(reason="insufficient_sites", inputs=[])
    assert joint.joint_window(records, base, 3e6, False)[0] is base
    result, reason = joint.joint_window(records, base, 3e6, True)
    assert reason == "joint"
    assert result["strict_count"] == 0 and result["singles"] == 1
    assert (1, 1) in result["assignments"]
    assert result["point"] == pytest.approx((0, 0), abs=.001)
    assert result["uncertainty"] == "unvalidated"


def test_no_double_count_and_unknown_option(joint):
    strict = [record(1, 0, -1, 90)["strict"], record(2, -1, 0, 0)["strict"]]
    third = joint.options(record(3, 1, 1, 225), True)[0]
    alternative = dict(third, radar_id=4, lat=-1, lon=-1, bearing_deg=45)
    assert joint.resolve(strict, [[third, alternative]], 3e6)[0] is None
    for change in (dict(code=1), dict(lat=0, lon=-1.001, bearing_deg=90), dict(bearing_deg=30)):
        assert joint.resolve(strict, [[dict(third, **change)]], 3e6)[0] is None
    assert joint.resolve(strict, [[third]*25], 3e6)[1] == "budget"


def test_stream_never_republishes_stale_or_cross_target(joint):
    stream = importlib.import_module("localise_joint_arrivals").RollingJoint()
    stream.push(record(1, 0, -1, 90, strict=True), {})
    update = stream.push(record(2, -1, 0, 0, strict=True), {})
    assert update["rolling"]["reason"] == "tentative"
    assert stream.push(record(3, 1, 1, 225, time=1.5e6), {}) == {}
    single = record(4, 1, 1, 225, time=10e6, single=True)
    assert stream.push(single, {}) == {}
    assert len(stream.records) == 1
    with pytest.raises(ValueError):
        stream.push(single, {})
    other = record(5, 0, 1, 270)
    other["strict"]["icao"] = 2
    with pytest.raises(ValueError):
        stream.push(other, {})


def test_strict_contradiction_survives(joint):
    base = {"reason": "contradiction", "inputs": [1, 2, 3]}
    assert joint.joint_window([], base, 5e6, True) == (base, "strict_rejection")

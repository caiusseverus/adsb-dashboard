"""Blind spacing discovery and isolation of the optional analysis process."""
import os
import sys
import time
from concurrent.futures import Future
from types import SimpleNamespace

import numpy as np
import pytest

from mode_ac import api, worker
from mode_ac.decoder import _associate, _BURST, _REPORT, _POSITION, _TICKS, _km
from mode_ac.spacing import discover_spacing
from mode_ac.spacing_history import REPLY, SpacingHistory


def _scene(count=160):
    rng = np.random.default_rng(85)
    a = np.repeat(np.arange(count), 10)
    y = rng.uniform(49, 53, count)[a]
    x = rng.uniform(-2, 4, count)[a]
    dx = np.radians(x-1)
    lat = np.radians(51)
    degrees = np.degrees(np.arctan2(np.sin(dx), np.cos(lat)*np.tan(np.radians(y))-np.sin(lat)*np.cos(dx)))
    t = (np.arange(len(a)) % 10 + (degrees % 360)/360) * 4.825 + rng.normal(0, .0004, len(a))
    rows = np.empty(len(a)*2, REPLY)
    rows["ticks"] = np.rint(np.repeat(t, 2)*_TICKS).astype(np.int64) + np.tile([0, 170400], len(t))
    rows["a"] = np.repeat(a+100, 2)
    rows["lat"] = np.rint(np.repeat(y, 2)*1e7)
    rows["lon"] = np.rint(np.repeat(x, 2)*1e7)
    return np.sort(rows, order="ticks")


def test_spacing_blind_fit_and_controls():
    rows = _scene()
    result = discover_spacing(rows, (52, 2))
    site, = result["fits"]
    assert site["method"] == "spacing-v1" and site["aircraft"] >= 130
    assert _km((site["lat"], site["lon"]), (51, 1)) < 2
    assert site["period_s"] == pytest.approx(4.825, abs=.002)
    assert site["spacings_ms"][0] == pytest.approx(14.2, abs=.012)
    assert not discover_spacing(rows, (52, 2), budget=0)["fits"]
    swapped = rows.copy()
    for name in ("lat", "lon"):
        swapped[name] = np.roll(rows[name], 60)
    assert not discover_spacing(swapped, (52, 2))["fits"]
    rows["ticks"] = np.sort(np.random.default_rng(51).integers(0, 60*_TICKS, len(rows)))
    assert not discover_spacing(rows, (52, 2))["fits"]


def test_leads_stay_out_of_catalogue():
    result = discover_spacing(_scene(90), (52, 2))
    assert not result["fits"]
    assert result["spacing_leads"][0]["reason"] == "fewer than 130 aircraft"


def test_spacing_window_boundaries_precision_ambiguity_and_eviction(monkeypatch):
    replies = np.array([(39.995, 0x1250, 1), (40.00400025, 0x1250, 1)], _BURST)
    reports = np.array([(33., 0x1250, 17)], _REPORT)
    positions = np.array([(39., 17, 50., 1.), (41., 17, 52., 3.)], _POSITION)
    assert not len(_associate(replies, reports, positions, 30))
    history = SpacingHistory()
    for start in (30, 40):
        history.add(_associate(replies, reports, positions, start, singles=True))
    assert history.count == 2
    assert np.diff(np.concatenate(history.blocks)["ticks"])[0] == 108003
    monkeypatch.setattr("mode_ac.spacing_history.MAX_REPLIES", 2)
    history.add(_associate(replies, reports, positions, 40, singles=True))
    assert history.count == len(history.blocks) == 2
    conflict = np.array([(33., 0x1250, 17), (45., 0x1250, 19)], _REPORT)
    assert not len(_associate(replies, conflict, positions, 30, singles=True))
    history.clear()
    assert not history.count and not history.blocks


def test_spacing_grants_reserve_primary_headroom():
    policy = dict(mem_total_mb=1845, mem_available_mb=1100, memory_level="normal")
    def grant(**report):
        return api._spacing_command(report, policy, "", False)
    assert grant() == b"H"
    waiting = dict(spacing_collecting=True, spacing_due=True)
    assert grant(**waiting) == b"S"
    for key in ("recording", "fit_due", "solving"):
        assert not grant(**waiting, **{key: True})
    assert not api._spacing_command(waiting, policy, "queue pressure", False)
    assert not api._spacing_command(waiting, policy, "", True)
    assert api._spacing_command(dict(spacing_solving=True), policy, "queue", False) == b"T"
    policy["mem_available_mb"] = 810
    assert not grant(**waiting)
    policy["mem_available_mb"] = 730
    assert grant(**waiting) == b"D"
    assert not grant()


@pytest.mark.skipif(sys.platform != "linux", reason="Linux idle scheduling")
def test_spacing_subprocess_and_pressure_cancel(monkeypatch):
    monkeypatch.setenv("OPENBLAS_NUM_THREADS", "1")
    monkeypatch.setenv("OMP_NUM_THREADS", "1")
    monkeypatch.chdir(os.path.dirname(os.path.dirname(__file__)))
    r, w = os.pipe2(os.O_NONBLOCK)
    try:
        rows = _scene()
        result = worker._solve_spacing([rows[:10], rows[10:]], (52, 2), r)
        assert len(result["fits"]) == 1
        assert result["spacing_cpu_s"] < 30
        os.write(w, b"T")
        with pytest.raises(RuntimeError, match="dashboard pressure"):
            worker._solve_spacing([rows], (52, 2), r)
    finally:
        os.close(r)
        os.close(w)


def test_worker_grant_order_and_reset(tmp_path, monkeypatch):
    decoder = SimpleNamespace(duration_s=0, resets=0, mode_ac=0, mode_s=0, malformed=0,
                              dropped=0, overloaded=False, singles=None, rx=(52, 2),
                              snapshot=lambda packed: {"history": [1]})
    reports, jobs = [], []
    commands = iter([(0,b"H"), (3600,b"S"), (3600,b"F"), (3601,b"N"), (3601,b"S"),
                     (3602,b"N"), (3603,b"S"), (3604,b"D"), (3605,b"")])

    def read(fd, size):
        decoder.duration_s, command = next(commands)
        if decoder.singles is not None:
            decoder.singles.count = 10
        if decoder.duration_s == 3602:
            decoder.resets += 1
            decoder.duration_s = 0
        return command

    def submit(fn, *args):
        jobs.append(fn)
        future = Future()
        future.set_result({"fits": [dict(last_t=3598)]})
        return future

    def ready(fds, *args):
        return ([worker.sys.stdin] if worker.sys.stdin in fds else [], [], [])

    monkeypatch.setattr(worker, "select", SimpleNamespace(select=ready))
    monkeypatch.setattr(worker, "os", SimpleNamespace(read=read))
    monkeypatch.setattr(worker, "sys", SimpleNamespace(stdin=SimpleNamespace(fileno=lambda: 0)))
    monkeypatch.setattr(worker, "_memory", lambda: (0, 0))
    monkeypatch.setattr(worker, "_emit", lambda **values: reports.append(values))
    worker._collect(None, decoder, tmp_path, SimpleNamespace(submit=submit), 8, 9)
    assert jobs == [worker._solve, worker._solve_spacing]
    assert len([r for r in reports if "fits" in r]) == 1
    assert decoder.singles is None


def test_spacing_history_and_fit_have_different_reserves():
    policy = dict(mem_total_mb=1845, mem_available_mb=900, memory_level="normal")
    assert api._spacing_command({}, policy, "", False) == b"H"
    due = dict(spacing_collecting=True, spacing_due=True)
    assert api._spacing_command(due, policy, "", False) is None
    policy["mem_available_mb"] = 992
    assert api._spacing_command(due, policy, "", False) == b"S"
    policy["mem_available_mb"] = 700
    assert api._spacing_command(dict(spacing_solving=True), policy, "", False) == b"T"


def test_spacing_groups_cannot_cross_aircraft_in_long_recordings():
    from mode_ac.spacing import _returns
    rows = np.zeros(4, REPLY)
    rows["ticks"] = np.array([0, 5, 4000, 4005]) * _TICKS
    rows["a"] = [99, 2, 1, 88]
    assert not len(_returns(rows, np.arange(4), 5))

import json

import numpy as np

from mode_ac.solver import _evidence, _pairs, discover


def _rotating_beam(direction=1):
    rng = np.random.default_rng(42)
    angle = rng.uniform(0, 360, 20)
    radius = rng.uniform(0.3, 1.8, 20)
    a = np.tile(np.arange(20), 40)
    t = (np.repeat(np.arange(40), 20) + (direction * angle[a] % 360) / 360) * 7.2
    t += rng.normal(0, 0.001, len(t))
    return dict(
        rx=[40.5, -6.4],
        a=a,
        t=t,
        ilat=41 + radius[a] * np.cos(np.deg2rad(angle[a])),
        ilon=-7 + radius[a] * np.sin(np.deg2rad(angle[a])) / np.cos(np.deg2rad(41)),
        dt=np.full(len(t), 0.001),
        dt2=np.full(len(t), 0.002),
    )


def test_discover_without_location_or_period_seed():
    results = discover(_rotating_beam())
    json.dumps(results, allow_nan=False)
    assert len(results) == 1
    head = results[0]
    assert abs(head["period_s"] - 7.2) < 0.001
    assert abs(head["lat"] - 41) < 0.02
    assert abs(head["lon"] + 7) < 0.02
    assert head["forward"] > head["reverse"] * 10
    assert head["aircraft"] == 20
    assert head["split_km"] < 1


def test_reject_reverse_and_missing_data():
    data = _rotating_beam(direction=-1)
    assert _evidence(data, np.arange(len(data["t"])), [41, -7], 7.2) is None
    assert discover(dict(t=np.array([]), a=np.array([]))) == []


def test_pairs_cross_phase_wrap_and_stay_bounded():
    t = np.array([3, 2, 1, 20])
    a = np.array([1, 2, 1, 3])
    phase = np.array([2, 359, 3, 4])
    i, j = _pairs(t, a, 5, 100, phase)
    assert set(zip(i, j)) == {(2, 1), (1, 0)}
    # More than a billion possible pairs. Generate only the permitted sample.
    dense = np.arange(50_000)
    i, j = _pairs(dense / 1e5, dense, 5, 250)
    assert len(i) == 250
    assert np.all(i < j)


def test_disposable_fit_returns_normally_after_cpu_timer():
    import os
    from pathlib import Path
    import subprocess
    import sys

    if sys.platform != "linux":
        import pytest
        pytest.skip("Linux scheduling")
    program = """
from mode_ac.worker import _solve
import numpy as np
assert _solve(dict(t=np.empty(0), a=np.empty(0)))['fits'] == []
"""
    subprocess.run([sys.executable, "-c", program], cwd=Path(__file__).parents[1],
                   env=dict(os.environ, OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1"),
                   timeout=45, check=True)


def test_later_turns_separate_a_weaker_nearby_period():
    from mode_ac.solver import _periods

    rng = np.random.default_rng(22)
    sequences = []
    for address in range(60):
        size, period = (400, 5.08) if address < 50 else (100, 5.025)
        sequences.append(address * 1e5 + np.arange(size) * period + rng.normal(0, .005, size))
    peaks = _periods(np.concatenate(sequences))
    assert len(peaks) <= 10
    for period in (5.08, 5.025):
        assert min(abs(p - period) for p in peaks) < .002


def test_active_fit_responds_to_pressure_and_recovers(monkeypatch):
    import os
    from mode_ac import worker
    import pytest
    if not hasattr(os, "pipe2") or not hasattr(worker.signal, "ITIMER_PROF"):
        pytest.skip("Linux worker")
    read_fd, write_fd = os.pipe2(os.O_NONBLOCK)
    delays = []
    monkeypatch.setattr(worker, "_throttled", False)
    monkeypatch.setattr(worker.sys, "argv", ["worker", "fit", str(read_fd)])
    monkeypatch.setattr(worker.time, "sleep", delays.append)
    monkeypatch.setattr(worker.signal, "setitimer", lambda *_: None)
    try:
        worker._yield_cpu()
        os.write(write_fd, b"T")
        worker._yield_cpu()
        worker._yield_cpu()
        os.write(write_fd, b"N")
        worker._yield_cpu()
        assert delays == [.045, .18, .18, .045]
        current, peak = worker._memory()
        assert 0 < current <= peak
    finally:
        os.close(write_fd)
        os.close(read_fd)

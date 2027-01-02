import json

from mode_ac.catalog import Catalog, MAX_HISTORY, MAX_SITES
from mode_ac import shadow

FIT = dict(lat=49.04, lon=1.23, period_s=4.624, last_seen=100, aircraft=52)
RX = (51, 0)


def read_shadow(path):
    return json.loads((path / "mode-ac-shadow.json").read_text())["sites"]


def test_disjoint_windows_restart_and_publication(tmp_path):
    directory = tmp_path / "baseline"
    directory.mkdir()
    baseline = Catalog(directory)
    for n, lat in enumerate([49.04, 49.05, 49.06, 49.07, 49.03], 1):
        # First half hour, then rolling hour snapshots. Accept 1, 3, 5.
        catalog = Catalog(tmp_path)
        fit = dict(FIT, lat=lat, last_seen=n * 1800 - 75)
        baseline.merge([fit], RX)
        catalog.merge([fit], RX, (max(0, n-2)*1800, n*1800))
        if n == 1:
            catalog.pin("ac-1", 55, 3)
            baseline.pin("ac-1", 55, 3)
        assert baseline.path.read_bytes() == catalog.path.read_bytes()
        row = read_shadow(tmp_path)["ac-1"]
        assert row["count"] == (n+1)//2
        if n < 3:
            assert row["estimate"] is None
    assert row["estimate"]["lat"] == 49.04
    assert 1 < row["estimate"]["median_radius_km"] < 1.2
    assert row["estimate"]["max_radius_km"] > 2
    assert catalog.tracks()[0]["lat"] == 49.03
    catalog.merge([FIT], RX, (0, 1800))
    assert read_shadow(tmp_path)["ac-1"] == row


def test_separate_periods_receiver_change_and_bounds(tmp_path):
    catalog = Catalog(tmp_path)
    for i in range(MAX_HISTORY+4):
        catalog.merge([FIT, dict(FIT, period_s=6)], RX, (i, i+1))
    rows = read_shadow(tmp_path)
    assert len(rows) == 2
    assert rows["ac-1"]["count"] == MAX_HISTORY
    assert rows["ac-1"]["samples"][0]["start"] == 4
    catalog.merge([FIT], (52, 0), (1, 2))
    assert read_shadow(tmp_path)["ac-1"]["count"] == 1
    assert read_shadow(tmp_path)["ac-2"] == rows["ac-2"]
    catalog.merge([dict(FIT, lon=i+5) for i in range(MAX_SITES)], RX, (50, 51))
    assert set(read_shadow(tmp_path)) == {s["id"] for s in catalog.tracks()}


def test_failure_does_not_interrupt_catalog(tmp_path, monkeypatch, caplog):
    catalog = Catalog(tmp_path)
    catalog.merge([], RX, (0, 1))
    catalog.merge([FIT], RX)
    path = tmp_path / "mode-ac-shadow.json"
    assert not path.exists()
    path.write_text("{")
    catalog.merge([FIT], RX, (0, 1))
    assert read_shadow(tmp_path)["ac-1"]["count"] == 1

    def fail(*args):
        raise OSError("read only")

    monkeypatch.setattr(shadow, "persist", fail)
    catalog.merge([dict(FIT, lat=49.02)], RX, (1, 2))
    assert catalog.tracks()[0]["lat"] == 49.02
    assert "shadow update skipped" in caplog.text


def test_worker_reports_snapshot_bounds_before_fit_completes(tmp_path, monkeypatch):
    from concurrent.futures import Future
    from types import SimpleNamespace
    from mode_ac import worker

    decoder = SimpleNamespace(duration_s=0, resets=0, mode_ac=0, mode_s=0, malformed=0,
                              dropped=0, overloaded=False, snapshot=lambda packed: {"history": [1]})
    reports = []
    commands = iter([(1800, b"F"), (2100, b"N"), (3600, b"F"), (3700, b"N"),
                     (5400, b"F"), (5600, b"N"), (5600, b"")])

    def read(fd, size):
        decoder.duration_s, command = next(commands)
        return command

    def submit(*args):
        future = Future()
        future.set_result({"fits": [dict(FIT, last_t=decoder.duration_s - 80)]})
        return future

    def ready(fds, *args):
        return ([worker.sys.stdin] if worker.sys.stdin in fds else [], [], [])

    monkeypatch.setattr(worker, "select", SimpleNamespace(select=ready))
    monkeypatch.setattr(worker, "os", SimpleNamespace(read=read))
    monkeypatch.setattr(worker, "sys", SimpleNamespace(stdin=SimpleNamespace(fileno=lambda: 0)))
    monkeypatch.setattr(worker, "_memory", lambda: (0, 0))
    monkeypatch.setattr(worker, "_emit", lambda **values: reports.append(values))
    worker._collect(None, decoder, tmp_path, SimpleNamespace(submit=submit), 8, 9)
    windows = [r["fit_window"] for r in reports if "fits" in r]
    origin = windows[0][0]
    assert [(a-origin, b-origin) for a, b in windows] == [(0, 1800), (0, 3600), (1800, 5400)]


def test_damaged_entry_does_not_block_other_sites(tmp_path):
    catalog = Catalog(tmp_path)
    fits = [FIT, dict(FIT, period_s=6)]
    catalog.merge(fits, RX, (0, 1800))
    path = tmp_path / "mode-ac-shadow.json"
    data = json.loads(path.read_text())
    data["sites"]["ac-1"]["samples"] = [None]
    path.write_text(json.dumps(data))
    catalog.merge(fits, RX, (1800, 5400))
    sites = read_shadow(tmp_path)
    assert sites["ac-1"]["count"] == 1
    assert sites["ac-2"]["count"] == 2

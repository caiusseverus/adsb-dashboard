"""How far each radar has a clear line of sight (radar/horizon.py)."""
import asyncio
import gzip
import math
import threading
import time

import numpy as np
import pytest
from fastapi import HTTPException

import terrain
from radar import api, horizon
from radar.horizon import ALTITUDES_FT, Horizons, TileMissing, compute

SIDE = 3601


def flat(height=0):
    return lambda lat, lon: np.full((SIDE, SIDE), height, ">i2")


def reach(table, alt_ft, degree):
    return table[list(ALTITUDES_FT).index(alt_ft), degree] / 10


def smooth_earth_nm(alt_ft, antenna_m=30.0):
    earth = 3440.065 * 1852 * 4 / 3
    return (math.sqrt(2 * earth * antenna_m) + math.sqrt(2 * earth * alt_ft * 0.3048)) / 1852


@pytest.mark.parametrize("alt_ft", [1000, 5000, 20000, 45000])
def test_over_flat_ground_the_limit_is_the_known_horizon(alt_ft):
    table = compute(0.5, 0.5, flat())
    assert table.shape == (90, 360)
    # Both sides of the 100 nm looked at; 0.3 nm is the 100 m samples and the rounding.
    assert abs(table[list(ALTITUDES_FT).index(alt_ft)] / 10 - smooth_earth_nm(alt_ft)).max() < 0.3


def test_a_ridge_cuts_off_what_is_below_its_line_and_nothing_else():
    def tile(lat, lon):
        data = np.zeros((SIDE, SIDE), ">i2")
        if lon == 0:
            data[:, 3000:3010] = 500  # a north-south wall in the east, 0.333 degrees (20 nm) away
        return data

    table = compute(0.5, 0.5, tile)
    wall_nm = (3000 / 3600 - 0.5) * 60
    # Its top is 500 m up at 20 nm, seen from 30 m. A line over it passes each height farther out.
    earth = 3440.065 * 1852 * 4 / 3
    slope = 470 / (wall_nm * 1852) - wall_nm * 1852 / (2 * earth)
    for alt_ft in (3000, 10000, 40000):
        beyond = earth * (math.sqrt(slope ** 2 + 2 * (alt_ft * 0.3048 - 30) / earth) - slope) / 1852
        assert reach(table, alt_ft, 90) == pytest.approx(beyond, abs=0.4)
    assert reach(table, 1000, 90) == pytest.approx(wall_nm, abs=0.3)  # below the top: ends at the wall
    assert reach(table, 3000, 270) == pytest.approx(smooth_earth_nm(3000), abs=0.3)  # the open side
    assert (np.diff(table.astype(int), axis=0) >= 0).all()  # higher is never seen less far


def test_a_radar_on_a_hill_sees_down_into_the_valley():
    def tile(lat, lon):
        data = np.zeros((SIDE, SIDE), ">i2")
        if (lat, lon) == (0, 0):
            data[1795:1806, 1795:1806] = 1000
        return data

    # 500 ft is far below the hill, but in sight beyond it.
    assert reach(compute(0.5, 0.5, tile), 500, 0) > 95


def test_the_ground_joins_up_over_tile_edges_and_the_date_line():
    asked = set()

    def tile(lat, lon):
        asked.add((lat, lon))
        return np.full((SIDE, SIDE), 100, ">i2")

    table = compute(-0.001, 179.999, tile)
    assert {(-1, 179), (0, 179), (-1, -180), (0, -180)} <= asked
    assert np.ptp(table[9].astype(int)) <= 2


def test_gaps_in_the_data_count_as_sea():
    assert (compute(0.5, 0.5, flat(-32768)) == compute(0.5, 0.5, flat(0))).all()


def test_an_unreadable_tile_is_not_taken_for_sea(monkeypatch, tmp_path):
    monkeypatch.setattr(terrain, "_download_tile", lambda lat, lon: None)
    with pytest.raises(TileMissing):
        compute(0.5, 0.5)
    broken = tmp_path / "N00E000.hgt.gz"
    monkeypatch.setattr(terrain, "_download_tile", lambda lat, lon: broken)
    for content in (b"not gzip", gzip.compress(b"\0\0" * 7), gzip.compress(b"\0" * 5000)[:-9]):
        broken.write_bytes(content)
        with pytest.raises(TileMissing):
            horizon.read_tile(0, 0)


def settle(store):
    for _ in range(500):
        if store._worker is None:
            return
        time.sleep(0.01)
    raise AssertionError("the worker did not finish")


def table_of(tenths):
    return np.full((90, 360), tenths, np.uint16)


def test_radars_are_worked_out_once_and_kept(tmp_path):
    calls = []

    def work_out(lat, lon):
        calls.append((lat, lon))
        return (np.arange(1, 91)[:, None] * 10 * np.ones((1, 360))).astype(np.uint16)

    radars = [(1, 51.0, 0.0), (2, 52.0, 0.0)]
    store = Horizons(tmp_path, work_out)
    assert store.at(radars, 1000) == {"alt_ft": 1000, "ranges": {}, "left": 2, "failed": 0}
    settle(store)
    answer = store.at(radars, 1499)
    assert (answer["alt_ft"], answer["left"], answer["ranges"][2]) == (1000, 0, [2] * 360)
    assert store.at(radars, 90_000)["alt_ft"] == 45_000

    again = Horizons(tmp_path, work_out)
    assert again.at(radars, 500)["left"] == 0
    # 100 m away is the same place; a kilometre away is not, and the old place goes.
    assert again.at([(1, 51.0009, 0.0), (2, 52.0, 0.0)], 500)["left"] == 0
    assert again.at([(1, 51.01, 0.0), (2, 52.0, 0.0)], 500)["left"] == 1
    settle(again)
    assert calls == [(51.0, 0.0), (52.0, 0.0), (51.01, 0.0)]
    assert sorted(path.name for path in tmp_path.iterdir()) == [
        "radar_horizon_v2_51.01000_0.00000.bin.gz", "radar_horizon_v2_52.00000_0.00000.bin.gz"]


def test_missing_ground_is_told_and_tried_again_later(tmp_path, monkeypatch):
    answers = [TileMissing("N51E000"), table_of(50)]

    def work_out(lat, lon):
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    store = Horizons(tmp_path, work_out)
    store.at([(1, 51.0, 0.0)], 1000)
    settle(store)
    assert store.at([(1, 51.0, 0.0)], 1000) == {"alt_ft": 1000, "ranges": {}, "left": 1, "failed": 1}
    settle(store)
    assert len(answers) == 1  # not at once
    monkeypatch.setattr(horizon, "_RETRY_S", 0.0)
    store.at([(1, 51.0, 0.0)], 1000)
    settle(store)
    assert store.at([(1, 51.0, 0.0)], 1000) == {"alt_ft": 1000, "ranges": {1: [5] * 360}, "left": 0, "failed": 0}


def test_one_worker_however_many_ask_and_a_broken_file_is_replaced(tmp_path):
    (tmp_path / "radar_horizon_v2_51.00000_0.00000.bin.gz").write_bytes(b"broken")
    go = threading.Event()
    calls = []

    def work_out(lat, lon):
        calls.append(lat)
        go.wait(5)
        return table_of(10)

    store = Horizons(tmp_path, work_out)
    for _ in range(5):
        assert store.at([(1, 51.0, 0.0)], 500)["left"] == 1
    go.set()
    settle(store)
    assert calls == [51.0]
    assert Horizons(tmp_path, work_out).at([(1, 51.0, 0.0)], 500)["left"] == 0


def test_the_endpoint_asks_for_located_radars_only(monkeypatch):
    def row(radar, **changes):
        return {"id": radar, "confirmed": True, "ghost_of": None, "place": {"lat": 51.0, "lon": 0.0, "source": "pin"}, **changes}

    class Tracks:
        def overview(self):
            return [row(1), row(2, confirmed=False), row(3, ghost_of=1), row(4, place={"lat": None, "lon": None, "source": "fits"})]

    class Store:
        def at(self, radars, alt_ft):
            return {"asked": radars, "alt_ft": alt_ft}

    monkeypatch.setattr(api, "_tracks", Tracks())
    monkeypatch.setattr(api, "horizons", Store())
    monkeypatch.setattr(api.config, "TERRAIN_ENABLED", True)
    assert asyncio.run(api.get_horizons(alt_ft=3000)) == {"asked": [(1, 51.0, 0.0)], "alt_ft": 3000}
    monkeypatch.setattr(api.config, "TERRAIN_ENABLED", False)
    with pytest.raises(HTTPException) as refused:
        asyncio.run(api.get_horizons(alt_ft=3000))
    assert refused.value.status_code == 503


def test_files_of_an_earlier_calculation_are_not_used_and_go(tmp_path):
    old = tmp_path / "radar_horizon_v1_51.00000_0.00000.bin.gz"
    old.write_bytes(gzip.compress(table_of(10).tobytes()))
    other = tmp_path / "grid_1.bin.gz"
    other.write_bytes(b"not ours")
    store = Horizons(tmp_path, lambda lat, lon: table_of(20))
    assert store.at([(1, 51.0, 0.0)], 500)["left"] == 1
    settle(store)
    assert store.at([(1, 51.0, 0.0)], 500)["ranges"][1][0] == 2
    assert not old.exists() and other.exists()


def test_only_files_of_the_earlier_calculation_go_and_one_that_cannot_is_no_error(tmp_path, monkeypatch):
    names = ["radar_horizon_v1_51.00000_-0.50000.bin.gz", "radar_horizon_backup.bin.gz", "radar_horizon_v1_manual.bin.gz",
             "radar_horizon_v3_51.00000_0.00000.bin.gz"]
    for name in names:
        (tmp_path / name).write_bytes(b"")
    store = Horizons(tmp_path, lambda lat, lon: table_of(20))
    store._tables, store._wanted = {}, []
    real = horizon.Path.unlink

    def refuse(path, missing_ok=False):
        raise PermissionError("read-only")
    monkeypatch.setattr(horizon.Path, "unlink", refuse)
    store._forget_unused()
    monkeypatch.setattr(horizon.Path, "unlink", real)
    store._forget_unused()
    assert [name for name in names if (tmp_path / name).exists()] == names[1:]


def test_which_aircraft_a_radar_has_in_clear_sight(tmp_path):
    table = np.zeros((len(ALTITUDES_FT), 360), "<u2")
    table[5, :] = 500          # 50 nm at 3,000 ft
    table[-1, :] = 2500
    table[5, 90] = 100         # a hill in the east
    store = Horizons(tmp_path, lambda lat, lon: table)
    aircraft = {"near": (51.5, 0.0, 3100), "far": (52.0, 0.0, 3100), "hill": (51.0, 0.5, 3100), "low": (51.5, 0.0, 2900),
                "ground": (51.0, 0.0, 0), "above the table": (54.0, 0.0, 60_000)}
    assert store.seen_from((51.0, 0.0), aircraft) is None
    assert store._worker is None                      # asking does not start the work
    store.at([(1, 51.0, 0.0)], 500)
    settle(store)
    assert store.seen_from((51.0, 0.0), aircraft) == ["near", "above the table"]

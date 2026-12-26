"""Wind from aircraft replies: the sums on made-up traffic, what the state hands over, and what is kept."""
import math
import sqlite3

import numpy as np
import pytest

import aircraft_state as state
import wind
import wind_record
from tests.test_flight_details import _bits, comm_b
from tests.test_live_values_expire import KEY, Receiver, all_call

HERE = (51.5, 0.2)
rng = np.random.default_rng(3)


def traffic(true_wind, declination=11.0, aircraft=60, headings=(0, 360), errors=None, first=0, noise=1.0, t0=0.0):
    """Rows as wind_values gives them: aircraft crossing two cells at 36,000 ft for ten minutes."""
    rows = []
    for i in range(aircraft):
        heading, mach = rng.uniform(*headings), 0.78
        tas = 661.47 * mach * math.sqrt(218.15 / 288.15)  # -55 C
        own = 0.0 if errors is None else errors[i]
        lat, lon = 51.0 + rng.uniform(0, 1), rng.uniform(0, 3)
        for minute in range(10):
            east = tas * math.sin(math.radians(heading)) + true_wind[0] + rng.normal(0, noise)
            north = tas * math.cos(math.radians(heading)) + true_wind[1] + rng.normal(0, noise)
            rows.append((t0 + 60.0 * minute, first + i, lat, lon, 36000, math.degrees(math.atan2(east, north)) % 360,
                         math.hypot(east, north), tas, (heading - declination - own) % 360, mach))
    return rows


def test_wind_temperature_and_the_shared_heading_error_are_found():
    model = wind.Model(*HERE)
    cells = wind.process(model, traffic((60, -25)))
    assert model.known and model.shared[0] + 0.3 * model.shared[1] == pytest.approx(11, abs=0.4)
    assert {c[:3] for c in cells} == {(18, 51, 0), (18, 51, 1)}
    for cell in cells:
        assert cell[3:5] == (pytest.approx(60, abs=2), pytest.approx(-25, abs=2))
        assert cell[5] == pytest.approx(-55, abs=0.2) and cell[6] > 20 and cell[8] == 0


def test_an_aircrafts_own_error_is_remembered():
    errors = rng.normal(0, 1.5, 60)
    errors[0] = 3.0
    model = wind.Model(*HERE)
    for block in range(3):
        wind.process(model, traffic((60, -25), errors=errors, t0=1800.0 * block))
    assert model.aircraft[0][0] == pytest.approx(3.0, abs=0.7)
    # Alone in another half hour it still gives the right wind, but says it is one aircraft.
    (cell, *_) = wind.process(model, traffic((-40, 10), aircraft=1, errors=errors, t0=9000.0))
    assert cell[3:5] == (pytest.approx(-40, abs=9), pytest.approx(10, abs=9)) and cell[6] == 1 and cell[8] == 1


def test_nothing_is_published_while_all_fly_the_same_way():
    model = wind.Model(*HERE)
    assert wind.process(model, traffic((60, -25), headings=(88, 92))) == [] and not model.known


def test_one_way_traffic_is_less_certain_unless_aircraft_cross_nearby():
    model = wind.Model(*HERE)
    wind.process(model, traffic((60, -25)))
    one_way = traffic((60, -25), headings=(88, 92), t0=1800.0)
    assert all(c[8] for c in wind.process(model, one_way))
    higher = [(t, i, lat, lon, 30000, *rest) for t, i, lat, lon, _, *rest in traffic((50, -20), first=500, t0=1800.0)]
    assert not any(c[8] for c in wind.process(model, one_way + higher))


def test_a_misread_reply_changes_neither_wind_nor_temperature():
    good = traffic((60, -25), aircraft=6)
    bad = [(*row[:7], tas, row[8], mach) for row in traffic((60, -25), aircraft=2, first=70)
           for tas, mach in ((288, 0.776), (452, 0.232))]
    model = wind.Model(*HERE)
    wind.process(model, traffic((60, -25), first=100))
    assert wind.process(model, good + bad) == wind.process(model, good)


def test_the_median_of_each_cell():
    values, cell = np.array([5.0, 1, 9, 2, 7]), np.array([0, 0, 0, 1, 1])
    assert wind._median(values, np.array([1.0, 1, 1, 0.2, 1]), cell).tolist() == [5, 7]


def test_no_values_give_no_cells():
    assert wind.process(wind.Model(*HERE), []) == []


def _track_and_turn(roll=0.0, track=90, gs=480, tas=450):
    return comm_b(_bits((1, 1, 1), (2, 11, round(roll * 256 / 45) % 1024), (12, 12, 1), (13, 23, round(track * 512 / 90)),
                        (24, 24, 1), (25, 34, gs // 2), (35, 35, 1), (36, 45, 0), (46, 46, 1), (47, 56, tas // 2)))


def _heading_and_speed(heading=88, ias=272, mach=0.78):
    return comm_b(_bits((1, 1, 1), (2, 12, round(heading * 512 / 90)), (13, 13, 1), (14, 23, ias),
                        (24, 24, 1), (25, 34, round(mach * 250)), (35, 35, 1), (36, 45, 0), (46, 46, 1), (47, 56, 0)))


@pytest.mark.skipif(not state._NATIVE_DECODE, reason="native library unavailable")
@pytest.mark.parametrize("change, given", [
    ({}, True), ({"roll": 10}, False), ({"gap": 4}, False), ({"mlat": True}, False), ({"old_place": True}, False)])
def test_what_the_state_hands_over(monkeypatch, change, given):
    receiver = Receiver(monkeypatch, "beast")
    receiver.hear(all_call())
    receiver.hear(_track_and_turn(roll=change.get("roll", 0)))
    receiver.wait(change.get("gap", 1))
    receiver.hear(_heading_and_speed())
    now = receiver.wall
    ac = receiver.state._aircraft[KEY]
    ac.lat, ac.lon, ac.altitude, ac.last_pos_ts, ac._alt_ts = 51.2, 0.4, 36000, now - 2, now - 1
    if change.get("old_place"):
        ac.last_pos_ts = now - 20
    ac._pos_source = "mlat" if change.get("mlat") else "adsb"
    monkeypatch.setattr(state, "_pos_reliable", lambda _: True)
    monkeypatch.setattr(state, "_alt_baro_reliable", lambda _: True)
    values = receiver.state.wind_values(0.0, now)
    assert len(values) == given
    if given:
        assert values[0][1:5] == (int(KEY, 16), 51.2, 0.4, 36000)
        assert values[0][5:] == (pytest.approx(90, abs=.2), 480, 450, pytest.approx(88, abs=.2), pytest.approx(.78, abs=.005))
        assert receiver.state.wind_values(now, now + 1) == []  # each pair once


class _State:
    def __init__(self):
        self.next = []

    def wind_values(self, since, now):
        out, self.next = self.next, []
        return out


def test_the_recorder_ends_each_half_hour_once():
    recorder, source = wind.WindRecorder(), _State()
    recorder.start(None, HERE)
    source.next = traffic((60, -25))
    assert recorder.collect(source, 1000.0) is None
    assert recorder.status()["aircraft_now"] == 60 and recorder.status()["ready_ts"] == 1800
    source.next = [(1801.0, *traffic((60, -25), aircraft=1)[0][1:])]
    ts, rows = recorder.collect(source, 1805.0)
    assert ts == 0 and len(rows) == 600 and len(recorder.finish(ts, rows)) == 2
    assert recorder.status()["last"] == {"ts": 0, "aircraft": 60, "learned": True}
    assert recorder.collect(source, 1815.0) is None and len(recorder.rows) == 1
    assert not recorder.moved((51.9, 0.2)) and recorder.moved((53.0, 0.2))


def test_saved_and_read_back(monkeypatch):
    conn = sqlite3.connect(":memory:")
    wind_record.ensure_schema(conn)
    assert wind_record.load(conn) is None and wind_record.times(conn) == [] and wind_record.cells(conn, None) == (None, [])
    model = wind.Model(*HERE)
    cells = wind.process(model, traffic((60, -25)))
    for ts in (0, 1800, 5400):
        wind_record.save(conn, ts, cells, model, range(60))
    assert wind_record.times(conn) == [0, 1800, 5400]
    ts, found = wind_record.cells(conn, None)
    assert ts == 5400 and len(found) == 2 and found[0]["east"] == cells[0][3]
    again = wind_record.load(conn)
    assert again.shared == pytest.approx(model.shared) and again.known and again.aircraft == model.aircraft
    monkeypatch.setattr(wind_record.time, "time", lambda: 30 * 86400 + 1800)
    wind_record.prune(conn)
    assert wind_record.times(conn) == [1800, 5400] and len(wind_record.load(conn).aircraft) == 60
    wind_record.clear_learned(conn)
    assert wind_record.load(conn) is None and wind_record.times(conn) == [1800, 5400]


def test_directions_are_where_the_wind_comes_from():
    from wind_api import _public
    cell = dict(band=18, lat=51, lon=-1, temperature=-55.0, aircraft=4, spread=3.0, weak=0)
    assert [(_public({**cell, "east": e, "north": n})["from"], _public({**cell, "east": e, "north": n})["speed"])
            for e, n in ((50, 0), (0, 50), (-30, 0), (0, -30))] == [(270, 50), (180, 50), (90, 30), (0, 30)]
    assert _public({**cell, "east": 1, "north": 1})["lon"] == -1.5 and _public({**cell, "east": 1, "north": 1})["height"] == 36000


def test_a_half_hour_that_could_not_be_saved_is_saved_later(monkeypatch):
    import asyncio
    import main

    class Stop(BaseException):
        pass

    clock, saved, tries = [0.0], [], []

    async def sleep(_):
        clock[0] += 600
        if clock[0] > 6000:
            raise Stop

    def save(ts, cells, model, icaos):
        tries.append(ts)
        if len(tries) == 1:
            raise sqlite3.OperationalError("database is locked")
        saved.append((ts, len(cells), len(icaos)))

    source = type("Source", (), {"wind_values": lambda self, since, now: traffic((60, -25), aircraft=20, t0=now)})()
    monkeypatch.setattr(main.asyncio, "sleep", sleep)
    monkeypatch.setattr(main.time, "time", lambda: clock[0])
    monkeypatch.setattr(main, "state", source)
    monkeypatch.setattr(wind, "recorder", wind.WindRecorder())
    monkeypatch.setattr(main.stats_db, "load_wind_model", lambda: None)
    monkeypatch.setattr(main.stats_db, "save_wind", save)
    monkeypatch.setattr(main.config, "RECEIVER_LAT", HERE[0])
    monkeypatch.setattr(main.config, "RECEIVER_LON", HERE[1])
    with pytest.raises(Stop):
        asyncio.run(main._wind_loop())
    assert tries == [0, 0, 1800, 3600] and [row[0] for row in saved] == [0, 1800, 3600]
    assert all(cells == 2 and aircraft == 20 for _, cells, aircraft in saved)


def test_the_page_gets_its_readings(monkeypatch):
    import asyncio
    import json
    import wind_api

    # As the server sends it: only plain values can be written as JSON.
    get = lambda ts=None: json.loads(json.dumps(asyncio.run(wind_api.wind(ts))))  # noqa: E731
    recorder = wind.WindRecorder()
    monkeypatch.setattr(wind_api, "recorder", recorder)
    monkeypatch.setattr(wind_api.config, "RECEIVER_LAT", HERE[0])
    monkeypatch.setattr(wind_api.config, "RECEIVER_LON", HERE[1])
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    wind_record.ensure_schema(conn)
    monkeypatch.setattr(wind_api.stats_db, "_connect", lambda: conn)

    assert get()["status"]["on"] is False
    recorder.start(None, HERE)
    answer = get()
    assert answer["ts"] is None and answer["cells"] == [] and answer["status"]["learned"] is False
    wind_record.save(conn, 1800, recorder.finish(1800, traffic((60, -25))), recorder.model, range(60))
    answer = get()
    assert answer["ts"] == 1800 and len(answer["cells"]) == 2 and answer["receiver"] == list(HERE)
    assert answer["status"]["learned"] is True and answer["status"]["last"]["learned"] is True
    assert get(0)["cells"] == [] and asyncio.run(wind_api.wind_times()) == {"times": [1800]}

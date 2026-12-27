"""What an aircraft last said is shown for 60 s, however long it keeps answering radars."""
import math

import pytest

import aircraft_state as state
import main

ICAO = 0x40621D
KEY = "40621D"
TICKS = 12_000_000
READINGS = ("lat", "lon", "range_nm", "altitude", "gs", "track", "vertical_rate_fpm", "geom_rate", "squawk")


# ---- frames built from the DO-260B / Annex 10 layouts, not with the code under test ----

def _crc(data):
    value = 0
    for byte in data:
        value ^= byte << 16
        for _ in range(8):
            value = (value << 1) ^ (0x1FFF409 if value & 0x800000 else 0)
    return value


def squitter(me):
    head = bytes([17 << 3 | 5]) + ICAO.to_bytes(3, "big") + me.to_bytes(7, "big")
    return head + _crc(head).to_bytes(3, "big")


def all_call():
    head = bytes([11 << 3 | 5]) + ICAO.to_bytes(3, "big")
    return head + _crc(head).to_bytes(3, "big")


def identity_reply(field):
    head = bytes([5 << 3, 0]) + field.to_bytes(2, "big")
    return head + (_crc(head) ^ ICAO).to_bytes(3, "big")


def _position(tc, lat, lon, odd, upper, surface):
    span = 90 if surface else 360
    zones = math.floor(2 * math.pi / math.acos(
        1 - (1 - math.cos(math.pi / 30)) / math.cos(math.radians(lat)) ** 2)) - odd
    north, east = span / (60 - odd), span / zones
    y, x = (round(2 ** 17 * (value % size) / size) & 0x1FFFF for value, size in ((lat, north), (lon, east)))
    return squitter(tc << 51 | upper << 36 | odd << 34 | y << 17 | x)


def airborne(lat, lon, odd, feet):
    n = (feet + 1000) // 25
    return _position(11, lat, lon, odd, (n >> 4) << 5 | 1 << 4 | n & 15, False)


def surface(lat, lon, odd, movement, track=None):
    direction = 1 << 7 | round(track * 128 / 360) if track is not None else 0
    return _position(7, lat, lon, odd, movement << 8 | direction, True)


def velocity(east, north, rate, barometric=True):
    return squitter(19 << 51 | 1 << 48 | (east < 0) << 42 | (abs(east) + 1) << 32 | (north < 0) << 31
                    | (abs(north) + 1) << 21 | barometric << 20 | (rate < 0) << 19 | (abs(rate) // 64 + 1) << 10)


class Receiver:
    def __init__(self, monkeypatch, mode):
        self.wall, self.mono = 1_790_000_000.0, 5000.0
        for name, value in dict(INGEST_MODE=mode, RECEIVER_LAT=52.0, RECEIVER_LON=4.0, MAX_RANGE_NM=300).items():
            monkeypatch.setattr(state.config, name, value)
        monkeypatch.setattr(state.time, "time", lambda: self.wall)
        monkeypatch.setattr(state.time, "monotonic", lambda: self.mono)
        self.state = state.AircraftState()

    def wait(self, seconds):
        self.wall += seconds
        self.mono += seconds

    def hear(self, raw):
        self.state.process_message(dict(raw=raw, signal=60, timestamp=int(self.mono * TICKS),
                                        received_wall=self.wall, received_mono=self.mono))

    def json(self, **row):
        self.state.update_from_json([dict(hex=KEY.lower(), type="adsb_icao", seen=0) | row], self.wall, int(self.mono))

    def shown(self):
        live = self.state.get_aircraft_live(KEY)
        entry, = self.state.get_snapshot()["aircraft"]
        shared = live.keys() - {"signal", "adsb_age_s", "adsb_position_heard"}  # these last are for the aircraft locator alone
        assert {k: live[k] for k in shared} == {k: entry[k] for k in shared}
        return live


@pytest.fixture(params=["native", "fallback"])
def beast(request, monkeypatch):
    if request.param == "native" and not state._NATIVE_DECODE:
        pytest.skip("native library unavailable")
    monkeypatch.setattr(state, "_NATIVE_DECODE", request.param == "native")
    return Receiver(monkeypatch, "beast")


def _fly(receiver, feet=30000, east=400, north=0, rate=1920):
    for i in range(6):
        receiver.hear(all_call())
        receiver.hear(airborne(52.3 + i * 1e-4, 4.5, i % 2, feet))  # an identical frame would be ignored
        receiver.hear(velocity(east, north, rate))
        receiver.wait(0.5)


def test_values_go_when_only_radar_replies_are_heard(beast):
    _fly(beast)
    beast.hear(identity_reply(0x0808))
    start = beast.shown()
    assert start["lat"] == pytest.approx(52.3, abs=1e-3) and start["altitude"] == 30000
    assert (start["gs"], start["track"], start["vertical_rate_fpm"]) == (400, 90, 1920)
    assert start["squawk"] and start["pos_confident"]

    for _ in range(11):
        beast.wait(5)
        beast.hear(all_call())
    still = beast.shown()
    assert {name: still[name] for name in READINGS} == {name: start[name] for name in READINGS}

    beast.wait(6)
    beast.hear(all_call())
    gone = beast.shown()
    assert {name: gone[name] for name in READINGS} == dict.fromkeys(READINGS)
    assert not gone["pos_confident"] and gone["last_pos_age"] > 60
    assert beast.state.get_snapshot()["aircraft"][0]["callsign"] is None
    # The visit still records what was heard.
    assert beast.state._aircraft[KEY].squawk == start["squawk"]

    _fly(beast, rate=-640)
    assert (beast.shown()["gs"], beast.shown()["vertical_rate_fpm"]) == (400, -640)


def test_a_wall_clock_correction_does_not_age_values(beast):
    _fly(beast)
    beast.wall += 3600
    assert beast.shown()["gs"] == 400
    beast.wall -= 7200
    beast.wait(61)
    beast.hear(all_call())
    assert beast.shown()["gs"] is None


@pytest.mark.parametrize("movement, knots", [
    (0, None), (1, 0), (2, 0.125), (8, 0.875), (9, 1), (12, 1.75), (13, 2), (38, 14.5), (39, 15), (93, 69),
    (94, 70), (108, 98), (109, 100), (123, 170), (124, 175), (125, None), (127, None),
])
def test_a_taxiing_aircraft_reports_its_taxi_speed(beast, movement, knots):
    _fly(beast, feet=200, east=130, rate=-640)
    assert beast.shown()["vertical_rate_fpm"] == -640 and not beast.shown()["on_ground"]
    beast.hear(surface(52.3, 4.5, 0, movement, 270))
    row = beast.shown()
    assert (row["on_ground"], row["altitude"], row["gs"], row["track"]) == (True, 0, knots, 270)
    assert row["vertical_rate_fpm"] is row["geom_rate"] is None

    beast.wait(1)
    beast.hear(surface(52.3, 4.5, 1, movement))
    assert beast.shown()["track"] is None  # no track in this report

    beast.wait(30)
    _fly(beast, feet=800, east=150, rate=1920)
    row = beast.shown()
    assert (row["on_ground"], row["altitude"], row["gs"]) == (False, 800, 150)


def test_an_aircraft_first_heard_on_the_ground_has_a_dated_altitude(beast):
    beast.hear(surface(52.3, 4.5, 0, 39, 90))
    beast.wait(7)
    beast.hear(all_call())
    row = beast.shown()
    assert (row["altitude"], row["last_alt_age"], row["on_ground"]) == (0, 7, True)


def test_trails_do_not_repeat_an_old_position(monkeypatch):
    recorded = []
    monkeypatch.setattr(main.track_store, "record", lambda **point: recorded.append(point["now"]))
    row = dict(icao=KEY, bearing_deg=1, range_nm=2, lat=52, lon=4, pos_confident=True)
    for age in (0, 15, 16, 59):
        main._record_track_point(row | dict(last_pos_age=age), age)
    assert recorded == [0, 15]


FULL = dict(lat=52.3, lon=4.5, seen_pos=0, alt_baro=30000, gs=400, track=90, baro_rate=1800, geom_rate=1750,
            squawk="1234", tas=410, mag_heading=88, mach=0.8, nav_altitude_mcp=32000, nic=8)


def test_readsb_mode_drops_what_readsb_dropped(monkeypatch):
    receiver = Receiver(monkeypatch, "readsb")
    receiver.json(**FULL)
    row = receiver.shown()
    assert (row["gs"], row["squawk"], row["airspeed_kts"], row["airspeed_type"], row["selected_alt"]) == (
        400, "1234", 410, "TAS", 32000)
    receiver.wait(1)
    receiver.json()
    row = receiver.shown()
    fields = READINGS + ("airspeed_kts", "airspeed_type", "heading_deg", "mach", "selected_alt", "nic")
    assert {name: row[name] for name in fields} == dict.fromkeys(fields)
    receiver.wait(1)
    receiver.json(**FULL)
    assert receiver.shown()["squawk"] == "1234"


def test_readsb_mode_keeps_showing_an_unchanged_squawk(monkeypatch):
    receiver = Receiver(monkeypatch, "readsb")
    for _ in range(30):
        receiver.wait(5)
        receiver.json(**FULL)
    assert receiver.shown()["squawk"] == "1234"


def test_hybrid_mode_expires_json_values_when_the_json_stops(monkeypatch):
    receiver = Receiver(monkeypatch, "hybrid")
    receiver.json(**FULL)
    for _ in range(13):
        assert receiver.shown()["gs"] == 400
        receiver.wait(4.6)
        receiver.hear(all_call())
    receiver.wait(2)
    row = receiver.shown()
    fields = READINGS + ("airspeed_kts", "heading_deg", "mach", "selected_alt", "nic")
    assert {name: row[name] for name in fields} == dict.fromkeys(fields)


@pytest.mark.parametrize("mode", ["readsb", "hybrid"])
def test_readsb_type_details_come_from_the_type_table(monkeypatch, mode):
    receiver = Receiver(monkeypatch, mode)
    monkeypatch.setitem(state.enrichment.db._type_info, "A320", {"name": "AIRBUS A-320", "desc": "L2J", "wtc": "M"})
    receiver.json(t="A320", category="A3")
    row = receiver.shown()
    assert (row["type_full_name"], row["type_category"], row["wtc"]) == ("AIRBUS A-320", "L2J", "M")


def test_stored_emitter_categories_are_replaced(tmp_path, monkeypatch):
    monkeypatch.setattr(state.config, "DB_PATH", tmp_path / "category.db")
    db = main.stats_db.__class__()
    with db._connect() as conn:
        conn.executemany(
            "INSERT INTO aircraft_registry (icao, first_seen, last_seen, type_code, type_category) VALUES (?, 1, 1, ?, ?)",
            [("1", "EC35", "A7"), ("2", None, "A3"), ("3", "A320", "L2J"), ("4", "GLID", None)])
    assert db.fix_emitter_categories({"EC35": {"desc": "H2T"}}.get) == 2
    with db._connect() as conn:
        assert [r[0] for r in conn.execute("SELECT type_category FROM aircraft_registry ORDER BY icao")] == [
            "H2T", None, "L2J", None]

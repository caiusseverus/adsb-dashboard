"""Readsb may supply a usable coverage tag without dating its altitude measurement."""
import asyncio
import io
from types import SimpleNamespace

import pytest

import aircraft_state as state
import main
from radar_core import protocol
from radar_core.client import RadarCoreClient

ICAO = "40621D"
DIRECT = bytes.fromhex("8D40621D58C386435CC412692AD6")


def row(**changes):
    return dict(hex=ICAO.lower(), type="adsb_icao", lat=52.1, lon=4.1,
                seen=0, seen_pos=0, alt_baro=35000) | changes


@pytest.fixture
def receiver(monkeypatch):
    monkeypatch.setattr(state.config, "INGEST_MODE", "readsb")
    monkeypatch.setattr(state.config, "RECEIVER_LAT", 52)
    monkeypatch.setattr(state.config, "RECEIVER_LON", 4)
    monkeypatch.setattr(state.config, "POS_FRESH_S", 15)
    monkeypatch.setattr(state.config, "ALT_FRESH_S", 20)
    clock = [100.0]
    # Receipt stamps below share the process monotonic timeline.
    monkeypatch.setattr(state.time, "time", lambda: clock[0])
    monkeypatch.setattr(state.time, "monotonic", lambda: 400 + clock[0])
    return state.AircraftState(), clock


@pytest.mark.parametrize("mode", ["readsb", "hybrid"])
@pytest.mark.parametrize("value", [35000, "ground"])
def test_readsb_visibility_coverage_and_strict_radar_are_independent(receiver, monkeypatch, mode, value):
    dashboard, clock = receiver
    monkeypatch.setattr(state.config, "INGEST_MODE", mode)
    for now, count in [(100, 1), (115, 2), (130, 3)]:
        clock[0] = now
        dashboard.update_from_json([row(alt_baro=value, messages=count, gs=150 + count)], now, count)
    altitude = 0 if value == "ground" else 35000
    live = dashboard.get_aircraft_live(ICAO)
    snapshot, = dashboard.get_snapshot()["aircraft"]
    for ac in (live, snapshot):
        assert (ac["altitude"], ac["last_alt_age"], ac["altitude_cached_readsb"]) == (altitude, None, True)
        assert (ac["lat"], ac["lon"]) == (52.1, 4.1)
        assert main._coverage_altitude(ac) == altitude
        assert main._coverage_altitude(ac | {"last_pos_age": 16.0}) is None
    assert dashboard.get_positions_snapshot()[0]["altitude"] == altitude
    assert dashboard.get_positions_snapshot(for_radar=True)[0]["altitude"] is None

    clock[0] = 131
    dashboard.update_from_json([row(alt_baro=None, messages=4)], 131, 4)
    live = dashboard.get_aircraft_live(ICAO)
    assert live["altitude"] is None and not live["altitude_cached_readsb"]
    assert main._coverage_altitude(live) is None


def test_readsb_seen_only_updates_aircraft_timestamp(receiver):
    dashboard, clock = receiver
    for now, seen in [(100, 4), (107, 11), (112, None)]:
        clock[0] = now
        dashboard.update_from_json([row(seen=seen, messages=9)], now, 50)
    ac = dashboard._aircraft[ICAO]
    assert ac.first_seen == ac.last_seen == 96
    dashboard.update_from_json([row(seen=3, messages=10)], 114, 51)
    assert ac.last_seen == 111 and not ac.last_alt_ts


def beast(now):
    return dict(raw=DIRECT, signal=50, timestamp=120, received_wall=now, received_mono=400+now)


def test_hybrid_altitude_ownership_and_fallback(receiver, monkeypatch):
    dashboard, clock = receiver
    monkeypatch.setattr(state.config, "INGEST_MODE", "hybrid")
    dashboard.process_message(beast(100))
    for now, seen, cached in [(102, 4, 30000), (105, 0, 32000), (110, 0, None)]:
        clock[0] = now
        dashboard.update_from_json([row(seen=seen, alt_baro=cached)], now, now)
        live = dashboard.get_aircraft_live(ICAO)
        assert (live["altitude"], live["last_alt_age"]) == (38000, now - 100)
        assert not live["altitude_cached_readsb"]
        assert dashboard.get_positions_snapshot(for_radar=True)[0]["altitude"] == 38000

    clock[0] = 121
    dashboard.update_from_json([row(seen=0, alt_baro=36000)], 121, 121)
    live = dashboard.get_aircraft_live(ICAO)
    assert live["altitude"] == main._coverage_altitude(live) == 36000
    assert live["last_alt_age"] is None
    assert dashboard.get_positions_snapshot(for_radar=True)[0]["altitude"] is None


async def one_cycle(runner, monkeypatch):
    cycles = 0

    async def tick(_):
        nonlocal cycles
        if cycles:
            raise asyncio.CancelledError
        cycles += 1

    monkeypatch.setattr(main, "asyncio", SimpleNamespace(sleep=tick, to_thread=asyncio.to_thread))
    with pytest.raises(asyncio.CancelledError):
        await runner()


@pytest.mark.asyncio
async def test_hires_writer_keeps_readsb_altitude_tags(receiver, monkeypatch):
    dashboard, _ = receiver
    dashboard.update_from_json([row(messages=1)], 99, 1)
    dashboard.update_from_json([row(messages=100)], 100, 100)
    samples = []
    monkeypatch.setattr(main, "state", dashboard)
    monkeypatch.setattr(main.hires_buffer, "record", samples.extend)
    await one_cycle(main._hires_writer, monkeypatch)
    sample, = samples
    assert (sample[1], sample[4]) == (ICAO, 35000)


@pytest.mark.asyncio
async def test_radar_sender_clears_expired_altitude_without_retimestamping_position(receiver, monkeypatch):
    dashboard, clock = receiver
    monkeypatch.setattr(state.config, "INGEST_MODE", "hybrid")
    dashboard.process_message(beast(80))
    dashboard.update_from_json([row()], 100, 1)

    client = RadarCoreClient("/unused")
    monkeypatch.setattr(main, "state", dashboard)
    monkeypatch.setattr(main, "_radar_core_client", client)
    monkeypatch.setattr(main, "_radar_core_position_last_sent", {})
    monkeypatch.setattr(main, "_radar_core_position_sent", 0)
    await one_cycle(main._radar_core_position_loop, monkeypatch)
    wire = io.BytesIO()
    assert client._drain_pending_positions(wire, 1) == 1
    wire.seek(0)
    assert protocol.dispatch(protocol.read_frame(wire))["al"] == 38000

    clock[0] = 101
    await one_cycle(main._radar_core_position_loop, monkeypatch)
    wire = io.BytesIO()
    assert client._drain_pending_positions(wire, 1) == 1
    wire.seek(0)
    frame = protocol.dispatch(protocol.read_frame(wire))
    assert (frame["al"], frame["ts"]) == (None, 100)


def test_readsb_backwards_wall_clock_with_advancing_source_keeps_altitude_and_position_current(receiver):
    dashboard, _ = receiver
    for now, messages, altitude, latitude in [
        (1000, 100, 35000, 51.0), (990, 101, 36000, 51.1), (991, 102, 37000, 51.2)
    ]:
        dashboard.update_from_json([row(seen=1, messages=messages, alt_baro=altitude, lat=latitude)],
                                   now, messages)
        ac = dashboard._aircraft[ICAO]
        assert (ac.altitude, ac.last_alt_ts, ac.last_seen, ac.lat) == (altitude, 0, now - 1, latitude)

    # A delayed read of an earlier whole snapshot does not become a restart,
    # move the selected position backwards, or replace its cached altitude.
    dashboard.update_from_json([row(seen=1, messages=101, alt_baro=36000, lat=51.1)], 990, 101)
    # The older pre-correction file has a later wall date despite being a
    # known previous observation, which must not simulate a counter reset.
    dashboard.update_from_json([row(seen=1, messages=100, alt_baro=35000, lat=51.0)], 1000, 100)
    assert (ac.altitude, ac.last_seen, ac.lat) == (37000, 990, 51.2)
    assert dashboard._readsb_last_total == 102


def test_readsb_newer_file_with_counter_reset_is_a_restart(receiver):
    dashboard, _ = receiver
    dashboard.update_from_json([row(seen=0, messages=100)], 1000, 100)
    dashboard.update_from_json([row(seen=2, messages=1, alt_baro=36000, lat=51.5)], 1001, 1)
    ac = dashboard._aircraft[ICAO]
    assert (ac.altitude, ac.last_seen, ac.lat) == (36000, 999, 51.5)
    assert dashboard._readsb_last_total == 1



def test_readsb_restart_plus_backstep_requires_advancing_low_counters(receiver):
    dashboard, _ = receiver
    dashboard.update_from_json([row(seen=0, messages=1000, alt_baro=35000, lat=51.0)], 1000, 100_000_000)
    # An uncertain first snapshot, or its repeated read, cannot roll back
    # published state. A known previous file is not independent evidence.
    low = row(seen=0, messages=1, alt_baro=36000, lat=51.1)
    for _ in range(2):
        dashboard.update_from_json([low], 990, 1)
        ac = dashboard._aircraft[ICAO]
        assert (ac.altitude, ac.lat, dashboard._readsb_last_total) == (35000, 51.0, 100_000_000)

    # readsb writes a different file with an internally advancing baseline.
    dashboard.update_from_json([row(seen=0, messages=2, alt_baro=37000, lat=51.2)], 991, 2)
    assert (ac.altitude, ac.last_seen, ac.lat, dashboard._readsb_last_total) == (37000, 991, 51.2, 2)
    dashboard.update_from_json([row(seen=0, messages=10, alt_baro=38000, lat=51.3)], 999, 10)
    assert (ac.altitude, ac.last_seen, ac.lat, dashboard._readsb_last_total) == (38000, 999, 51.3, 10)
    dashboard.update_from_json([row(messages=1000, alt_baro=35000, lat=51.0)], 1000, 100_000_000)
    assert (ac.altitude, ac.lat, dashboard._readsb_last_total) == (38000, 51.3, 10)


def test_readsb_old_files_without_consistent_advancement_cannot_confirm_restart(receiver):
    dashboard, _ = receiver
    dashboard.update_from_json([row(messages=500)], 1000, 1000)
    for ts, total in [(980, 2), (984, 2), (983, 3), (991, 8), (991, 8), (992, 999)]:
        dashboard.update_from_json([row(messages=total, alt_baro=27000, lat=51)], ts, total)
    ac = dashboard._aircraft[ICAO]
    assert (ac.altitude, ac.lat, dashboard._readsb_last_total) == (35000, 52.1, 1000)

"""Mixed ADS-B and MLAT streams must agree on the displayed position source."""
import pytest

import aircraft_state as state


def df17(payload):
    body = "8D4D228B" + payload
    return body + f"{state.pms.crc(body + '000000'):06X}"


@pytest.mark.parametrize("native", [True, False])
@pytest.mark.parametrize("fusion", ["none", "kalman", "spike_filter", "weighted"])
def test_mlat_position_survives_adsb_velocity(monkeypatch, native, fusion):
    if native and not state._NATIVE_DECODE:
        pytest.skip("native library unavailable")
    monkeypatch.setattr(state, "_NATIVE_DECODE", native)
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    monkeypatch.setattr(state.config, "MLAT_FUSION", fusion)
    monkeypatch.setattr(state.config, "RECEIVER_LAT", 52)
    monkeypatch.setattr(state.config, "RECEIVER_LON", 1)
    receiver = state.AircraftState()

    # Receiver time advances across the handover. The synthetic MLAT marker
    # has no receiver timestamp, so it uses the intermediate read time.
    start = state.time.time() - 4

    def feed(second, *frames, network=None):
        timestamp = state._MLAT_TS_MARKER if network else second * state.TICKS_PER_S
        receiver.process_messages_batch([
            ({"raw": bytes.fromhex(frame), "signal": 40, "timestamp": timestamp,
              "received_wall": start + second, "received_mono": float(second)}, network)
            for frame in frames
        ])

    velocity = df17("99440994083817")
    feed(1, velocity)
    feed(2, "924D228B907172A6745765775CAF", "924D228B907176129C54F84BC6DD", network="test")
    feed(3, velocity)
    snapshot = receiver.get_snapshot()
    ac, = snapshot["aircraft"]
    assert ac["pos_source"] == "mlat" and ac["lat"] is not None
    assert ac["mlat"] and ac["mlat_source"] == "test"
    assert snapshot["mlat_aircraft_count"] == 1
    assert "test" in receiver.get_mlat_fixes_all()["4D228B"]

    feed(4, df17("907172A6745765"), df17("907176129C54F8"))
    ac, = receiver.get_snapshot()["aircraft"]
    assert ac["pos_source"] == "global_cpr"
    assert not ac["mlat"] and ac["mlat_source"] is None
    assert not receiver.get_mlat_fixes_all()


@pytest.mark.parametrize("fusion", ["none", "kalman", "spike_filter", "weighted"])
@pytest.mark.parametrize("global_fix", [True, False])
def test_fresh_adsb_takes_priority_until_stale(monkeypatch, fusion, global_fix):
    monkeypatch.setattr(state.config, "MLAT_FUSION", fusion)
    monkeypatch.setattr(state.config, "POS_FRESH_S", 15)
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 180)
    receiver = state.AircraftState()
    ac = state.Aircraft(icao="4D228B")
    receiver._aircraft[ac.icao] = ac
    for t in range(100, 104):
        assert state._accept_adsb_position(ac, 52, 1, global_fix, bool(t % 2), t)
    assert state._pos_reliable(ac)
    for t in (104, 110, 118):
        state._record_mlat_fix(ac, "test", 52.001, 1, t)
        assert (ac.lat, ac.lon, ac.last_pos_ts) == (52, 1, 103)
        assert receiver.get_snapshot()["mlat_aircraft_count"] == 0
        assert not receiver.get_mlat_fixes_all()
    assert len(ac.mlat_fixes["test"]) == 3

    state._record_mlat_fix(ac, "test", 52.001, 1, 119)
    assert receiver.get_snapshot()["mlat_aircraft_count"] == 1
    assert ac.last_pos_ts == 119 and ac.mlat_source == "test"
    assert state._accept_adsb_position(ac, 52, 1, global_fix, True, 120)
    state._record_mlat_fix(ac, "test", 52.001, 1, 121)
    assert not ac.mlat and ac.last_pos_ts == 120


def test_unconfirmed_cpr_does_not_block_mlat(monkeypatch):
    monkeypatch.setattr(state.config, "MLAT_FUSION", "kalman")
    ac = state.Aircraft(icao="4D228B", has_adsb=True)
    assert state._accept_adsb_position(ac, 52, 1, True, True, 100)
    assert not state._pos_reliable(ac)
    assert state._record_mlat_fix(ac, "test", 52.001, 1, 101)
    assert ac.mlat and state._pos_reliable(ac)


def test_snapshot_counts_accepted_fixes_beyond_position_buffer():
    ac = state.Aircraft(icao="ABC123")
    ac.mlat_fixes["network"] = [state.MlatFix(ts=i, lat=51, lon=0) for i in range(20)]
    ac.mlat_fix_counts["network"] = 95
    ac.mlat_spike_counts["network"] = {"speed": 5}
    entry, _, _ = state._aircraft_to_dict(ac, ac.last_seen)
    stats = entry["mlat_sources"]["network"]
    assert (stats["fixes"], stats["spikes"]) == (95, 5)


def test_live_tracking_duration_is_independent_of_last_message_age():
    ac = state.Aircraft(icao="ABC123", first_seen=10, last_seen=309)
    entry, _, _ = state._aircraft_to_dict(ac, 310)
    assert entry["tracked_s"] == 300
    assert entry["age"] == 1

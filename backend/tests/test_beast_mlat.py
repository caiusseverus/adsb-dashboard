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

    def feed(*frames, network=None):
        timestamp = state._MLAT_TS_MARKER if network else 12000000
        receiver.process_messages_batch([
            ({"raw": bytes.fromhex(frame), "signal": 40, "timestamp": timestamp}, network)
            for frame in frames
        ])

    velocity = df17("99440994083817")
    feed(velocity)
    feed("924D228B907172A6745765775CAF", "924D228B907176129C54F84BC6DD", network="test")
    feed(velocity)
    snapshot = receiver.get_snapshot()
    ac, = snapshot["aircraft"]
    assert ac["pos_source"] == "mlat" and ac["lat"] is not None
    assert ac["mlat"] and ac["mlat_source"] == "test"
    assert snapshot["mlat_aircraft_count"] == 1
    assert "test" in receiver.get_mlat_fixes_all()["4D228B"]

    feed(df17("907172A6745765"), df17("907176129C54F8"))
    ac, = receiver.get_snapshot()["aircraft"]
    assert ac["pos_source"] == "global_cpr"
    assert not ac["mlat"] and ac["mlat_source"] is None
    assert not receiver.get_mlat_fixes_all()

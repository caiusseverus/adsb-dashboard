"""TC19 velocity reports through the Beast aircraft state entry point."""

import pytest

import aircraft_state as state


@pytest.fixture(params=["native", "fallback"])
def receive(request, monkeypatch):
    if request.param == "native" and not state._NATIVE_DECODE:
        pytest.skip("libdecode.so unavailable")
    monkeypatch.setattr(state, "_NATIVE_DECODE", request.param == "native")
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    aircraft = state.AircraftState()

    def feed(frame, timestamp=12000):
        aircraft.process_message({"raw": bytes.fromhex(frame), "signal": 64, "timestamp": timestamp})
        return aircraft._aircraft[state.pms.icao(frame).upper()]

    return feed


@pytest.mark.parametrize("frame, speed, track, rate", [
    ("8D485020994409940838175B284F", 159, 182.88, -832),
    ("8D4850209A006500200000800A62", 400, 90, None),  # subtype 2, 4 kt steps
    ("8D485020990001002004008C860A", 0, None, 0),  # stationary, no direction
    ("8D4850209900000C80080067459D", None, None, 64),  # missing east-west component
])
def test_ground_velocity(receive, frame, speed, track, rate):
    ac = receive(frame)
    assert ac.gs == pytest.approx(speed, abs=0.5)
    assert ac.track == pytest.approx(track, abs=0.05)
    assert ac.geom_rate == rate
    assert ac.heading_deg is ac.airspeed_kts is ac.vertical_rate_fpm is None


@pytest.mark.parametrize("frame, speed, kind", [
    ("8D4850209B05001F700C00FD2E2A", 250, "IAS"),
    ("8D4850209C05008CB00C004AE1B2", 400, "TAS"),
])
def test_air_velocity(receive, frame, speed, kind):
    ac = receive(frame)
    assert (ac.airspeed_kts, ac.airspeed_type) == (speed, kind)
    assert ac.heading_deg == 90
    assert ac.vertical_rate_fpm == 128
    assert ac.gs is ac.track is ac.geom_rate is None


@pytest.mark.parametrize("mode, timestamp", [("beast", state._MLAT_TS_MARKER), ("hybrid", 12000)])
def test_velocity_source_filter(receive, monkeypatch, mode, timestamp):
    monkeypatch.setattr(state.config, "INGEST_MODE", mode)
    ac = receive("8D485020994409940838175B284F", timestamp)
    assert ac.gs is ac.track is ac.geom_rate is None
    ac = receive("8D4850209B05001F700C00FD2E2A", timestamp)
    assert ac.heading_deg is ac.airspeed_kts is ac.vertical_rate_fpm is None


def test_comm_b_track_does_not_replace_heading(receive):
    import pyModeS as pms

    ac = receive("8D4850209B05001F700C00FD2E2A")
    prefix = "A0001690FFF4733B6004E2"
    parity = pms.crc(prefix + "000000") ^ 0x485020
    receive(prefix + f"{parity:06X}")
    assert ac.heading_deg == 90
    assert ac.track == pytest.approx(100, abs=0.1)

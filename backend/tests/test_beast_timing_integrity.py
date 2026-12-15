"""One receiver clock across positions, timing windows and radar replies."""
import pytest

import aircraft_state as state
from beast_clock import TICKS_PER_S, BeastClock

# Until 15 Dec 2026 this file also tested the code-level sync (radar/sweep.py and the modules only it
# used), removed in stage 4b-4d: test_late_frames_do_not_move_live_windows_or_radar_backwards,
# test_sweep_match_treats_zero_as_real_and_bounds_age, test_wall_only_history_rejects_stale_matches.

ICAO = "40621D"
EVEN = "8D40621D58C382D690C8AC2863A7"
ODD = "8D40621D58C386435CC412692AD6"


@pytest.fixture
def receiver(monkeypatch):
    monkeypatch.setattr(state.time, "monotonic", lambda: 100.0)
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    monkeypatch.setattr(state.config, "RECEIVER_LAT", 52.0)
    monkeypatch.setattr(state.config, "RECEIVER_LON", 4.0)
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 300)
    return state.AircraftState()


def report(receiver, second, iid=7, df=11, addr=0x40621D):
    decoded = {"df": df, "addr": addr, "iid": iid, "correctedbits": 0}
    return receiver._decode(bytes(7), 40, 100.0, second * TICKS_PER_S, native_decoded=decoded)


@pytest.mark.parametrize("base,network,expected", [(300, None, 20_000_000), (300, "secondary", None),
                                                   (0, None, None), (None, None, 0)])
def test_position_time_uses_primary_receiver_origin(receiver, base, network, expected):
    if base:
        receiver._timing_arrival_ref(base * TICKS_PER_S, None)
    for frame in (ODD, EVEN):
        receiver.process_message({"raw": bytes.fromhex(frame), "signal": 80,
                                  "timestamp": 320 * TICKS_PER_S if base != 0 else 0}, network)
    assert receiver.get_position_histories_bulk({ICAO})[ICAO][-1][0] == expected


@pytest.mark.parametrize("df", [4, 5])
def test_attribution_is_causal_and_cleared_on_restart(receiver, monkeypatch, df):
    monkeypatch.setattr(state, "_NATIVE_DECODE", True)
    report(receiver, 300, iid=0)
    report(receiver, 320, iid=7)
    report(receiver, 310, df=df)
    assert receiver._timing_events[-1][-1] is None
    report(receiver, 315, iid=8)
    report(receiver, 321, df=df)
    assert receiver._timing_events[-1][-1] == 7
    report(receiver, 1, df=df)
    assert receiver._timing_epoch == 1
    assert receiver._timing_events[-1][-1] is None


def test_restart_continues_from_high_water_after_late_message():
    clock = BeastClock()
    for raw, local in [(300, 0), (320, 20), (310, 21)]:
        clock.read(raw * TICKS_PER_S, local)
    assert clock.read(TICKS_PER_S, 22) == 22 * TICKS_PER_S
    assert clock.epoch == 1


@pytest.mark.parametrize("native", [False, True])
def test_validated_df11_iid_reaches_timing_and_radar(receiver, monkeypatch, native):
    if native and not state._NATIVE_DECODE:
        pytest.skip("native decoder unavailable")
    monkeypatch.setattr(state, "_NATIVE_DECODE", native)
    batch = [
        ({"raw": bytes.fromhex(msg), "signal": 30, "timestamp": ts * TICKS_PER_S}, None)
        for ts, msg in [
            (300, "5D40621D4F94D0"),  # acquisition
            (301, "5D40621D4F94D7"),  # IID 7
            (302, "20000510F6DF1A"),  # DF4
            (331, "20000510F6DF1A"),  # outside attribution window
        ]
    ]
    events = receiver.process_messages_batch(batch)
    assert [e[:3] for e in events] == [(TICKS_PER_S, 7, ICAO)]
    assert [e[-1] for e in receiver.get_timing_events(0)] == [0, 7, 7, None]
    assert receiver.get_iid_timeline(60)[1][7]["arrivals_us"] == [1_000_000]

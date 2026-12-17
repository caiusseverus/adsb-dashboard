"""Compare the byte tables with the scalar signal contract from phase 3."""
import math
import random

import pytest

import aircraft_state as state
from signal_utils import average_raw_signals_to_dbfs, clamp_raw_signal, raw_signal_to_dbfs, raw_signal_to_power


def scalar_power(value):
    amplitude = max(0, min(255, int(round(float(value))))) / 255.0
    return amplitude * amplitude


def test_all_amplitudes_and_clamping_match_scalar_conversion():
    assert raw_signal_to_power(None) is raw_signal_to_dbfs(None) is None
    for raw in [*range(256), -1, 256, -3.5, 0.5, 1.5, 2.5, 254.5, 300.5, True, False]:
        power = scalar_power(raw)
        assert raw_signal_to_power(raw) == power
        assert raw_signal_to_dbfs(raw) == (round(10 * math.log10(power), 1) if power else None)
        assert type(clamp_raw_signal(raw)) is int
    for invalid, error in [(math.inf, OverflowError), (math.nan, ValueError)]:
        with pytest.raises(error):
            raw_signal_to_dbfs(invalid)


def test_window_parity_including_startup_empty_and_zero():
    rng = random.Random(83)
    windows = [[], [None], [0], [0] * 8, [255] * 8, [None, 1.5, -1, 256]]
    windows.extend([rng.randrange(256) for _ in range(rng.randrange(1, 9))] for _ in range(10000))
    for window in windows:
        powers = [scalar_power(raw) for raw in window if raw is not None]
        expected = round(10 * math.log10((sum(powers) + 1e-5) / 8), 1) if powers else None
        assert average_raw_signals_to_dbfs(iter(window)) == expected


def test_df11_uses_one_conversion_for_timing_and_radar(monkeypatch):
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    receiver = state.AircraftState()
    calls = []

    def convert(raw):
        calls.append(raw)
        return raw_signal_to_dbfs(raw)

    monkeypatch.setattr(state, "raw_signal_to_dbfs", convert)
    frames = [(dict(raw=bytes.fromhex("5D40621D4F94D7"), timestamp=120+i, signal=i), None)
              for i in range(256)]
    replies = receiver.process_messages_batch(frames)
    assert calls == list(range(256))
    expected = [raw_signal_to_dbfs(i) for i in range(256)]
    assert [r[3] for r in replies] == [e[4] for e in receiver.get_timing_events(0)] == expected


def test_json_reset_clears_beast_window(monkeypatch):
    monkeypatch.setattr(state.config, "INGEST_MODE", "readsb")
    receiver = state.AircraftState()
    ac = state.Aircraft(icao="40621D")
    receiver._aircraft[ac.icao] = ac
    ac.signal_recent_raws.extend([12, 55, 255])
    receiver.update_from_json([dict(hex=ac.icao, rssi=-15.1)], 100, 10)
    assert not ac.signal_recent_raws
    assert (ac.signal_raw, ac.signal) == (45, -15.1)

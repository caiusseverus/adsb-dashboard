"""Regression tests for rejected MLAT fixes leaking into coverage history."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import aircraft_state as state


def test_rejected_innovations_do_not_refresh_or_move_published_position(monkeypatch):
    monkeypatch.setattr(state.config, "MLAT_FUSION", "kalman")
    monkeypatch.setattr(state.config, "RECEIVER_LAT", 52.0)
    monkeypatch.setattr(state.config, "RECEIVER_LON", 0.0)
    ac = state.Aircraft(icao="ABC123")
    for t in range(21):
        state._record_mlat_fix(ac, "first", 52 + 0.002 * t, 0, 1000 + t)
    assert ac.last_pos_ts == 1020
    saved = (ac.lat, ac.lon, ac.range_nm, ac.bearing_deg)
    # Internally consistent second source, but far outside the predicted track.
    for t in range(21, 31):
        state._record_mlat_fix(ac, "other", 52.22, 0, 1000 + t)
        assert ac.last_pos_ts == 1020
        assert ac.kalman_state["ts"] == 1020
        assert (ac.lat, ac.lon, ac.range_nm, ac.bearing_deg) == saved
    # Recover on a real fix, then reinitialise after the existing stale timeout.
    state._record_mlat_fix(ac, "first", 52.062, 0, 1031)
    assert ac.last_pos_ts == 1031
    state._record_mlat_fix(ac, "other", 52.22, 0, 1092)
    assert ac.last_pos_ts == 1092
    assert ac.lat == 52.22


def test_relative_cpr_cannot_veto_first_global_pair(monkeypatch):
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 300)
    ac = state.Aircraft(icao="ABC123")
    for t, odd in [(10, False), (23, True), (34, False)]:
        state._accept_adsb_position(ac, 51, 0, False, odd, t)
    assert not state._pos_reliable(ac)
    assert not ac.adsb_position_history
    state._accept_adsb_position(ac, 51, 9.5, True, True, 35)
    assert ac.pos_global and ac.lon == 9.5
    assert ac.pos_reliable_even == 0
    state._accept_adsb_position(ac, 51, 9.501, False, False, 36)
    assert ac.lon == 9.501
    assert ac.adsb_position_history[-1].lon == 9.501


def test_cpr_reference_requires_recent_anchor_for_wide_coverage(monkeypatch):
    monkeypatch.setattr(state.config, "RECEIVER_LAT", 52.0)
    monkeypatch.setattr(state.config, "RECEIVER_LON", 0.0)
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 300)
    pair = state._CprPair(surface=False)
    assert state._cpr_reference(pair, 12) == (None, None)
    pair.anchor = (51.9, 1.0, 10)
    assert state._cpr_reference(pair, 12) == (51.9, 1.0)
    assert state._cpr_reference(pair, 500) == (51.9, 1.0)
    assert state._cpr_reference(pair, 700) == (None, None)
    ground = state._CprPair(surface=True, anchor=(51.9, 1.0, 10))  # its cells are a quarter of the size
    assert state._cpr_reference(ground, 180) == (51.9, 1.0)
    assert state._cpr_reference(ground, 500) == (None, None)
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 100)
    assert state._cpr_reference(pair, 700) == (52.0, 0.0)


def test_both_decoders_wait_for_pair_then_allow_relative_updates(monkeypatch):
    from types import SimpleNamespace

    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    monkeypatch.setattr(state.config, "MLAT_FUSION", "kalman")
    monkeypatch.setattr(state.config, "RECEIVER_LAT", 52.0)
    monkeypatch.setattr(state.config, "RECEIVER_LON", 0.0)
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 300)
    calls = []

    def relative(*args):
        calls.append(args)
        return 51.9, 1.0

    monkeypatch.setattr(state, "_decode_cffi", SimpleNamespace(
        solve_cpr_airborne=lambda *args: (51.9, 1.0), solve_cpr_relative=relative,
    ), raising=False)
    monkeypatch.setattr(state, "pms", SimpleNamespace(adsb=SimpleNamespace(
        typecode=lambda raw: 11, altitude=lambda raw: None, oe_flag=lambda raw: int(raw, 16) % 2,
        airborne_position=lambda *args: (51.9, 1.0), position_with_ref=relative,
    )))
    for native in (True, False):
        for mlat in (True, False):
            calls.clear()
            ac = state.Aircraft(icao="ABC123")
            for value, now in [(0, 100), (1, 101), (3, 115)]:
                nd = dict(cpr_odd=value % 2, cpr_lat=123, cpr_lon=456) if native else None
                state._decode_df17_18(ac, 17, bytes([value]), 14, nd, True,
                                      state.MsgSource.MLAT if mlat else state.MsgSource.ADSB,
                                      mlat, "network", now)
                if now == 100:
                    assert ac.lat is None and not calls
                else:
                    assert ac.lat == 51.9 and ac.last_pos_ts == now
            assert len(calls) == 1


def test_encoded_pair_decodes_with_real_pymodes_and_native_when_available(monkeypatch):
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    monkeypatch.setattr(state.config, "RECEIVER_LAT", 52.0)
    monkeypatch.setattr(state.config, "RECEIVER_LON", 4.0)
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 300)
    monkeypatch.setattr(state.config, "MLAT_FUSION", "kalman")
    frames = ["8D40621D58C386435CC412692AD6", "8D40621D58C382D690C8AC2863A7"]
    for native in (False, True):
        if native and not state._NATIVE_DECODE:
            continue
        for mlat in (False, True):
            ac = state.Aircraft(icao="40621D")
            for now, frame in enumerate(frames, 100):
                raw = bytes.fromhex(frame)
                nd = state._decode_cffi.decode_message(raw, 100) if native else None
                state._decode_df17_18(ac, 17, raw, len(raw), nd, True,
                                      state.MsgSource.MLAT if mlat else state.MsgSource.ADSB,
                                      mlat, "network", now)
            assert (ac.lat, ac.lon) == (52.2572, 3.91937)
            assert ac._pos_source == ("mlat" if mlat else "global_cpr")

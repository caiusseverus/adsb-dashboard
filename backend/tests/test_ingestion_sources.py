"""Feed ownership and provenance through real state and the radar export gate."""
import pytest

import aircraft_state as state
import main
from beast_clock import MLAT_TS_MARKER, TICKS_PER_S
from signal_utils import average_raw_signals_to_dbfs

ICAO = "40621D"
IDENT = bytes.fromhex("5D40621D4F94D0")
ODD = bytes.fromhex("8D40621D58C386435CC412692AD6")
EVEN = bytes.fromhex("8D40621D58C382D690C8AC2863A7")


@pytest.fixture
def receiver(monkeypatch):
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    monkeypatch.setattr(state.config, "RECEIVER_LAT", 52)
    monkeypatch.setattr(state.config, "RECEIVER_LON", 4)
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 300)
    monkeypatch.setattr(main, "_radar_core_position_last_sent", {})
    monkeypatch.setattr(main, "_radar_core_position_skipped", 0)
    monkeypatch.setattr(main, "_radar_core_ineligible_origins", {})
    return state.AircraftState()


def frame(signal, ticks=120):
    return dict(raw=IDENT, timestamp=ticks, signal=signal)


def test_equal_receptions_are_distinct_but_echoes_do_not_own_rf(receiver):
    receiver.process_messages_batch([
        (frame(60), None), (frame(60), None), (frame(80), "echo"),
        (frame(200, MLAT_TS_MARKER), None), (frame(220, MLAT_TS_MARKER), "aux"),
    ])
    assert receiver.get_snapshot()["total_messages"] == 5
    assert receiver.get_beast_decode_stats()["accepted"] == 5
    for row in (receiver.get_aircraft_live(ICAO), receiver.get_snapshot()["aircraft"][0]):
        assert row["msg_count"] == 2
        assert row["forwarded_msg_count"] == 1
        assert row["mlat_msg_count"] == 2
        assert row["signal_raw"] == 60
        assert row["signal"] == average_raw_signals_to_dbfs([60, 60])


def test_auxiliary_only_has_no_local_signal_or_primary_count(receiver):
    receiver.process_message(frame(140), "other")
    row = receiver.get_aircraft_live(ICAO)
    assert row["signal"] is row["signal_raw"] is None
    assert row["msg_count"] == 0 and row["forwarded_msg_count"] == 1


@pytest.mark.parametrize("mode", ["readsb", "hybrid"])
def test_json_baselines_resets_and_signal_ownership(receiver, monkeypatch, mode):
    monkeypatch.setattr(state.config, "INGEST_MODE", mode)
    if mode == "hybrid":
        receiver.process_message(frame(100))
    for i, (total, messages) in enumerate([(100, 30), (110, 34), (112, 1), (114, 3),
                                            (50, 20), (51, 21)]):
        receiver.update_from_json([dict(hex=ICAO, messages=messages, rssi=-15)], 100+i, total)
    row = receiver.get_aircraft_live(ICAO)
    assert row["readsb_msg_count"] == 7
    assert row["readsb_signal"] == -15
    if mode == "hybrid":
        assert row["msg_count"] == receiver.get_snapshot()["total_messages"] == 1
        assert row["signal_raw"] == 100
        assert row["signal"] == average_raw_signals_to_dbfs([100])
        assert list(receiver._aircraft[ICAO].signal_recent_raws) == [100]
    else:
        assert row["msg_count"] == 7 and row["signal"] == -15
        assert receiver.get_snapshot()["total_messages"] == 15


@pytest.mark.parametrize("fields,origin", [
    (dict(type="adsb_icao"), "adsb"), (dict(type="adsb_icao_nt"), "adsb"),
    (dict(type="adsb_icao", mlat=["lon"]), "mlat"),
    (dict(type="adsb_icao", mlat=["alt_baro"]), "adsb"),
    (dict(type="mlat"), "mlat"), (dict(type="adsr_icao"), "rebroadcast"),
    (dict(type="adsb_icao", tisb=["lat"]), "rebroadcast"),
    (dict(type="tisb_icao"), "rebroadcast"), ({}, "unknown"),
    (dict(type="adsb_icao", hex="~40621D"), "unknown"),
])
def test_readsb_selected_coordinate_origin(receiver, monkeypatch, fields, origin):
    monkeypatch.setattr(state.config, "INGEST_MODE", "hybrid")
    monkeypatch.setattr(state.time, "time", lambda: 100)
    row = dict(hex=ICAO, lat=52, lon=4) | fields
    receiver.update_from_json([row], 100, 10)
    pos, = receiver.get_positions_snapshot()
    assert pos["position_origin"] == origin
    assert main._should_forward_radar_core_position(pos, 100) == (origin == "adsb")
    for mode in ("full", "thin"):
        live, = receiver.get_snapshot(mode=mode)["aircraft"]
        assert live["position_origin"] == origin
        assert live["mlat"] == (origin == "mlat")
        assert live["lat"] == 52


def test_json_handover_and_withdrawal_clear_old_attribution(receiver, monkeypatch):
    monkeypatch.setattr(state.config, "INGEST_MODE", "hybrid")
    for i, kind in enumerate(("mlat", "adsb_icao", "tisb_icao", "adsb_icao")):
        row = dict(hex=ICAO, type=kind, lat=52, lon=4)
        receiver.update_from_json([row], 100+i, i)
        pos, = receiver.get_positions_snapshot()
        assert main._should_forward_radar_core_position(pos, 100+i) == (kind == "adsb_icao")
    receiver.update_from_json([dict(hex=ICAO)], 106, 6)
    assert receiver.get_positions_snapshot() == []
    assert receiver.get_aircraft_live(ICAO)["position_origin"] == "unknown"


@pytest.mark.parametrize("cf,stream,origin", [
    (None, None, "adsb"), (0, None, "adsb"), (2, None, "rebroadcast"),
    (6, None, "rebroadcast"), (None, "aux", "forwarded"),
])
def test_cpr_origin_is_committed_with_the_fix(receiver, cf, stream, origin):
    for i, raw in enumerate((ODD, EVEN, ODD, EVEN)):
        if cf is not None:
            body = bytes([18 << 3 | cf]) + raw[1:-3]
            raw = body + state.pms.crc(body.hex() + "000000").to_bytes(3, "big")
        t = 100 + 8*i
        receiver.process_message(dict(raw=raw, timestamp=t*TICKS_PER_S, signal=60,
                                      received_wall=t, received_mono=t), stream)
    pos, = receiver.get_positions_snapshot()
    assert pos["pos_confident"] and pos["position_origin"] == origin
    assert main._should_forward_radar_core_position(pos, t) == (origin == "adsb")
    receiver.process_message(frame(60, MLAT_TS_MARKER), "mlat")
    assert receiver.get_aircraft_live(ICAO)["position_origin"] == origin


def test_returning_direct_fix_reseeds_after_origin_change(receiver):
    pos = dict(icao=ICAO, lat=52, lon=4, last_pos_ts=100, pos_confident=True)
    main._radar_core_position_last_sent[ICAO] = (52, 4, None, 100)
    assert not main._should_forward_radar_core_position(dict(pos, position_origin="adsb"), 101, now_mono=101)
    assert not main._should_forward_radar_core_position(pos, 101, now_mono=101)
    assert main._radar_core_ineligible_origins == {"unknown": 1}
    assert main._should_forward_radar_core_position(dict(pos, position_origin="adsb"), 102, now_mono=102)
    assert not main._should_forward_radar_core_position(
        dict(pos, position_origin="adsb"), 101 + state.config.POS_FRESH_S, now_mono=103)


def test_hybrid_mlat_keeps_diagnostics_without_replacing_json(receiver, monkeypatch):
    monkeypatch.setattr(state.config, "INGEST_MODE", "hybrid")
    monkeypatch.setattr(state.config, "MLAT_FUSION", "none")
    receiver.update_from_json([dict(hex=ICAO, type="adsb_icao", lat=52, lon=4)], 100, 10)
    ac = receiver._aircraft[ICAO]
    assert state._record_mlat_fix(ac, "aux", 52.01, 4, 101 + state.config.POS_FRESH_S)
    assert ac.mlat_fix_counts["aux"] == 1
    assert (ac.lat, ac.lon, ac.position_origin, ac.last_pos_ts) == (52, 4, "adsb", 100)
    assert not ac.mlat

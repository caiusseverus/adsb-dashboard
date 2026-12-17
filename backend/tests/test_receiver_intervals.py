"""Keep receiver intervals independent of host backlog and offset recovery."""
import pytest

import aircraft_state as state
from beast_clock import TICKS_PER_S


@pytest.fixture
def receiver(monkeypatch):
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    monkeypatch.setattr(state.config, "RECEIVER_LAT", 52)
    monkeypatch.setattr(state.config, "RECEIVER_LON", 4)
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 300)
    return state.AircraftState()


def message(second, wall, raw):
    return dict(raw=bytes.fromhex(raw), signal=50, timestamp=second * TICKS_PER_S,
                received_wall=wall, received_mono=wall - 900)


def reference(second, epoch=0):
    return epoch, second * 1_000_000, second * TICKS_PER_S


@pytest.mark.parametrize("native", [False, True])
def test_compressed_socket_delivery_cannot_pair_expired_cpr(receiver, monkeypatch, native):
    if native and not state._NATIVE_DECODE:
        pytest.skip("native decode unavailable")
    monkeypatch.setattr(state, "_NATIVE_DECODE", native)
    # Observations 11 s apart arrived only 5 s apart: too old for airborne CPR.
    receiver.process_message(message(10, 1000, "8D40621D58C386435CC412692AD6"))
    receiver.process_message(message(21, 1005, "8D40621D58C382D690C8AC2863A7"))
    ac = receiver._aircraft["40621D"]
    assert ac.last_seen == 1005
    assert ac.lat is None
    receiver.process_message(message(26, 1010, "8D40621D58C386435CC412692AD6"))
    assert ac.pos_global and ac.last_pos_ts == 1010


def test_receiver_reanchor_cannot_make_a_jump_look_plausible(receiver):
    def altitude(feet):
        value = (feet + 1000) // 25
        code = ((value & ~15) << 1) | 16 | (value & 15)
        body = "8D40621D58" + f"{code:03X}" + "2D690C8AC"
        return body + f"{state.pms.crc(body + '000000'):06X}"

    # Two successive delayed reads trigger a live mapping correction.
    for tick, wall, feet in [(1, 1001, 35000), (2, 1005, 35000), (3, 1008, 35300)]:
        receiver.process_message(message(tick, wall, altitude(feet)))
    ac = receiver._aircraft["40621D"]
    assert receiver.get_beast_decode_stats()["observation_time_sources"]["reanchored"] == 1
    assert ac.last_seen == 1008
    # Implied climb in receiver time is 9,000 fpm. The six-second wall
    # interval would make it appear to be only ~2,571 fpm.
    assert ac.altitude == 35000 and ac.last_alt_ts == 1002


@pytest.mark.parametrize("wall_delta,receiver_delta,accepted", [(6, 1, False), (1, 6, True)])
def test_speed_gate_uses_measurement_interval(wall_delta, receiver_delta, accepted):
    ac = state.Aircraft("40621D")
    assert state._accept_adsb_position(ac, 52, 4, True, True, 100, timing_ref=reference(1))
    assert state._accept_adsb_position(ac, 52.01, 4, True, False, 100 + wall_delta,
                                       timing_ref=reference(1 + receiver_delta)) == accepted


@pytest.mark.parametrize("other", [None, reference(1, epoch=1)])
def test_unrelated_clocks_fall_back_to_observation_time(other):
    ac = state.Aircraft("40621D")
    assert state._accept_adsb_position(ac, 52, 4, True, True, 100, timing_ref=reference(50))
    assert state._accept_adsb_position(ac, 52.01, 4, True, False, 106, timing_ref=other)
    assert state._accept_altitude(ac, 35000, state.MsgSource.ADSB, True, 100, timing_ref=reference(50))
    assert state._accept_altitude(ac, 35300, state.MsgSource.ADSB, True, 106, timing_ref=other)


def test_old_receiver_tick_after_reanchor_cannot_advance_altitude():
    ac = state.Aircraft("40621D")
    assert state._accept_altitude(ac, 35000, state.MsgSource.ADSB, True, 100, timing_ref=reference(50))
    assert not state._accept_altitude(ac, 35025, state.MsgSource.ADSB, True, 104, timing_ref=reference(49))
    assert (ac.altitude, ac.last_alt_ts) == (35000, 100)


def test_no_pair_between_untimed_and_receiver_clock_observations(receiver):
    receiver.process_message(message(0, 1000, "8D40621D58C386435CC412692AD6"))
    receiver.process_message(message(1, 1001, "8D40621D58C382D690C8AC2863A7"))
    ac = receiver._aircraft["40621D"]
    assert ac.lat is None
    receiver.process_message(message(2, 1002, "8D40621D58C386435CC412692AD6"))
    assert ac.pos_global


@pytest.mark.parametrize("native", [False, True])
def test_new_receiver_tick_survives_backward_wall_mapping(receiver, monkeypatch, native):
    if native and not state._NATIVE_DECODE:
        pytest.skip("native decode unavailable")
    monkeypatch.setattr(state, "_NATIVE_DECODE", native)
    even = "8D40621D58C386435CC412692AD6"
    odd = "8D40621D58C382D690C8AC2863A7"
    receiver.process_message(message(10, 1000, even))
    receiver.process_message(message(11, 1001, odd))
    ac = receiver._aircraft["40621D"]
    assert ac.pos_global and ac.last_pos_ts == 1001
    # This frame completed in a read with several later frames. Anchoring
    # to the end of that read moves the current mapped time back to t=998.
    receiver.process_message(dict(message(14, 1002, odd), read_end_ticks=18 * TICKS_PER_S))
    assert ac._alt_ts == 998
    assert ac._alt_ref == ac._position_ref and ac._position_ref[2] == 4 * TICKS_PER_S
    assert ac._position_sequence == 2
    assert ac.last_pos_ts == 998  # Keep the corrected estimate, not B's wall timestamp.
    assert [(fix.ts, fix.timing_ref[2]) for fix in ac.adsb_position_history] == [
        (1001, TICKS_PER_S), (998, 4 * TICKS_PER_S)
    ]


def test_velocity_accepts_new_ticks_and_rejects_old_ticks_despite_wall_mapping():
    ac = state.Aircraft("485020")
    initial = bytes.fromhex("8D4850209A006500200000800A62")
    newer = bytes.fromhex("8D485020994409940838175B284F")
    old = bytes.fromhex("8D485020990001002004008C860A")
    state._decode_df17_18(ac, 17, initial, 14, None, True, state.MsgSource.ADSB,
                          False, None, 100, timing_ref=reference(50))
    state._decode_df17_18(ac, 17, newer, 14, None, True, state.MsgSource.ADSB,
                          False, None, 98, timing_ref=reference(51))
    assert (ac.gs, ac.geom_rate) == (pytest.approx(159, abs=0.5), -832)
    state._decode_df17_18(ac, 17, old, 14, None, True, state.MsgSource.ADSB,
                          False, None, 104, timing_ref=reference(49))
    assert (ac.gs, ac.geom_rate) == (pytest.approx(159, abs=0.5), -832)


def test_vertical_rate_uses_receiver_age_and_ignores_future_sample():
    ac = state.Aircraft("40621D")
    state._apply_tc19(ac, dict(geom_rate=3000), 100, reference(50))
    state._decode_ehs(ac, b"", dict(baro_rate=-2000), False, 97, reference(52))
    tolerance = state._ALT_RATE_TOLERANCE_FPM + 500
    assert state._compute_vrate_window(ac, 98, reference(51)) == (3000 - tolerance, 3000 + tolerance)
    tolerance = state._ALT_RATE_TOLERANCE_FPM
    assert state._compute_vrate_window(ac, 98, reference(52)) == (-2000 - tolerance, -2000 + tolerance)


@pytest.mark.parametrize("native", [False, True])
def test_untimed_parity_does_not_evict_timed_pair(receiver, monkeypatch, native):
    if native and not state._NATIVE_DECODE:
        pytest.skip("native decode unavailable")
    monkeypatch.setattr(state, "_NATIVE_DECODE", native)
    even = "8D40621D58C386435CC412692AD6"
    odd = "8D40621D58C382D690C8AC2863A7"
    receiver.process_message(message(10, 1000, even))
    receiver.process_message(message(0, 1001, odd))
    ac = receiver._aircraft["40621D"]
    assert ac.lat is None
    receiver.process_message(message(12, 1002, odd))
    assert ac.pos_global and ac.last_pos_ts == 1002



def test_distinct_beast_fixes_drive_metrics_despite_equal_or_decreasing_wall_time(monkeypatch):
    from receiver_metrics import Second

    monkeypatch.setattr(state.config, "POS_FRESH_S", 5)
    ac = state.Aircraft("40621D", first_seen=95)
    sec = Second()
    # A new fix after a 7 s receiver gap would be suppressed by a wall-only
    # guard. A repeated notification for the same fix still has no effect.
    for seq, wall, ticks in ((1, 100, 10), (2, 100, 17), (3, 98, 18)):
        ac._position_ref = reference(ticks)
        sec.position(ac, wall, sequence=seq)
    sec.position(ac, 99, sequence=3)
    assert sec.first_fixes == [5]
    assert sec.gaps == 1
    assert ac._last_published_ts == 98
    assert ac._last_published_sequence == 3


def test_primary_field_reference_survives_host_only_intervening_value():
    ac = state.Aircraft("40621D")
    assert ac._observe_field("track", 1000, reference(100))
    assert ac._observe_field("track", 1002)
    assert not ac._observe_field("track", 1003, reference(99))
    assert ac._observe_field("track", 1004, reference(101))

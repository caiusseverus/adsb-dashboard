import os
import sys
import asyncio
import math

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from aircraft_state import _TIMING_CLASS_OF_DF, _TIMING_KEEP_S, Aircraft, AircraftState, _published_position
from timing import build_timing_page_events, router, timing_events, timing_page_snapshot


def test_timing_events_store_inline_icao_without_aircraft_lookup():
    state = AircraftState()

    timing_ref = state._timing_arrival_ref(12_000_000, None)
    state._record_timing_event(timing_ref, 17, 14, 37, "ABC123", 123.4, 44.5, None)

    state._aircraft["ABC123"] = object()
    state._aircraft.clear()

    events = state.get_timing_events(0)

    assert len(events) == 1
    seq, arrival_us, df, msg_len, signal_dbfs, source_class, icao, bearing_deg, range_nm, iid = events[0]
    assert seq == 1
    assert arrival_us == 0
    assert df == 17
    assert msg_len == 14
    assert math.isclose(signal_dbfs, -16.8)
    assert source_class == _TIMING_CLASS_OF_DF[17]
    assert icao == "ABC123"
    assert bearing_deg == 123.4
    assert range_nm == 44.5
    assert iid is None


def test_timing_events_store_none_when_bearing_is_unavailable():
    state = AircraftState()

    timing_ref = state._timing_arrival_ref(12_000_000, None)
    state._record_timing_event(timing_ref, 11, 7, 12, "ABC123", None, None, 7)

    events = state.get_timing_events(0)

    assert events == [(1, 0, 11, 7, -26.5, _TIMING_CLASS_OF_DF[11], "ABC123", None, None, 7)]


def test_published_position_gates_bearing_before_timing_event_record():
    state = AircraftState()
    ac = Aircraft(icao="ABC123", lat=51.5, lon=-0.1, range_nm=12.3, bearing_deg=182.0)
    timing_ref = state._timing_arrival_ref(12_000_000, None)

    pub_lat, pub_lon, range_nm, bearing_deg = _published_position(ac)
    state._record_timing_event(timing_ref, 17, 14, 44, "ABC123", bearing_deg, range_nm, None)
    event = state.get_timing_events(0)[0]
    assert event[7] is None
    assert event[8] is None

    ac.pos_reliable_odd = 2.0
    ac.pos_reliable_even = 2.0
    ac.pos_global = True
    timing_ref = state._timing_arrival_ref(12_000_120, None)
    pub_lat, pub_lon, range_nm, bearing_deg = _published_position(ac)
    state._record_timing_event(timing_ref, 17, 14, 45, "ABC123", bearing_deg, range_nm, None)

    next_event = state.get_timing_events(1)[0]
    assert next_event[7] == 182.0
    assert next_event[8] == 12.3


def test_timing_events_allow_iid_zero_when_native_decoder_provides_it():
    state = AircraftState()

    timing_ref = state._timing_arrival_ref(12_000_000, None)
    state._record_timing_event(timing_ref, 11, 7, 18, "ABC123", None, None, 0)

    assert state.get_timing_events(0)[0][-1] == 0


def test_timing_events_limit_returns_latest_suffix_in_order():
    state = AircraftState()

    for offset in range(5):
        timing_ref = state._timing_arrival_ref(12_000_000 + offset * 12, None)
        state._record_timing_event(timing_ref, 11, 7, 18, f"ABC{offset:03d}", None, None, offset)

    events = state.get_timing_events(0, limit=2)

    assert [event[0] for event in events] == [4, 5]
    assert [event[6] for event in events] == ["ABC003", "ABC004"]


def test_timing_events_reset_since_seq_when_caller_is_ahead_of_buffer():
    state = AircraftState()

    timing_ref = state._timing_arrival_ref(12_000_000, None)
    state._record_timing_event(timing_ref, 17, 14, 37, "ABC123", 123.4, 44.5, None)

    events = state.get_timing_events(999)

    assert [event[0] for event in events] == [1]


def test_timing_events_endpoint_serializes_widened_shape():
    class FakeState:
        def get_timing_events(self, since_seq):
            assert since_seq == 0
            return [(7, 12345, 17, 14, -10.5, 6, "ABC123", 278.6, 52.1, None)]

        def get_timing_now_us(self):
            return 13000

    router._state = FakeState()

    payload = asyncio.run(timing_events(0))

    assert payload == {
        "now_us": 13000,
        "events": [[7, 12345, 17, 14, -10.5, 6, "ABC123", 278.6, 52.1, None]],
    }


def test_timing_page_keeps_ranking_window_and_returns_incremental_events(monkeypatch):
    state = AircraftState()
    for second in range(31):
        ref = state._timing_arrival_ref(12_000_000 * (second + 1), None)
        state._record_timing_event(ref, 17, 14, 37, "ABC123", None, None, None)
    monkeypatch.setattr(state, "get_timing_now_us", lambda: 30_000_000)

    initial = build_timing_page_events(state, 5, 0, None)
    assert initial["events"][0][1] == 19_000_000
    assert initial["events"][-1][0] == 31

    ref = state._timing_arrival_ref(12_000_000 * 32, None)
    state._record_timing_event(ref, 17, 14, 37, "ABC123", None, None, None)
    incremental = build_timing_page_events(state, 5, 31, initial["epoch"])
    assert [event[0] for event in incremental["events"]] == [32]

    expanded = build_timing_page_events(state, 10, 0, initial["epoch"])
    assert expanded["events"][0][1] == 9_000_000

    monkeypatch.setattr(state, "get_timing_now_us", lambda: 70_000_000)
    quiet = build_timing_page_events(state, 5, 0, initial["epoch"])
    assert quiet["events"] == []
    assert quiet["seq"] == 32


def test_timing_page_epoch_change_returns_retained_events_even_when_sequence_catches_up(monkeypatch):
    state = AircraftState()
    old = build_timing_page_events(state, 5, 0, None)
    state._timing_arrival_ref(12_000_000 * 40, None)
    for second in range(3):
        ref = state._timing_arrival_ref(12_000_000 * (second + 1), None)
        state._record_timing_event(ref, 17, 14, 37, "ABC123", None, None, None)
    monkeypatch.setattr(state, "get_timing_now_us", lambda: 2_000_000)

    packet = build_timing_page_events(state, 5, 2, old["epoch"])

    assert packet["epoch"] != old["epoch"]
    assert [event[0] for event in packet["events"]] == [1, 2, 3]
    earlier_process = build_timing_page_events(state, 5, 2, "previous-process:1")
    assert [event[0] for event in earlier_process["events"]] == [1, 2, 3]


def test_timing_page_http_fallback_supplies_events_and_requested_interrogator_window(monkeypatch):
    state = AircraftState()
    monkeypatch.setattr(router, "_state", state, raising=False)
    ref = state._timing_arrival_ref(12_000_000, None)
    state._record_timing_event(ref, 11, 7, 37, "ABC123", None, None, 7)
    state._iid_events.append((0, ref[0], ref[1], 7, "ABC123"))

    packet = asyncio.run(timing_page_snapshot(5, 10, 0, None))

    assert packet["timing"]["events"][0][0] == 1
    assert packet["interrogators"]["window_s"] == 10
    assert packet["interrogators"]["lanes"] == [
        {"iid": 7, "arrivals_us": [0], "latest_icao": "ABC123"}
    ]


def test_message_field_http_metadata_tracks_gaps_positions_and_restarts(monkeypatch):
    import timing

    state = AircraftState()
    monkeypatch.setattr(router, "_state", state, raising=False)
    monkeypatch.setattr(timing, "_MAX_EVENTS", 2)

    def append(timestamp, age):
        ref = state._timing_arrival_ref(timestamp, None)
        state._record_timing_event(ref, 11, 7, 18, "ABC123", 0, 0, 0, age)

    append(480_000_000, None)
    first = asyncio.run(timing_events(0, message_field=True))
    assert first["events"][0][10] is None
    assert first["skipped"] == first["sampled_out"] == 0
    for index, age in enumerate((1.5, 0.0, 2.25), 1):
        append(480_000_000 + index * 12, age)
    packet = asyncio.run(timing_events(first["seq"], message_field=True, epoch=first["epoch"]))
    assert packet["skipped"] == 1
    assert packet["seq"] == 4
    assert [event[9:] for event in packet["events"]] == [[0, 0.0], [0, 2.25]]
    assert all(len(event) == 10 for event in asyncio.run(timing_events(0))["events"])

    append(12_000_000, 3.5)
    restarted = asyncio.run(timing_events(1, message_field=True, epoch=first["epoch"]))
    assert restarted["epoch"] != first["epoch"]
    assert restarted["seq"] == 1
    assert [event[10] for event in restarted["events"]] == [3.5]
    monkeypatch.setattr(timing, "_TIMING_STREAM_ID", "another-process")
    new_process = asyncio.run(timing_events(1, message_field=True, epoch=restarted["epoch"]))
    assert new_process["epoch"] != restarted["epoch"]
    assert new_process["events"] == restarted["events"]


def test_timing_websocket_opt_in_reports_sampling_and_preserves_default(monkeypatch):
    import json
    import main

    state = AircraftState()
    monkeypatch.setattr(main, "state", state)
    monkeypatch.setattr(main, "_TIMING_WS_MAX_SENT_EVENTS", 2)
    for index in range(6):
        ref = state._timing_arrival_ref(12_000_000 + index * 12, None)
        state._record_timing_event(ref, 11, 7, 18, "ABC123", 0, 0, 0, index)

    class Socket:
        def __init__(self, params):
            self.query_params = params

        async def accept(self):
            pass

        async def send_text(self, data):
            self.sent = json.loads(data)
            raise main.WebSocketDisconnect()

    default = Socket({})
    asyncio.run(main.timing_websocket_endpoint(default))
    assert set(default.sent) == {"now_us", "events"}
    assert [len(event) for event in default.sent["events"]] == [10, 10]

    field = Socket({"message_field": "1"})
    asyncio.run(main.timing_websocket_endpoint(field))
    assert field.sent["seq"] == 6
    assert field.sent["skipped"] == 0
    assert field.sent["sampled_out"] == 4
    assert [event[10] for event in field.sent["events"]] == [0, 3]
    assert [event[:10] for event in field.sent["events"]] == default.sent["events"]

    monkeypatch.setattr(main, "_TIMING_WS_BATCH_LIMIT", 2)
    resumed = Socket({"message_field": "1", "epoch": field.sent["epoch"], "since_seq": "2"})
    asyncio.run(main.timing_websocket_endpoint(resumed))
    assert resumed.sent["skipped"] == 2
    assert resumed.sent["sampled_out"] == 0
    assert [event[0] for event in resumed.sent["events"]] == [5, 6]


def test_message_field_age_is_captured_at_decode_not_read_time(monkeypatch):
    import aircraft_state

    monkeypatch.setattr(aircraft_state, "_NATIVE_DECODE", True)
    state = AircraftState()
    ac = Aircraft(icao="ABC123", lat=51.5, lon=-0.1, range_nm=12.3, bearing_deg=182.0,
                  last_pos_ts=90.25, pos_reliable_odd=2.0, pos_reliable_even=2.0, pos_global=True)
    state._aircraft[ac.icao] = ac
    state._decode(bytes(7), 42, 100, 12_000_000, native_decoded={"df": 11, "addr": 0xABC123, "iid": 0})
    ac.last_pos_ts = 123.0
    _, _, _, _, events = state.get_message_field_batch(0, None, 10)
    assert events[0][7:] == (182.0, 12.3, 0, 9.75)


def test_messages_are_only_kept_while_a_page_reads_them():
    state = AircraftState()
    start = state._timing_wanted_until - _TIMING_KEEP_S
    raw = bytes.fromhex("5D40621D4F94D7")

    def hear(second):
        message = {"raw": raw, "timestamp": 12_000_000 * (second + 1), "signal": 90,
                   "received_mono": start + second, "received_wall": 1000 + second}
        return state.process_messages_batch([(message, None)], integer_icao=True)

    first = hear(1)
    assert len(first) == len(state._timing_events) == len(state._plot_samples) == len(state._iid_events) == 1

    # Nobody reads: the radars still get their reply, the record stands still.
    later = hear(int(_TIMING_KEEP_S) + 1)
    assert later[0][1:] == first[0][1:]
    assert len(state._timing_events) == 1

    # The first read clears what is old, without a time between messages that spans the pause.
    state._timing_wanted_until = 0
    assert state.get_timing_events(0) == []
    state._timing_wanted_until = float("inf")
    hear(int(_TIMING_KEEP_S) + 2)
    assert len(state.get_timing_events(0)) == 1
    assert state._plot_samples[-1][5] is None
    assert state.get_iid_timeline(60)[1]

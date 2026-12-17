"""Clock generation and precise counter metadata through the two DF11 queues."""

import threading
from collections import Counter

from aircraft_state import AircraftState
from beast_clock import TICKS_PER_S
from radar.activity import CodeActivity
from radar.code_models import CodeModels
from radar.radar_timing import RadarTiming
from radar.search_status import SearchStatus
from radar.tracks import RadarTracks, RadarTrack
from radar_core import protocol as P
from radar_core.client import RadarCoreClient, _ReplayCaptureWriter


def test_receiver_restart_inside_decoded_batch():
    state = AircraftState()
    raw = [40 * TICKS_PER_S, 40 * TICKS_PER_S + 1, 1, 2]
    events = state.process_messages_batch([
        ({"raw": bytes.fromhex("5D40621D4F94D7"), "timestamp": ts, "signal": 30}, None)
        for ts in raw
    ], integer_icao=True, include_clock=True)
    assert [event[4]["epoch"] for event in events] == [0, 0, 1, 1]
    activity = CodeActivity()
    activity.add(events)
    assert activity.summary()[7]["aircraft"] == 1
    client = RadarCoreClient("/unused")
    models = CodeModels()
    models.radar_core_batch_sink = client.send_radar_events
    models.on_df11_batch(events)
    queue = [client._send_queue.get_nowait() for _ in events]
    batch = ("radar_event_batch", queue, 0.0)
    decoded = P.decode(client._encode_item(batch))["e"]
    assert decoded[1]["a"] == 1 / 12
    assert decoded[2]["a"] >= decoded[1]["a"]  # physical restart hidden in bridged time
    assert [e["clock"]["raw"] for e in decoded] == raw
    assert {e["clock"]["src"] for e in decoded} == {state.radar_clock_generation()[0]}
    assert [e["clock"]["ticks"] for e in decoded] == [event[0] for event in events]
    for i, item in enumerate(queue):
        assert P.decode(client._encode_item(item)) == decoded[i]
        assert _ReplayCaptureWriter._record_for_item(item)["clock"] == decoded[i]["clock"]
    assert _ReplayCaptureWriter._record_for_item(batch)["events"][2]["clock"] == decoded[2]["clock"]


def test_old_results_including_mixed_batch_do_not_repopulate_history():
    generation = ("A", 0)
    timing = RadarTiming()
    tracks = RadarTracks()
    known = RadarTrack(iid=7, id=3, sync={"ts": 1})
    tracks._tracks.append(known)
    search = SearchStatus()
    search.on_search_status({"ts": 1})
    resets = []
    published = []

    def reset():
        resets.append(generation)
        timing.reset_timing()
        tracks.reset_timing()
        search.reset_timing()

    client = RadarCoreClient("/unused", clock_generation=lambda: generation, publication_lock=threading.Lock(),
                             on_burst_fired=timing.on_burst, on_radar_sync=published.append,
                             on_site_fit=published.append, on_radar_fingerprint=published.append,
                             on_search_status=published.append, on_radar_frame=published.append)
    old = {"src": "A", "epoch": 0}
    burst = {"t": P.MSG_BURST_FIRED, "i": 7, "cu": 99, "ln": [{"ri": 3}], "cg": old}
    client._handle_outbound(burst)
    cursor = timing.timing(3)["cursor"]
    with client._publication_lock:
        generation = ("A", 1)
        reset()
    for kind in (P.MSG_SITE_FIT, P.MSG_RADAR_SYNC, P.MSG_RADAR_FINGERPRINT,
                 P.MSG_FRAME_READY, P.MSG_SEARCH_STATUS):
        for tag in (old, None, {"src": "other", "epoch": 1}):
            client._handle_outbound({"t": kind, "cg": tag, "ri": 3})
    assert resets == [generation] and not published
    assert known.sync is None and search.current(now=1) is None
    new = {**burst, "cu": 101, "cg": {"src": "A", "epoch": 1}}
    client._handle_outbound({"t": P.MSG_BURST_FIRED_BATCH, "e": [new, burst]})
    view = timing.timing(3, since_seq=cursor["seq"], cursor_epoch=cursor["epoch"])
    assert view["cursor"]["reset"] and not view["cursor"]["delta"]
    assert [e["arrival_us"] for e in view["bursts"]] == [101]
    client._handle_outbound({"t": P.MSG_SITE_FIT, "cg": new["cg"]})
    assert len(published) == 1


def test_legacy_worker_output_remains_readable():
    accepted = []
    client = RadarCoreClient("/unused", clock_generation=lambda: ("A", 0), publication_lock=threading.Lock(),
                             on_site_fit=accepted.append)
    client._handle_outbound({"t": P.MSG_SITE_FIT})
    assert len(accepted) == 1


def test_cross_language_clock_fixture():
    """The Go worker reads this same Python-encoded batch in memory."""
    from pathlib import Path

    def reply(ticks, epoch, icao):
        return (ticks / 12, 79, icao, None,
                {"v": 1, "src": "test", "epoch": epoch, "raw": ticks + 1, "ticks": ticks})

    packet = P.radar_event_batch([
        reply(0, 0, 0xAA), reply(1, 1, 0xAA), reply(2, 0, 0xAA),
        reply(13, 1, 0xAA), reply(3600000, 1, 0xBB),
    ])
    fixture = Path(__file__).resolve().parents[2] / "radar-core/protocol/testdata/receiver_clock.hex"
    assert P.decode(packet) == P.decode(bytes.fromhex(fixture.read_text()))


def test_live_decoder_preserves_clock_and_observation_time_through_both_queues(monkeypatch):
    """Exercise the integration glue, not just the state or sender APIs."""
    import time
    import main
    from frame_queue import FrameQueue
    from queue import Queue

    monkeypatch.setattr(time, "time", lambda: 6300.0)
    state = AircraftState()
    client = RadarCoreClient("/unused")
    models = CodeModels()
    models.radar_core_batch_sink = client.send_radar_events
    activity = CodeActivity(lambda: 6300.0)
    received = []
    original_add = activity.add

    def observe(events, *, observed_at):
        received.extend(zip(events, observed_at, strict=True))
        original_add(events, observed_at=observed_at)

    monkeypatch.setattr(activity, "add", observe)
    monkeypatch.setattr(main, "state", state)
    monkeypatch.setattr(main, "code_models", models)
    monkeypatch.setattr(main, "code_activity", activity)
    monkeypatch.setattr(main, "_msg_queue", FrameQueue(maxsize=16))
    monkeypatch.setattr(main, "_radar_queue", Queue(maxsize=16))
    monkeypatch.setattr(main, "_radar_input_closed", False)
    monkeypatch.setattr(main, "_radar_offered_by_iid", Counter())

    raw = [40 * TICKS_PER_S, 40 * TICKS_PER_S + 1, 1, 2]
    for index, ticks in enumerate(raw):
        main._msg_queue.put(({
            "raw": bytes.fromhex("5D40621D4F94D7"),
            "timestamp": ticks, "signal": 30,
            "received_wall": 6179.0 + index,
            "received_mono": 200.0 + index,
        }, None))

    radar = main._start_radar_processor()
    decoder = main._start_msg_processor()
    assert main._stop_queue_worker(decoder, main._msg_queue, main._DECODE_SENTINEL).stopped
    assert main._stop_queue_worker(radar, main._radar_queue, main._RADAR_SENTINEL).stopped

    assert [event[4]["epoch"] for event, _ in received] == [0, 0, 1, 1]
    assert all(6179 <= stamp < 6200 for _, stamp in received)
    assert activity.summary()[7]["last_heard"] == max(stamp for _, stamp in received)
    queue = [client._send_queue.get_nowait() for _ in raw]
    encoded = P.decode(client._encode_item(("radar_event_batch", queue, 0.0)))["e"]
    assert [event["clock"]["raw"] for event in encoded] == raw
    assert [event["clock"]["epoch"] for event in encoded] == [0, 0, 1, 1]


def test_non_df11_reset_invalidates_immediately_before_further_replies():
    state = AircraftState()
    source, original = state.radar_clock_generation()
    resets = []
    state.on_radar_clock_reset = lambda: resets.append(state.radar_clock_generation())
    for timestamp in [50 * TICKS_PER_S, 1]:
        state.process_message({"raw": bytes.fromhex("8D40621D58C382D690C8AC2863A7"),
                               "timestamp": timestamp, "signal": 20})
    assert state.radar_clock_generation() == (source, original + 1)
    assert resets == [(source, original + 1)]


def test_native_counter_wrap_keeps_generation_and_distinct_ticks():
    state = AircraftState()
    raw = [(1 << 48) - 1, 1]
    events = state.process_messages_batch([
        ({"raw": bytes.fromhex("5D40621D4F94D7"), "timestamp": ts, "signal": 30}, None)
        for ts in raw
    ], integer_icao=True, include_clock=True)
    assert [e[4]["raw"] for e in events] == raw
    assert [e[4]["ticks"] for e in events] == [0, 2]
    assert [e[4]["epoch"] for e in events] == [0, 0]


def test_decoder_reset_cannot_interleave_with_result_commit():
    from concurrent.futures import ThreadPoolExecutor

    state = AircraftState()
    state._timing_arrival_ref(50 * TICKS_PER_S, None, 1.0)
    source, epoch = state.radar_clock_generation()
    entered = threading.Event()
    reset_waiting = threading.Event()
    finish = threading.Event()
    order = []

    class Gate:
        def __init__(self):
            self.lock = threading.Lock()

        def __enter__(self):
            if not self.lock.acquire(False):
                reset_waiting.set()
                assert self.lock.acquire(timeout=3)

        def __exit__(self, *_):
            self.lock.release()

    def publish(message):
        entered.set()
        if finish.wait(timeout=3):
            order.append(("fit", state.radar_clock_generation()))

    state.radar_publication_lock = Gate()
    state.on_radar_clock_reset = lambda: order.append(("reset", state.radar_clock_generation()))
    client = RadarCoreClient("/unused", clock_generation=state.radar_clock_generation,
                             publication_lock=state.radar_publication_lock, on_site_fit=publish)
    fit = {"t": P.MSG_SITE_FIT, "cg": {"src": source, "epoch": epoch}}
    with ThreadPoolExecutor(2) as executor:
        writer = executor.submit(client._handle_outbound, fit)
        assert entered.wait(timeout=3)
        reset = executor.submit(state._timing_arrival_ref, 1, None, 1.1)
        try:
            assert reset_waiting.wait(timeout=3)
            assert not reset.done() and not order
        finally:
            finish.set()
        writer.result(timeout=3)
        reset.result(timeout=3)
    client._handle_outbound(fit)
    assert order == [("fit", (source, epoch)), ("reset", (source, epoch + 1))]


def test_snapshot_generation_and_downgrade_policy_across_reconnect():
    snapshots = []
    current = ("A", 0)
    client = RadarCoreClient("/unused", clock_generation=lambda: current,
                             publication_lock=threading.Lock(), on_snapshot=snapshots.append)
    snap = {"t": P.MSG_SNAPSHOT_RESP, "r": 1,
            "pl": {"cg": {"src": "A", "epoch": 0}, "snapshot_scope": "all"}}
    client._handle_outbound(snap)
    assert len(snapshots) == 1
    client._drop_connection()
    with client._publication_lock:
        current = ("A", 1)
        client.reset_timing()
    client._handle_outbound(snap)
    client._handle_outbound({"t": P.MSG_SNAPSHOT_RESP, "r": 2, "pl": {"snapshot_scope": "all"}})
    assert len(snapshots) == 1
    assert client._latest_snapshot is None and client._latest_full_snapshot is None
    snap["pl"]["cg"] = {"src": "A", "epoch": 1}
    client._handle_outbound(snap)
    assert len(snapshots) == 2

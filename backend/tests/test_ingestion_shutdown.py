import asyncio
import queue
import threading
import time
from collections import Counter
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import benchmark
import main
from radar_core.client import RadarCoreClient


@pytest.fixture
def pipeline(monkeypatch):
    for name in ("_msg_queue", "_radar_queue"):
        monkeypatch.setattr(main, name, queue.Queue())
    for name in ("code_models", "code_activity", "state"):
        monkeypatch.setattr(main, name, Mock())
    monkeypatch.setattr(main, "_RADAR_BATCH_SIZE", 4)
    monkeypatch.setattr(main, "_RADAR_BATCH_BACKLOG_THRESHOLD", 100)
    monkeypatch.setattr(main, "_radar_worker_timings", [])
    monkeypatch.setattr(benchmark, "_decoder_paused", threading.Event())
    monkeypatch.setattr(benchmark, "_decoder_resume", threading.Event())


@pytest.mark.parametrize("count,broken", [(0, False), (1, False), (4, False), (5, False), (2, True)])
def test_single_sentinel_drains_once(pipeline, count, broken):
    events = [(i, 7, "ABCDEF", -20) for i in range(count)]
    if broken:
        main.code_models.on_df11_batch.side_effect = OSError("offline")
    if events:
        main._enqueue_radar_events(events)
    main._radar_queue.put(main._RADAR_SENTINEL)
    worker = main._start_radar_processor()
    try:
        worker.join(0.5)
        assert not worker.is_alive()
        assert main._radar_queue.empty()
        for callback in (main.code_models.on_df11_batch, main.code_activity.add):
            assert [e for call in callback.call_args_list for e in call.args[0]] == events
    finally:
        if worker.is_alive():
            main._radar_queue.put(main._RADAR_SENTINEL)
            worker.join(1)


def test_paused_decoder_drains_before_disconnected_sender_stops(pipeline, monkeypatch, caplog):
    client = RadarCoreClient("/unused")
    event = (120, 7, "ABCDEF", -20)
    def decode(batch, *, integer_icao, include_clock, radar_observation_times):
        assert integer_icao and include_clock
        radar_observation_times.append(100.0)
        return [event]

    main.state.process_messages_batch.side_effect = decode
    main.code_models.on_df11_batch.side_effect = lambda batch: client.send_radar_event(
        10, 7, 0xABCDEF, -20)
    monkeypatch.setattr(main, "_radar_core_client", client)
    monkeypatch.setattr(main, "_radar_core_worker", None)
    benchmark._decoder_paused.set()
    main._msg_queue.put(("frame", None))
    monkeypatch.setattr(main, "_radar_thread", main._start_radar_processor())
    monkeypatch.setattr(main, "_decoder_thread", main._start_msg_processor())
    with caplog.at_level("INFO"):
        main._stop_ingestion()
    assert not main._decoder_thread.is_alive()
    assert not main._radar_thread.is_alive()
    main.code_activity.add.assert_called_once_with([event], observed_at=[100.0])
    assert client.stats()["radar_events_dropped_total"] == 1
    assert "discarded 1 radar events" in caplog.text


def test_full_stalled_queue_has_bounded_stop_and_reports_loss(caplog):
    inbox = queue.Queue(maxsize=1)
    inbox.put("queued")
    sentinel = object()
    release = threading.Event()
    received = []

    def consume():
        release.wait(2)
        received.append(inbox.get(timeout=1))

    worker = threading.Thread(target=consume)
    worker.start()
    try:
        start = time.monotonic()
        main._stop_queue_worker(worker, inbox, sentinel, timeout=0.03)
        assert time.monotonic() - start < 0.5
        assert "discarded 1 queued items" in caplog.text
    finally:
        release.set()
        worker.join(1)
    assert received == [sentinel]


def test_connected_sender_finishes_inflight_write_before_close(monkeypatch):
    client = RadarCoreClient("/unused")
    client._connected.set()
    client.send_radar_event(10, 7, 0xABCDEF, -20)
    item = client._send_queue.get_nowait()
    closed = []
    monkeypatch.setattr(client, "_close_connection", lambda: closed.append(client._outstanding_events()))

    def complete_write():
        time.sleep(0.03)
        with client._stats_lock:
            client._record_send_metrics_locked(item)

    writer = threading.Thread(target=complete_write)
    writer.start()
    client.stop()
    writer.join(1)
    assert closed == [0]


@pytest.fixture(autouse=True)
def restore_radar_input(monkeypatch):
    monkeypatch.setattr(main, "_radar_input_closed", False)
    monkeypatch.setattr(main, "_radar_drops", 0)
    monkeypatch.setattr(main, "_decoder_shutdown_drops", 0)
    monkeypatch.setattr(main, "_radar_offered_by_iid", Counter())
    monkeypatch.setattr(main, "_radar_losses_by_reason", {
        key: Counter() for key in ("queue_full", "input_closed", "shutdown_discard")
    })


def test_late_events_cannot_queue_behind_shutdown(pipeline, monkeypatch):
    client = RadarCoreClient("/unused")
    monkeypatch.setattr(main, "_radar_core_client", client)
    monkeypatch.setattr(main, "_radar_core_worker", None)
    monkeypatch.setattr(main, "_decoder_thread", None)
    monkeypatch.setattr(main, "_radar_thread", None)
    main._stop_ingestion()
    main._enqueue_radar_event((120, 7, "ABCDEF", -20))
    client.send_radar_event(10, 7, 0xABCDEF, -20)
    assert main._radar_queue.empty()
    assert main._radar_drops == 1
    assert client._send_queue.empty()
    assert client.stats()["radar_events_dropped_total"] == 1



def test_stalled_radar_shutdown_attributes_each_discarded_iid(pipeline, monkeypatch):
    inbox = queue.Queue(maxsize=2)
    monkeypatch.setattr(main, "_radar_queue", inbox)
    main._enqueue_radar_events([(120, 7, "ABCDEF", -20), (121, 8, "ABCDEF", -20)])
    stalled = Mock()
    stalled.is_alive.return_value = True
    main._stop_queue_worker(stalled, inbox, main._RADAR_SENTINEL, timeout=0,
                            on_discard=main._discard_radar_on_shutdown)
    stats = main._radar_event_loss_snapshot({})
    assert stats["observed_df11_by_iid"] == {7: 1, 8: 1}
    assert stats["radar_queue_losses_by_reason_iid"]["shutdown_discard"] == {7: 1, 8: 1}
    assert stats["radar_queue_events"] == 2
    assert inbox.get_nowait() is main._RADAR_SENTINEL



def test_dead_decoder_leaves_no_unreported_orphaned_frames():
    inbox = queue.Queue(maxsize=3)
    inbox.put("remaining")
    inbox.put("another")
    thread = threading.Thread(target=lambda: None)
    thread.start()
    thread.join()
    observed = []
    outcome = main._stop_queue_worker(thread, inbox, object(), timeout=0.03,
                                      on_discard=observed.append)
    assert outcome.stopped and outcome.discarded == 2
    assert observed == ["remaining", "another"]
    assert inbox.empty()


@pytest.mark.asyncio
async def test_graceful_shutdown_persists_normally_after_quiescence(monkeypatch):
    order = []

    def stopped_workers():
        order.append("workers")
        ok = main._QueueStopResult(stopped=True)
        return main._IngestionStopResult(ok, ok)

    async def recorder_shutdown(*, drain_state=True):
        order.append(("events", drain_state))

    async def close_visits(visits):
        assert visits == ["open visit"]
        order.append("visits")

    live = {"aircraft": ["seen in the last minute"]}

    def drain_all():
        live["aircraft"] = []
        return ["open visit"]

    receiver = SimpleNamespace(drain_all=drain_all, tracked=lambda: [],
                               get_snapshot=lambda: {"wanted": True, **live},
                               receiver=SimpleNamespace(commb=Mock()))
    monkeypatch.setattr(main.config, "COMMB_DIAGNOSTICS", True)
    monkeypatch.setattr(main, "_ghost_credible", lambda ac: True)
    store = Mock()
    store.save_open_visits.side_effect = lambda rows: order.append(("open visits", rows))
    store.write_minute.side_effect = lambda snapshot: order.append(("minute", snapshot))
    store.flush_registry_now.side_effect = lambda: order.append("registry")
    connection = Mock()
    connection.execute.side_effect = lambda sql: order.append(sql)
    store._connect.return_value = nullcontext(connection)
    monkeypatch.setattr(main, "event_recorder", SimpleNamespace(
        stop_collecting=lambda: order.append("pause"), shutdown=recorder_shutdown,
    ))
    monkeypatch.setattr(main, "state", receiver)
    monkeypatch.setattr(main, "stats_db", store)
    monkeypatch.setattr(main, "_stop_ingestion", stopped_workers)
    monkeypatch.setattr(main, "_close_expired_visits", close_visits)
    monkeypatch.setattr(main, "_write_receiver_minutes", lambda: order.append("receiver"))
    monkeypatch.setattr(main, "radar_tracks", Mock())
    monkeypatch.setattr(main.enrichment, "db", Mock())
    # The half hour that has begun is worked out and saved, after one still waiting.
    wind = main.wind.WindRecorder()
    wind.unsaved.append((0, [], None))
    wind.finish = lambda: wind.unsaved.append((1800, [], None))
    monkeypatch.setattr(main.wind, "recorder", wind)
    store.save_wind.side_effect = lambda ts, cells, model: order.append(("wind", ts))
    # A loss of GPS that could not be saved before.
    watch = main.gps_watch.Watch(hours={1800: [5, 0, 0, 1860]})
    monkeypatch.setattr(main.gps_watch, "watch", watch)
    store.save_gps.side_effect = lambda drops, hours: order.append(("gps", hours))
    await main._graceful_shutdown([])
    store.commb.flush.assert_called_once_with(receiver.receiver.commb, True)
    assert watch.hours == {}
    assert order == ["pause", ("gps", [(1800, 5, 0, 0, 1860)]), "workers", ("events", True), "visits", ("open visits", []),
                     ("minute", {"wanted": True, "aircraft": ["seen in the last minute"]}), "receiver", "registry", ("wind", 0), ("wind", 1800),
                     "PRAGMA wal_checkpoint(TRUNCATE)"]


@pytest.mark.asyncio
async def test_timed_out_real_beast_decoder_abandons_queue_without_accessing_live_state(monkeypatch, caplog):
    from aircraft_state import AircraftState
    from beast_client import BeastClient
    from event_recorder import EventRecorder
    from frame_queue import FrameQueue

    receiver = AircraftState()
    main_state_snapshot = Mock(side_effect=AssertionError("unsafe final aircraft snapshot"))
    drain_visits = Mock(side_effect=AssertionError("unsafe final visit drain"))
    receiver_minutes = Mock(side_effect=AssertionError("unsafe final receiver-minute read"))
    db = Mock()
    detached_events = Mock()
    detached_events.upsert_events = Mock()
    recorder = EventRecorder(receiver, detached_events)
    row = dict(kind="squawk", event_key="already-collected", icao="40621D", ts=time.time(), ts_last=time.time())
    recorder.pending[row["event_key"]] = row
    inbox = FrameQueue(maxsize=8)
    monkeypatch.setattr(main, "state", receiver)
    monkeypatch.setattr(main, "stats_db", db)
    monkeypatch.setattr(main, "event_recorder", recorder)
    monkeypatch.setattr(main, "_write_receiver_minutes", receiver_minutes)
    monkeypatch.setattr(main, "_msg_queue", inbox)
    monkeypatch.setattr(main, "_msg_drops", 0)
    monkeypatch.setattr(main, "_radar_thread", None)
    monkeypatch.setattr(main, "_radar_core_client", None)
    monkeypatch.setattr(main, "_radar_core_worker", None)
    monkeypatch.setattr(main, "_QUEUE_SHUTDOWN_TIMEOUT_S", 0.04)
    monkeypatch.setattr(main.config, "DECODE_BATCH_SIZE", 1)
    monkeypatch.setattr(main.config, "DECODE_BATCH_SIZE_MAX", 1)
    monkeypatch.setattr(receiver, "get_snapshot", main_state_snapshot)
    monkeypatch.setattr(receiver, "drain_all", drain_visits)
    periodic_event_drain = receiver.drain_event_updates
    periodic_position_sample = receiver.get_positions_snapshot
    event_reads, position_reads = [], []

    def drain_events(now, *, lock_timeout=None):
        event_reads.append(lock_timeout)
        assert lock_timeout is not None, "unsafe final aircraft event drain"
        return periodic_event_drain(now, lock_timeout=lock_timeout)

    def sample_positions(*, lock_timeout=None):
        position_reads.append(lock_timeout)
        assert lock_timeout is not None, "unsafe blocking aircraft position sample"
        return periodic_position_sample(lock_timeout=lock_timeout)

    monkeypatch.setattr(receiver, "drain_event_updates", drain_events)
    monkeypatch.setattr(receiver, "get_positions_snapshot", sample_positions)
    entered, release = threading.Event(), threading.Event()
    apply = receiver._apply_beast_message

    def stalled_apply(*args, **kwargs):
        # The production decoder calls this with the aircraft lock held.
        entered.set()
        release.wait(3)
        return apply(*args, **kwargs)

    monkeypatch.setattr(receiver, "_apply_beast_message", stalled_apply)
    worker = main._start_msg_processor()
    monkeypatch.setattr(main, "_decoder_thread", worker)
    raw = bytes.fromhex("8D40621D58C386435CC412692AD6")
    wire = b""
    for t in range(1, 5):
        body = (t * 12_000_000).to_bytes(6, "big") + b"<" + raw
        wire += b"3" + body.replace(b"", b"")

    async def serve(_reader, writer):
        try:
            writer.write(wire)
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    try:
        server = await asyncio.start_server(serve, "127.0.0.1", 0)
        async with server:
            client = BeastClient("127.0.0.1", server.sockets[0].getsockname()[1], on_batch=main._enqueue_frames)
            client._running = True
            with pytest.raises(ConnectionError, match="Remote closed"):
                await asyncio.wait_for(client._connect_and_read(), timeout=1)
        assert await asyncio.to_thread(entered.wait, 1)
        assert inbox.qsize() == 3
        # Start the actual event tasks while decoding is stalled. Both
        # attempt a read, but neither may block on the aircraft lock.
        recorder.start()
        async with asyncio.timeout(0.5):
            while not event_reads or not position_reads:
                await asyncio.sleep(0.005)
        start = time.monotonic()
        await asyncio.wait_for(main._graceful_shutdown([]), timeout=0.5)
        assert time.monotonic() - start < 0.5
        assert worker.is_alive()  # shutdown returned while the test still holds the lock
        assert main._decoder_shutdown_drops == 3
        assert main._radar_event_loss_snapshot({})["decoder_shutdown_messages"] == 3
        assert "skipping final live-state persistence" in caplog.text
        assert "in-flight work is not accounted as a queue drop" in caplog.text
        assert len(event_reads) == len(position_reads) == 1
        main_state_snapshot.assert_not_called()
        drain_visits.assert_not_called()
        receiver_minutes.assert_not_called()
        db.write_minute.assert_not_called()
        db.flush_registry_now.assert_not_called()
        detached_events.upsert_events.assert_called_once_with([row])
    finally:
        release.set()
        await asyncio.to_thread(worker.join, 1)
    assert not worker.is_alive()
    assert receiver.get_beast_decode_stats()["accepted"] == 1

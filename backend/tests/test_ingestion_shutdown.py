import queue
import threading
import time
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
    for event in events:
        main._radar_queue.put(event)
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
    main.state.process_messages_batch.return_value = [event]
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
    main.code_activity.add.assert_called_once_with([event])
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

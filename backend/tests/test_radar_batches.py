"""DF11 delivery through both bounded queues, including the legacy hex API."""
import queue
from collections import Counter

import pytest

import aircraft_state
import main
from beast_clock import TICKS_PER_US
from radar.activity import CodeActivity
from radar.code_models import CodeModels
from radar_core.client import RadarCoreClient


@pytest.fixture(autouse=True)
def isolated_admission(monkeypatch):
    monkeypatch.setattr(main, "_radar_offered_by_iid", Counter())
    monkeypatch.setattr(main, "_radar_losses_by_reason", {
        key: Counter() for key in ("queue_full", "input_closed", "shutdown_discard")
    })


@pytest.mark.parametrize("native", [False, True])
def test_live_integer_addresses_preserve_external_hex(monkeypatch, native):
    if native and not aircraft_state._NATIVE_DECODE:
        pytest.skip("Native decoder unavailable")
    monkeypatch.setattr(aircraft_state, "_NATIVE_DECODE", native)
    frames = [(dict(raw=bytes.fromhex(raw), signal=30, timestamp=120 + i), None)
              for i, raw in enumerate(["5D40621D4F94D0", "5D40621D4F94D7"])]
    public = aircraft_state.AircraftState().process_messages_batch(frames)
    live = aircraft_state.AircraftState().process_messages_batch(frames, integer_icao=True)
    assert len(public) == 1
    ticks, iid, addr, dbfs = public[0]
    assert (iid, addr) == (7, "40621D")
    assert live == [(ticks, iid, 0x40621D, dbfs)]


def test_batch_admission_activity_and_loss_at_both_limits(monkeypatch):
    client = RadarCoreClient("/unused")
    client._send_queue = queue.Queue(2)
    models = CodeModels()
    activity = CodeActivity()
    monkeypatch.setattr(main, "code_models", models)
    monkeypatch.setattr(main, "code_activity", activity)
    monkeypatch.setattr(main, "_radar_input_closed", False)
    monkeypatch.setattr(main, "_radar_queue", queue.Queue(5))
    monkeypatch.setattr(main, "_radar_drops", 0)
    monkeypatch.setattr(main, "_radar_worker_timings", [])
    observed = []

    def forward(events):
        observed.append(activity.summary())
        client.send_radar_events(events)

    models.radar_core_batch_sink = forward
    events = [(i * TICKS_PER_US, iid, 10 + i, None)
              for i, iid in enumerate([7, 0, 8, 7, 9, 10, 11])]
    main._enqueue_radar_events(events)
    assert main._radar_drops == 2
    worker = main._start_radar_processor()
    main._radar_queue.put(main._RADAR_SENTINEL, timeout=1)
    worker.join(1)
    assert not worker.is_alive()
    assert observed[0][7]["aircraft"] == 2
    assert set(observed[0]) == {7, 8, 9, 10, 11}
    losses = main._radar_event_loss_snapshot({})
    assert losses["radar_queue_losses_by_reason_iid"]["queue_full"] == {10: 1, 11: 1}
    assert losses["observed_df11_by_iid"] == {7: 2, 0: 1, 8: 1, 9: 1, 10: 1, 11: 1}
    stats = client.stats()
    assert stats["radar_events_seen_total"] == 4
    assert stats["radar_events_queued_total"] == 2
    assert stats["dropped_by_iid"] == {7: 1, 9: 1}
    assert list(client._event_queue_depth_samples) == [1, 2, 2, 2]
    first = client._send_queue.get_nowait()
    assert first[1:5] == (0.0, 7, 10, None)
    client.send_position_update(12, 51, 1, 3000, 1)
    assert client._collect_radar_event_batch(first)[0] == [first]
    assert client._send_queue.get_nowait()[1:5] == (2.0, 8, 12, None)


def test_batch_stale_and_stopped_attribution():
    client = RadarCoreClient("/unused")
    events = [(1.0, 4, 0x123456, None), (2.0, 9, 0xFFFFFF, -20)]
    client.send_radar_events(events)
    client._discard_stale_events()
    client.stop()
    client.send_radar_events(events)
    assert client._send_queue.empty()
    assert client.stats()["dropped_by_iid"] == {4: 2, 9: 2}
    assert client._outstanding_events() == 0



def test_real_decoder_carries_mapped_activity_time_through_closed_radar_admission(monkeypatch):
    from frame_queue import FrameQueue
    import benchmark

    monkeypatch.setattr(aircraft_state.time, "time", lambda: 6300)
    monkeypatch.setattr(main, "state", aircraft_state.AircraftState())
    activity = CodeActivity(lambda: 6300)
    monkeypatch.setattr(main, "code_activity", activity)
    monkeypatch.setattr(main, "_radar_input_closed", True)
    monkeypatch.setattr(main, "_radar_queue", queue.Queue(maxsize=1))
    monkeypatch.setattr(main, "_radar_drops", 0)
    inbox = FrameQueue(maxsize=10)
    sentinel = object()
    for index, packet in enumerate(("5D40621D4F94D0", "5D40621D4F94D7")):
        inbox.put((dict(raw=bytes.fromhex(packet), signal=30, timestamp=120 + index,
                        received_wall=6179 + index, received_mono=200 + index), None))
    inbox.put(sentinel)
    worker = benchmark.make_pause_aware_decoder(inbox, main.state, sentinel,
                                                radar_batch_sink=main._enqueue_radar_events)
    worker()
    assert main._radar_queue.empty()
    assert activity.summary()[7]["last_heard"] == pytest.approx(6179, abs=1e-4)
    stats = main._radar_event_loss_snapshot({})
    assert stats["observed_df11_by_iid"] == {7: 1}
    assert stats["radar_queue_losses_by_reason_iid"]["input_closed"] == {7: 1}
    assert stats["radar_queue_events"] == 1

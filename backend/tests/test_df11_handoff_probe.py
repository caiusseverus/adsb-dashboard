"""Offline A13 experiment; does not make the bypass available in production."""
import asyncio
import queue
import threading
from collections import Counter
from dataclasses import dataclass

import pytest

import aircraft_state
from beast_client import BeastClient
from beast_clock import TICKS_PER_S
from frame_queue import FrameQueue
import main
from radar.activity import CodeActivity
from radar.code_models import CodeModels
from radar_core import client as sender
from radar_core import protocol


def _wire():
    # All real Mode S frames, including acquisition, two directed DF11s, a
    # second ICAO and an ordinary DF17. Receiver times advance independently
    # of how TCP packet boundaries and host scheduling happen to fall.
    frames = (
        (1, "5D40621D4F94D0"),  # IID 0: proves address but is not radar work
        (2, "5D40621D4F94D7"),  # IID 7
        (3, "5D40621D4F94D8"),  # IID 8
        (4, "8D4840D6202CC371C32CE0576098"),
    )
    result = bytearray()
    for second, packet in frames:
        body = (second * TICKS_PER_S).to_bytes(6, "big") + b"\x1a" + bytes.fromhex(packet)
        kind = b"\x32" if len(packet) == 14 else b"\x33"
        result.extend(b"\x1a" + kind + body.replace(b"\x1a", b"\x1a\x1a"))
    return bytes(result)


async def _send_wire():
    async def serve(_reader, writer):
        try:
            wire = _wire()
            for offset in range(0, len(wire), 7):
                writer.write(wire[offset:offset + 7])
                await writer.drain()
                await asyncio.sleep(0)
        finally:
            writer.close()
            await writer.wait_closed()

    listener = await asyncio.start_server(serve, "127.0.0.1", 0)
    async with listener:
        source = BeastClient("127.0.0.1", listener.sockets[0].getsockname()[1],
                             on_batch=main._enqueue_frames)
        source._running = True
        with pytest.raises(ConnectionError, match="Remote closed"):
            await asyncio.wait_for(source._connect_and_read(), timeout=2)


@dataclass
class _Probe:
    client: sender.RadarCoreClient
    reached_sender: threading.Event
    admissions_finished: threading.Event
    sender_stats_entered: threading.Event
    release_sender_stats: threading.Event
    stats_errors: list[BaseException]
    decoder: threading.Thread
    radar: threading.Thread | None

    def close(self):
        self.release_sender_stats.set()
        main._stop_queue_worker(self.decoder, main._msg_queue, main._DECODE_SENTINEL, timeout=1)
        if self.radar is not None:
            main._stop_queue_worker(self.radar, main._radar_queue, main._RADAR_SENTINEL, timeout=1)
        assert self.decoder.is_alive() is False
        assert self.radar is None or not self.radar.is_alive()


def _setup(monkeypatch, direct: bool, *, capacity: int = 16, input_closed: bool = False):
    client = sender.RadarCoreClient("/unused", radar_event_batch_wait_s=0)
    client._send_queue = queue.Queue(maxsize=capacity)
    models = CodeModels()
    reached_sender = threading.Event()
    admissions_finished = threading.Event()
    count = 0

    def admit(events):
        nonlocal count
        reached_sender.set()
        client.send_radar_events(events)
        count += len(events)
        if count == 2:
            admissions_finished.set()

    models.radar_core_batch_sink = admit
    monkeypatch.setattr(main, "code_models", models)
    monkeypatch.setattr(main, "code_activity", CodeActivity())
    state = aircraft_state.AircraftState()
    state._clock_source = "df11-probe"
    monkeypatch.setattr(main, "state", state)
    monkeypatch.setattr(main, "_msg_queue", FrameQueue(maxsize=16))
    monkeypatch.setattr(main, "_radar_queue", queue.Queue(maxsize=16))
    monkeypatch.setattr(main, "_msg_drops", 0)
    monkeypatch.setattr(main, "_decoder_shutdown_drops", 0)
    monkeypatch.setattr(main, "_radar_drops", 0)
    monkeypatch.setattr(main, "_radar_offered_by_iid", Counter())
    monkeypatch.setattr(main, "_radar_losses_by_reason", {
        key: Counter() for key in ("queue_full", "input_closed", "shutdown_discard")
    })
    monkeypatch.setattr(main, "_radar_worker_timings", [])
    monkeypatch.setattr(main, "_radar_input_closed", False)
    monkeypatch.setattr(main.config, "INGEST_MODE", "beast")
    monkeypatch.setattr(main.config, "DECODE_BATCH_SIZE", 1)
    monkeypatch.setattr(main.config, "DECODE_BATCH_SIZE_MAX", 1)

    if direct:
        def direct_admission(events, *, observed_at=None):
            # Same DF11 observation and closed-input policy as the actual
            # ingress; only the worker dispatch and staging FIFO are skipped.
            # Release the admission gate before the potentially contested
            # sender lock, so the probe doesn't invent an additional wait.
            main.code_activity.add(events, observed_at=observed_at)
            with main._radar_input_lock:
                main._radar_offered_by_iid.update(event[1] for event in events)
                if main._radar_input_closed:
                    main._radar_drops += len(events)
                    main._radar_losses_by_reason["input_closed"].update(event[1] for event in events)
                    return
            models.on_df11_batch(events)

        monkeypatch.setattr(main, "_enqueue_radar_events", direct_admission)
    radar = None if direct else main._start_radar_processor()
    main._radar_input_closed = input_closed
    return _Probe(client, reached_sender, admissions_finished, threading.Event(), threading.Event(), [],
                  main._start_msg_processor(), radar)


def _decoded_wire(client):
    """Use the sender's exact batching and wire encoding, without a Unix socket."""
    frames = []
    while not client._send_queue.empty():
        first = client._send_queue.get_nowait()
        items, wait = client._collect_radar_event_batch(first)
        item = ("radar_event_batch", items, wait) if len(items) > 1 else first
        frame = protocol.dispatch(client._encode_item(item))
        if frame["t"] == protocol.MSG_RADAR_EVENT_BATCH:
            frames.extend(frame["e"])
        else:
            frames.append(frame)
    return frames


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", ["normal", "full", "closed", "offline_reconnect"])
async def test_direct_probe_preserves_order_and_accounting_away_from_lock_contention(monkeypatch, scenario):
    outcomes = []
    for direct in (False, True):
        with monkeypatch.context() as override:
            probe = _setup(override, direct, capacity=1 if scenario == "full" else 16,
                           input_closed=scenario == "closed")
            try:
                await _send_wire()
            finally:
                probe.close()
            if scenario == "offline_reconnect":
                # This is the same offline event discard invoked on a new
                # socket generation, with no socket I/O needed by the probe.
                probe.client._discard_stale_events()
            stats = probe.client.stats()
            input_loss = main._radar_event_loss_snapshot(stats)
            counts = main.state.get_beast_decode_stats()
            wire = _decoded_wire(probe.client)
            outcomes.append((wire, counts["accepted"], counts["rejected"],
                             main._msg_drops, input_loss["observed_df11_by_iid"],
                             input_loss["radar_queue_losses_by_reason_iid"],
                             stats["dropped_by_iid"]))
    assert outcomes[0] == outcomes[1]
    wire, accepted, rejected, drops, activity, loss, sender_losses = outcomes[1]
    assert (accepted, rejected, drops, activity) == (4, 0, 0, {7: 1, 8: 1})
    assert [event["i"] for event in wire] == {
        "normal": [7, 8], "full": [7], "closed": [], "offline_reconnect": [],
    }[scenario]
    if scenario == "normal":
        assert [event["a"] for event in wire] == [1_000_000.0, 2_000_000.0]
        assert {event["c"] for event in wire} == {0x40621D}
    elif scenario == "full":
        assert sender_losses == {8: 1}
    elif scenario == "closed":
        assert loss["input_closed"] == activity
    else:
        assert sender_losses == activity
        assert not any(loss.values())


@pytest.mark.asyncio
@pytest.mark.parametrize("direct", [False, True], ids=["staged", "experimental-direct"])
async def test_status_reduction_does_not_delay_staged_or_experimental_direct_admission(monkeypatch, direct):
    probe = _setup(monkeypatch, direct)
    original_summary = sender._int_percentile_summary
    probe.client._event_queue_depth_samples.extend((3, 1, 5))
    snapshots = []

    def controlled_summary(samples):
        # Stop the actual diagnostics computation, not the lock or admission
        # itself. Check both sides can finish before releasing diagnostics.
        if threading.current_thread() is diagnostics:
            probe.sender_stats_entered.set()
            if not probe.release_sender_stats.wait(3):
                raise TimeoutError("test did not release sender statistics")
        return original_summary(samples)

    def get_real_stats():
        try:
            snapshots.append(probe.client.stats())
        except Exception as exc:
            probe.stats_errors.append(exc)

    diagnostics = threading.Thread(target=get_real_stats, daemon=True)
    monkeypatch.setattr(sender, "_int_percentile_summary", controlled_summary)
    diagnostics.start()
    try:
        assert await asyncio.to_thread(probe.sender_stats_entered.wait, 1)
        await _send_wire()
        main._msg_queue.put(main._DECODE_SENTINEL, timeout=1)
        assert await asyncio.to_thread(probe.reached_sender.wait, 1)
        assert await asyncio.to_thread(probe.admissions_finished.wait, 1)
        await asyncio.to_thread(probe.decoder.join, 1)
        assert not probe.decoder.is_alive()
        assert main.state.get_beast_decode_stats()["accepted"] == 4
        assert diagnostics.is_alive()
    finally:
        probe.release_sender_stats.set()
        await asyncio.to_thread(diagnostics.join, 1)
        # This test already put the decoder sentinel; join before removing
        # the staging worker, in the same order as the production shutdown.
        await asyncio.to_thread(probe.decoder.join, 1)
        probe.close()
    assert not probe.stats_errors
    assert len(snapshots) == 1
    before = snapshots[0]
    assert before["radar_events_seen_total"] == before["radar_events_queued_total"] == 0
    assert before["event_queue_depth_p50"] == 3
    assert before["event_queue_depth_p95"] == before["event_queue_depth_max"] == 5
    current = probe.client.stats()
    assert current["radar_events_seen_total"] == current["radar_events_queued_total"] == 2
    assert current["radar_events_dropped_total"] == 0
    assert main.state.get_beast_decode_stats()["accepted"] == 4
    assert main._radar_event_loss_snapshot(current)["observed_df11_by_iid"] == {7: 1, 8: 1}
    frames = _decoded_wire(probe.client)
    assert [event["i"] for event in frames] == [7, 8]
    assert [event["a"] for event in frames] == [1_000_000, 2_000_000]
    assert all(event["c"] == 0x40621D for event in frames)
    assert [event["clock"] for event in frames] == [
        {"v": 1, "src": "df11-probe", "epoch": 0, "raw": second * TICKS_PER_S,
         "ticks": (second - 1) * TICKS_PER_S}
        for second in (2, 3)
    ]


def test_native_parser_reuses_storage_that_a_future_handoff_must_own():
    """A queued view into the current parser's scratch array is unsafe."""
    import decode_cffi

    try:
        if not decode_cffi.has_beast_parser():
            pytest.skip("native Beast parser not available")
        parser = decode_cffi.BeastParser()
    except (OSError, RuntimeError):
        pytest.skip("native Beast parser not available")

    def packet(raw):
        return b"\x1a\x32" + b"\x00\x00\x00\x00\x00\x01\x3c" + raw

    first, second = bytes.fromhex("5D40621D4F94D7"), bytes.fromhex("5D40621D4F94D8")
    output, _, _ = parser.parse_mode_s_chunk(packet(first))
    queued_view = decode_cffi._ffi.buffer(parser._frames[0].payload, len(first))
    assert output[0]["raw"] == bytes(queued_view) == first

    next_output, _, _ = parser.parse_mode_s_chunk(packet(second))
    assert next_output[0]["raw"] == bytes(queued_view) == second
    assert output[0]["raw"] == first  # the production path's copy is intentional

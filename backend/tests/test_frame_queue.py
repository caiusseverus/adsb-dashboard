"""The live Beast queue admits and accounts for individual frames across reads."""
import queue
import threading
import time
from unittest.mock import Mock

import pytest

import benchmark
import config
from frame_queue import FrameQueue


def frames(start, count):
    return [{"sequence": seq, "received_mono": 42.0} for seq in range(start, start + count)]


def test_partial_read_admission_and_recovery_keep_mixed_stream_fifo():
    inbox = FrameQueue(maxsize=5)
    before = time.monotonic()
    assert inbox.put_frames([], None) == 0
    assert inbox.put_frames(frames(1, 3), None) == 0
    assert inbox.put_frames(frames(1, 4), "west") == 2
    assert inbox.full() and inbox.qsize() == 5
    assert inbox.put_frames(frames(1, 3), "east") == 3
    first = [inbox.get_nowait() for _ in range(2)]
    assert inbox.put_frames(frames(4, 2), "east") == 0
    delivered = first + [inbox.get_nowait() for _ in range(5)]
    assert [(msg["sequence"], source) for msg, source in delivered] == [
        (1, None), (2, None), (3, None), (1, "west"), (2, "west"), (4, "east"), (5, "east"),
    ]
    after = time.monotonic()
    for msg, _ in delivered:
        assert msg["received_mono"] == 42.0
        assert before <= msg["enqueued_mono"] <= after
        inbox.task_done()
    assert inbox.unfinished_tasks == 0
    with pytest.raises(queue.Empty):
        inbox.get_nowait()


@pytest.mark.parametrize("count", [0, 1, 16, 17, 128, 129, 14995, 20005])
def test_decoder_preserves_admitted_order_across_read_and_batch_boundaries(monkeypatch, count):
    monkeypatch.setattr(config, "DECODE_BATCH_SIZE", 16)
    monkeypatch.setattr(config, "DECODE_BATCH_SIZE_MAX", 128)
    monkeypatch.setattr(config, "DECODE_BATCH_BACKLOG_THRESHOLD", 64)
    inbox = FrameQueue(maxsize=20000)
    stop = object()
    expected = []
    dropped = 0
    for start in range(0, count, 241):
        source = "aux" if (start // 241) % 2 else None
        chunk = frames(start, min(count - start, 241))
        expected.extend((msg["sequence"], source) for msg in chunk)
        dropped += inbox.put_frames(chunk, source)
    assert dropped == max(count - inbox.maxsize, 0)
    assert inbox.qsize() == count - dropped
    state = Mock()
    state.process_messages_batch.side_effect = lambda batch: [
        (msg["sequence"], source) for msg, source in batch
    ]
    replies = []
    run = benchmark.make_pause_aware_decoder(inbox, state, stop, replies.append)
    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    inbox.put(stop, timeout=2)
    worker.join(2)
    assert not worker.is_alive()
    assert inbox.empty()
    assert replies == expected[:inbox.maxsize]
    sizes = [len(call.args[0]) for call in state.process_messages_batch.call_args_list]
    assert all(1 <= n <= 128 for n in sizes)
    if count >= 128:
        assert max(sizes) == 128


def test_paused_decoder_stops_at_marker_without_consuming_later_items(monkeypatch):
    paused = threading.Event()
    paused.set()
    resume = threading.Event()
    waiting = threading.Event()
    original_wait = resume.wait

    def wait_for_resume():
        waiting.set()
        return original_wait(2)

    monkeypatch.setattr(resume, "wait", wait_for_resume)
    monkeypatch.setattr(benchmark, "_decoder_paused", paused)
    monkeypatch.setattr(benchmark, "_decoder_resume", resume)
    inbox = FrameQueue(maxsize=16)
    stop = object()
    state = Mock()
    state.process_messages_batch.return_value = []
    run = benchmark.make_pause_aware_decoder(inbox, state, stop)
    worker = threading.Thread(target=run, daemon=True)
    inbox.put_frames(frames(0, 2), None)
    worker.start()
    try:
        assert waiting.wait(1)
        assert inbox.put_frames(frames(2, 3), "aux") == 0
        inbox.put_nowait(stop)
        inbox.put_frames(frames(5, 1), None)
        state.process_messages_batch.assert_not_called()
    finally:
        benchmark.resume_decoder_for_shutdown()
        worker.join(2)
    assert not worker.is_alive()
    delivered = [msg["sequence"] for call in state.process_messages_batch.call_args_list
                 for msg, _ in call.args[0]]
    assert delivered == list(range(5))
    assert inbox.get_nowait()[0]["sequence"] == 5
    assert inbox.empty()


def test_single_frame_wakes_waiting_decoder_without_fill_delay():
    inbox = FrameQueue(maxsize=16)
    stop = object()
    applied = threading.Event()
    state = Mock()

    def apply(batch):
        applied.set()
        return []

    state.process_messages_batch.side_effect = apply
    run = benchmark.make_pause_aware_decoder(inbox, state, stop)
    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    try:
        assert inbox.put_frames(frames(0, 1), None) == 0
        assert applied.wait(1)
    finally:
        inbox.put(stop, timeout=1)
        worker.join(2)
    assert not worker.is_alive()
    state.process_messages_batch.assert_called_once()


def test_take_available_bounds_the_batch_and_leaves_marker_for_next_get():
    inbox = FrameQueue(maxsize=8)
    stop = object()
    inbox.put_frames(frames(0, 5), None)
    inbox.put_nowait(stop)
    inbox.put_frames(frames(5, 2), "aux")
    batch = [inbox.get_nowait()]
    inbox.take_available(batch, 3, stop)
    assert [msg["sequence"] for msg, _ in batch] == [0, 1, 2]
    assert inbox.qsize() == 5
    inbox.take_available(batch, 8, stop)
    assert [msg["sequence"] for msg, _ in batch] == [0, 1, 2, 3, 4]
    assert inbox.get_nowait() is stop
    assert inbox.qsize() == 2


@pytest.mark.parametrize("native", [False, True])
def test_batched_parser_matches_single_delivery_across_split_escape(native):
    from beast_client import BeastClient

    messages, reads = [], []
    single = BeastClient("localhost", 1, messages.append)
    grouped = BeastClient("localhost", 1, on_batch=reads.append)
    if native and grouped._native_parser is None:
        pytest.skip("Native parser unavailable")
    frame = b"\x1a2" + bytes(5) + b"\x01\x1a\x1a" + b"abcdefg"
    end = frame.replace(b"\x01", b"\x02")
    for index, chunk in enumerate([frame[:9], frame[9:] + frame * 200 + end, frame]):
        for client in (single, grouped):
            receipt = {"received_mono": index, "source": "receiver"}
            if native:
                client._parse_frames_native(chunk, receipt)
            else:
                client._buf.extend(chunk)
                client._parse_frames(receipt)
    assert [len(read) for read in reads] == [202, 1]
    assert [frame for read in reads for frame in read] == messages
    assert all(msg["read_end_ticks"] == 2 for msg in reads[0])
    assert messages[-1]["sequence"] == 203
    assert messages[-1]["read_end_ticks"] == 1
    assert messages[0]["signal"] == 0x1A

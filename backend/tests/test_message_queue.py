"""The message queue must hold the backlog a paused feed delivers at once."""

import asyncio

import main

# Largest delivery in an hour of recorded traffic, after a pause in the feed.
LARGEST_RECORDED_BURST = 14_995


def _run_with_burst(monkeypatch, runner, count):
    """Run `runner` with a client that delivers `count` messages in one go."""
    names = []

    class BurstClient:
        def __init__(self, host, port, on_batch, name="Beast", connections=0, silent_after_s=0, control=None, inbox=None):
            assert inbox is main._msg_queue
            assert (control is not None) == (name == "receiver")
            self.connections = connections
            names.append(name)
            self._on_batch = on_batch

        async def run(self):
            self._on_batch([{"n": n} for n in range(count)])

    monkeypatch.setattr(main, "BeastClient", BurstClient)
    monkeypatch.setattr(main, "_msg_queue", main.FrameQueue(maxsize=main._MSG_QUEUE_MAX))
    monkeypatch.setattr(main, "_msg_drops", 0)
    monkeypatch.setattr(main.state.receiver, "drops", 0)
    asyncio.run(runner())
    return names


def test_largest_recorded_burst_is_not_dropped(monkeypatch):
    _run_with_burst(monkeypatch, main._beast_runner, LARGEST_RECORDED_BURST)
    assert main._msg_drops == 0
    assert main._msg_queue.qsize() == LARGEST_RECORDED_BURST


def test_overflow_is_still_bounded_and_counted(monkeypatch):
    _run_with_burst(monkeypatch, main._beast_runner, main._MSG_QUEUE_MAX + 5)
    assert main._msg_drops == 5
    assert main._msg_queue.qsize() == main._MSG_QUEUE_MAX


def test_each_runner_names_its_stream(monkeypatch):
    assert _run_with_burst(monkeypatch, main._beast_runner, 0) == ["receiver"]
    assert _run_with_burst(
        monkeypatch, lambda: main._mlat_runner("feed-a", "localhost", 1), 0
    ) == ["MLAT feed-a"]

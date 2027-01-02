import asyncio
import logging
import threading

import pytest

import memory_cleanup


class Collector:
    """gc, as it is up to Python 3.13; from 3.14 the third threshold stays 0."""

    def __init__(self, settable):
        self.settable, self.threshold, self.full = settable, (2000, 10, 10 if settable else 0), 0

    def get_threshold(self):
        return self.threshold

    def set_threshold(self, young, middle, full):
        self.threshold = young, middle, full if self.settable else 0

    def collect(self):
        self.full += 1
        return 7


@pytest.mark.parametrize("settable", [True, False])
def test_the_full_clean_up_is_held_off_where_python_allows_it(monkeypatch, settable):
    collector = Collector(settable)
    monkeypatch.setattr(memory_cleanup, "gc", collector)
    memory_cleanup.hold_off()
    assert collector.threshold == (2000, 10, memory_cleanup.NEVER if settable else 0)
    if not settable:
        asyncio.run(memory_cleanup.nightly())    # ends at once
        assert collector.full == 0


@pytest.mark.parametrize("longitude, hour", [(None, 3), (0.0, 3), (-120.0, 11), (150.0, 17)])
def test_it_is_made_once_a_night_at_three_by_the_sun(monkeypatch, longitude, hour):
    collector, clock, made = Collector(True), [1_800_000_000 // 86400 * 86400 + 20 * 3600], []

    async def sleep(seconds):
        if collector.full > len(made):
            made.append(clock[0])
        clock[0] += seconds
        if len(made) == 3:
            raise asyncio.CancelledError
    monkeypatch.setattr(memory_cleanup, "gc", collector)
    monkeypatch.setattr(memory_cleanup.asyncio, "sleep", sleep)
    monkeypatch.setattr(memory_cleanup.time, "time", lambda: clock[0])
    monkeypatch.setattr(memory_cleanup.config, "RECEIVER_LON", longitude)
    memory_cleanup.hold_off()
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(memory_cleanup.nightly())
    assert [t % 86400 / 3600 for t in made] == [hour] * 3 and made[2] - made[0] == 2 * 86400


def test_the_log_shows_each_one():
    import main  # noqa: F401  which says what is logged
    assert memory_cleanup.log.isEnabledFor(logging.INFO)


def test_freed_memory_is_given_back_every_minute_off_the_event_loop(monkeypatch):
    waits, given = [], []

    async def sleep(seconds):
        waits.append(seconds)
        if len(waits) == 3:
            raise asyncio.CancelledError
    monkeypatch.setattr(memory_cleanup.asyncio, "sleep", sleep)
    monkeypatch.setattr(memory_cleanup, "malloc_trim", lambda pad: given.append((pad, threading.current_thread())))
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(memory_cleanup.give_back())
    assert waits == [memory_cleanup.GIVE_BACK_S] * 3
    assert [pad for pad, _ in given] == [0, 0] and all(t is not threading.main_thread() for _, t in given)
    monkeypatch.setattr(memory_cleanup, "malloc_trim", None)
    asyncio.run(memory_cleanup.give_back())      # a system without it: nothing to do

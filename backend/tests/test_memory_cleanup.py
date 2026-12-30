import asyncio
import logging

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
def test_the_full_clean_up_is_held_off_and_made_hourly_where_python_allows_it(monkeypatch, settable):
    collector, waits = Collector(settable), []

    async def sleep(seconds):
        waits.append(seconds)
        if len(waits) == 3:
            raise asyncio.CancelledError
    monkeypatch.setattr(memory_cleanup, "gc", collector)
    monkeypatch.setattr(memory_cleanup.asyncio, "sleep", sleep)
    memory_cleanup.hold_off()
    assert collector.threshold == (2000, 10, memory_cleanup.NEVER if settable else 0)
    if settable:
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(memory_cleanup.hourly())
    else:
        asyncio.run(memory_cleanup.hourly())
    assert (waits, collector.full) == (([3600] * 3, 2) if settable else ([], 0))


def test_the_log_shows_each_one():
    import main  # noqa: F401  which says what is logged
    assert memory_cleanup.log.isEnabledFor(logging.INFO)

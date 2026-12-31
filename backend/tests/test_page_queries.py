"""Slow page reads: few at once, shared when asked for together, and out of live work's way."""
import asyncio
import threading
import time
from types import SimpleNamespace

import pytest

import page_queries


def test_only_a_few_run_at_once():
    lock, now, most = threading.Lock(), [0], [0]

    def read(n):
        with lock:
            now[0] += 1
            most[0] = max(most[0], now[0])
        time.sleep(.01)
        with lock:
            now[0] -= 1
        return n

    async def crowd():
        return await asyncio.gather(*(page_queries.run(read, n) for n in range(30)))
    assert asyncio.run(crowd()) == list(range(30))
    assert most[0] == page_queries.THREADS


def test_the_same_question_asked_together_is_read_once_and_again_later():
    calls = []

    def read(days, codes=None):
        calls.append((days, codes))
        time.sleep(.02)
        return [days]

    async def pages():
        first = await asyncio.gather(*(page_queries.run(read, 7, codes=["A320"]) for _ in range(5)),
                                     page_queries.run(read, 30))
        await asyncio.sleep(0)
        return first, await page_queries.run(read, 7, codes=["A320"])
    together, later = asyncio.run(pages())
    assert together == [[7]] * 5 + [[30]] and later == [7]
    assert sorted(calls, key=str) == sorted([(7, ["A320"]), (30, None), (7, ["A320"])], key=str)
    assert not page_queries._running


def test_a_failure_reaches_every_caller_and_is_not_remembered():
    outcomes = [ValueError("no"), "fine"]

    def read():
        time.sleep(.01)
        result = outcomes.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    async def pages():
        failed = await asyncio.gather(*(page_queries.run(read) for _ in range(3)), return_exceptions=True)
        await asyncio.sleep(0)
        return failed, await page_queries.run(read)
    failed, later = asyncio.run(pages())
    assert [type(e) for e in failed] == [ValueError] * 3 and later == "fine"


def test_one_caller_giving_up_leaves_the_others_their_answer():
    go = threading.Event()

    def read():
        go.wait(5)
        return "answer"

    async def pages():
        gone, stays = (asyncio.create_task(page_queries.run(read)) for _ in range(2))
        await asyncio.sleep(.01)
        gone.cancel()
        with pytest.raises(asyncio.CancelledError):
            await gone
        go.set()
        return await stays
    assert asyncio.run(pages()) == "answer"


def test_live_work_does_not_wait_behind_pages():
    go = threading.Event()

    async def busy():
        pages = [asyncio.create_task(page_queries.run(lambda n: go.wait(5), n)) for n in range(40)]
        await asyncio.sleep(.01)
        try:
            return await asyncio.wait_for(asyncio.to_thread(lambda: "saved"), 2)
        finally:
            go.set()
            await asyncio.gather(*pages)
    assert asyncio.run(busy()) == "saved"


def test_memory_is_given_back_once_the_pages_are_quiet(monkeypatch):
    trimmed = threading.Event()
    monkeypatch.setattr(page_queries, "_IDLE_S", .01)
    monkeypatch.setattr(page_queries, "_malloc_trim", lambda pad: trimmed.set())

    async def page():
        await page_queries.run(time.sleep, 0)
        assert not trimmed.is_set()
        await asyncio.sleep(.05)
    asyncio.run(page())
    assert trimmed.wait(2)


def test_a_large_answer_is_encoded_in_the_reading_thread(monkeypatch):
    encode, threads = page_queries.orjson.dumps, []
    monkeypatch.setattr(page_queries, "orjson", SimpleNamespace(
        dumps=lambda answer: threads.append(threading.current_thread()) or encode(answer)))
    response = asyncio.run(page_queries.answer(lambda days, height: {"asked": [days, height]}, 7, height=None))
    assert response.body == b'{"asked":[7,null]}' and response.media_type == "application/json"
    assert threads[0].name.startswith("page-query")

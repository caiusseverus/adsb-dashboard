"""The first-run screen's routes and the connection test."""
import asyncio
import time

import pytest
from fastapi import HTTPException

import admin
import config
import receiver_location
import receiver_probe
import settings_api
import settings_store
from db import StatsDB


@pytest.fixture
def fresh(tmp_path, monkeypatch):
    for name in settings_store.MOVED:
        monkeypatch.delenv(name, raising=False)
    for name in ("BEAST_HOST", "BEAST_PORT", "HOME_COUNTRY", "RECEIVER_LAT", "RECEIVER_LON", "MLAT_SERVERS"):
        monkeypatch.setattr(config, name, getattr(config, name))
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "s.db")
    monkeypatch.setattr(config, "ENV_FILE", tmp_path / "none")
    db = StatsDB()
    for module in (settings_api, admin, receiver_location):
        monkeypatch.setattr(module, "stats_db", db)
    told = []
    monkeypatch.setattr(settings_api, "on_change", told.append)
    settings_store.load(db)
    return db, told


def _setup(**answers):
    return asyncio.run(settings_api.finish_setup(settings_api.Setup(**{"host": "pi", "port": 30005} | answers)))


def test_the_answers_are_saved_and_used_at_once(fresh):
    db, told = fresh
    assert asyncio.run(settings_api.get_setup())["needed"]
    _setup(lat=51.5, lon=-0.25, country="United Kingdom", password="long enough")
    assert (config.BEAST_HOST, config.HOME_COUNTRY) == ("pi", "United Kingdom")
    assert (config.RECEIVER_LAT, config.RECEIVER_LON) == (51.5, -0.25)
    assert admin.is_set() and "BEAST_HOST" in told[0]
    assert not asyncio.run(settings_api.get_setup())["needed"]


def test_only_the_receiver_is_needed_and_only_once(fresh):
    _setup()
    assert not admin.is_set()
    with pytest.raises(HTTPException) as refused:
        _setup(password="another one")
    assert refused.value.status_code == 409 and not admin.is_set()


@pytest.mark.parametrize("answers", [{"host": "http://pi"}, {"lat": 5.0}, {"country": "Atlantis"}, {"password": "short"}])
def test_a_wrong_answer_leaves_the_screen_open(fresh, answers):
    with pytest.raises(HTTPException) as refused:
        _setup(**answers)
    assert refused.value.status_code == 400
    assert settings_store.setup_needed(fresh[0])


async def _probe(send, close=False):
    async def answer(_reader, writer):
        writer.write(send)
        await writer.drain()
        if close:
            writer.close()
    server = await asyncio.start_server(answer, "127.0.0.1", 0)
    try:
        return await receiver_probe.test("127.0.0.1", server.sockets[0].getsockname()[1], 0.4)
    finally:
        server.close()  # "async with" would wait for the open connection, on Python 3.12 without end


def test_the_connection_test_tells_the_cases_apart():
    frame = b"\x1a3" + bytes(6) + b"\x40" + bytes.fromhex("8D40621D58C382D690C8AC2863A7")
    assert asyncio.run(_probe(frame * 4)) == "messages"
    assert asyncio.run(_probe(b"")) == "silent"
    assert asyncio.run(_probe(b"HTTP/1.1 400 Bad Request\r\n", close=True)) == "silent"
    assert asyncio.run(receiver_probe.test("127.0.0.1", 1, 1)) == "refused"
    assert asyncio.run(receiver_probe.test("no-such-host.invalid", 30005, 5)) in ("not_found", "no_answer")


def test_restart_is_offered_only_where_something_starts_it_again(monkeypatch):
    monkeypatch.setattr(config, "INSTALLED_AS", "")
    with pytest.raises(HTTPException):
        asyncio.run(settings_api.restart(settings_api.Empty()))


def test_of_two_setups_at_once_only_one_is_taken(fresh, monkeypatch):
    needed = settings_store.setup_needed

    def slow(db):
        answer = needed(db)
        time.sleep(.05)
        return answer
    monkeypatch.setattr(settings_store, "setup_needed", slow)

    async def both():
        return await asyncio.gather(*(settings_api.finish_setup(settings_api.Setup(host=host, port=30005))
                                      for host in ("one", "two")), return_exceptions=True)
    results = asyncio.run(both())
    refused = [r for r in results if isinstance(r, HTTPException)]
    assert [r.status_code for r in refused] == [409] and {"ok": True} in results
    assert config.BEAST_HOST == ("one" if results[0] == {"ok": True} else "two")

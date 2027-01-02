import asyncio
import sys

import pytest
from fastapi import HTTPException

import config
import settings_store
from db import StatsDB
from mode_ac import api
from mode_ac.catalog import Catalog, MAX_HISTORY, MAX_SITES

FIT = dict(lat=49.04, lon=1.23, period_s=4.624, last_seen=100, aircraft=52, forward=512,
           reverse=22, alt_lat=49.04, alt_lon=1.24, split_km=.1)


def test_catalog_separates_beams_and_keeps_pins_out_of_history(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    catalog = Catalog(tmp_path)
    catalog.merge([FIT, dict(FIT, period_s=6.0)], [51, 0])
    a, b = api.overview()["tracks"]
    assert a["id"] != b["id"]
    api.verify(a["id"], api.Pin(lat=50, lon=2, note="Satellite"))
    for i in range(14):
        catalog.merge([dict(FIT, last_seen=101+i, lat=49.041)], [51, 0])
    a, b = api.overview()["tracks"]
    assert a["pin_lat"] == 50 and a["lat"] == 49.041
    assert len(a["history"]) == MAX_HISTORY
    assert a["history"][0]["last_seen"] == 114
    assert b["last_seen"] == 100 and b["pin_lat"] is None
    assert api.unpin(a["id"])["pin_lat"] is None
    with pytest.raises(HTTPException) as error:
        api.unpin("7")
    assert error.value.status_code == 404


def test_catalog_retains_pins_at_capacity(tmp_path):
    catalog = Catalog(tmp_path)
    catalog.merge([FIT], [51, 0])
    catalog.pin("ac-1", 50, 2)
    for i in range(MAX_SITES + 2):
        catalog.merge([dict(FIT, lon=i+3, last_seen=i+102)], [51, 0])
    assert len(catalog.tracks()) == MAX_SITES
    assert catalog.tracks()[0]["pin_lon"] == 2


def test_new_listener_needs_new_permission(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "settings.db")
    monkeypatch.setattr(settings_store, "_running", {})
    for name in [*settings_store.SETTINGS, "RECEIVER_ALT_SET"]:
        monkeypatch.setattr(config, name, getattr(config, name))
    db = StatsDB()
    settings_store.save(db, {"INGEST_MODE": "beast", "MODE_AC_RADAR_ENABLED": True})
    assert settings_store.mode_ac_endpoint()
    settings_store.save(db, {"BEAST_HOST": "other"})
    assert settings_store.mode_ac_endpoint() is None


def test_pressure_and_json_only_pause(monkeypatch):
    monkeypatch.setattr(config, "MODE_AC_RADAR_ENABLED", True)
    monkeypatch.setattr(config, "RECEIVER_LAT", 51)
    monkeypatch.setattr(config, "RECEIVER_LON", 0)
    monkeypatch.setattr(settings_store, "_running", {"INGEST_MODE": "readsb"})
    assert api._target()[0] is None
    monkeypatch.setattr(settings_store, "_running", {"INGEST_MODE": "hybrid"})
    policy = dict(memory_level="high", queue_level="normal", mem_total_mb=2048, mem_available_mb=1024)
    monkeypatch.setattr(api.memory_policy, "get_status", lambda: policy)
    assert api._target()[0] is None
    policy.update(memory_level="normal", mem_available_mb=590)
    assert api._target()[0] is None
    if sys.platform == "linux":
        policy.update(mem_available_mb=1024)
        assert api._target()[0] is not None


@pytest.mark.asyncio
async def test_disabled_no_worker_or_recording(monkeypatch):
    monkeypatch.setattr(config, "MODE_AC_RADAR_ENABLED", False)
    task = asyncio.create_task(api.supervise())
    await asyncio.sleep(0)
    assert api._worker is None and api._status["state"] == "off"
    with pytest.raises(HTTPException):
        await api.record({})
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


@pytest.mark.skipif(sys.platform != "linux", reason="Linux worker")
@pytest.mark.asyncio
async def test_splitter_capture_and_shutdown(tmp_path, monkeypatch):
    import decode_cffi
    if not decode_cffi.has_beast_parser():
        pytest.skip("Native decoder required")
    ready = asyncio.Event()
    closed = asyncio.Event()
    frame = b"\x1a1" + (12000000).to_bytes(6, "big") + b"\x4d\x10\x11"

    async def splitter(reader, writer):
        assert await reader.readexactly(3) == b"\x1a1J"
        ready.set()
        try:
            while not reader.at_eof():
                writer.write(frame * 512)
                await writer.drain()
                await asyncio.sleep(.1)
        except ConnectionError:
            pass
        finally:
            writer.close()
            closed.set()

    server = await asyncio.start_server(splitter, "127.0.0.1", 0)
    target = (*server.sockets[0].getsockname(), 51, 0)
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "MODE_AC_RADAR_ENABLED", True)
    monkeypatch.setattr(api, "_target", lambda: (target, ""))
    monkeypatch.setattr(api, "_status", {})
    async with server:
        task = asyncio.create_task(api._run(target))
        try:
            async with asyncio.timeout(15):
                await ready.wait()
                while not api._status.get("mode_ac"):
                    await asyncio.sleep(.1)
                assert api._status["mode_s"] == 0
                await api.record({})
                while not api._status.get("recorded_bytes"):
                    await asyncio.sleep(.1)
                assert (tmp_path / "mode-ac.beast").read_bytes().startswith(frame)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await asyncio.wait_for(closed.wait(), 3)
        assert api._worker is None


def test_independent_collector_and_fit_limits(monkeypatch):
    policy = dict(memory_level="normal", queue_level="normal", mem_total_mb=1845, mem_available_mb=650)
    stop, defer, _ = api._limits(policy, False)
    assert not stop and "704 MiB" in defer
    policy.update(mem_available_mb=910, queue_level="elevated")
    stop, defer, since = api._limits(policy, True)
    assert not stop and "elevated Mode S queue" in defer and since is None
    monkeypatch.setattr(api.time, "monotonic", lambda: 100)
    policy.update(queue_level="high")
    assert api._limits(policy, False)[0]
    assert api._limits(policy, True)[2] == 100
    policy.update(queue_level="critical")
    assert not api._limits(policy, True, 41)[0]
    assert "critical Mode S queue" in api._limits(policy, True, 40)[0]
    policy.update(queue_level="normal")
    assert api._limits(policy, True, 40) == ("", "", None)
    policy.update(mem_available_mb=511)
    assert "512 MiB" in api._limits(policy, True)[0]
    policy.update(mem_available_mb=900, memory_level="high")
    assert "high memory" in api._limits(policy, True)[0]


@pytest.mark.skipif(sys.platform != "linux", reason="Linux worker")
@pytest.mark.asyncio
async def test_delayed_fit_keeps_receiver_epoch(tmp_path, monkeypatch):
    import decode_cffi
    if not decode_cffi.has_beast_parser():
        pytest.skip("Native decoder required")
    policy = dict(memory_level="normal", queue_level="elevated", mem_total_mb=1845, mem_available_mb=900)
    monkeypatch.setattr(api.memory_policy, "get_status", lambda: policy)
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "MODE_AC_RADAR_ENABLED", True)
    monkeypatch.setattr(api, "_status", {})
    closed = asyncio.Event()

    async def splitter(reader, writer):
        try:
            assert await reader.readexactly(3) == b"\x1a1J"
            for sec in range(1, 1901):
                stamp = (sec * 12000000).to_bytes(6, "big").replace(b"\x1a", b"\x1a\x1a")
                writer.write(b"\x1a1" + stamp + b"\x4d\x10\x11")
            await writer.drain()
            await reader.read()
        finally:
            writer.close()
            closed.set()

    server = await asyncio.start_server(splitter, "127.0.0.1", 0)
    target = (*server.sockets[0].getsockname(), 51, 0)
    monkeypatch.setattr(api, "_target", lambda: (target, ""))
    async with server:
        task = asyncio.create_task(api._run(target))
        try:
            async with asyncio.timeout(18):
                while not api._status.get("fit_due"):
                    await asyncio.sleep(.1)
                assert "elevated Mode S queue" in api._status["reason"]
                assert "matches" not in api._status
                monkeypatch.setattr(api, "_collection_only", False)
                await api.collection_only(api.CollectionMode(enabled=True))
                policy["queue_level"] = "normal"
                while not api._status["reason"].startswith("Collection only"):
                    await asyncio.sleep(.1)
                assert "matches" not in api._status
                await api.collection_only(api.CollectionMode(enabled=False))
                while "matches" not in api._status:
                    await asyncio.sleep(.1)
                assert api._status["duration_s"] == 1899
                assert api._status["resets"] == api._status["matches"] == 0
                assert not api._status["recording"] and not api._status["fit_due"]
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await asyncio.wait_for(closed.wait(), 3)


@pytest.mark.asyncio
async def test_collection_only_session(monkeypatch):
    monkeypatch.setattr(api, "_collection_only", False)
    monkeypatch.setattr(api, "_status", {"state": "collecting"})
    monkeypatch.setattr(config, "MODE_AC_RADAR_ENABLED", True)
    hold = api.CollectionMode(enabled=True)
    await api.collection_only(hold)
    assert api.overview()["collection_only"]
    await api.collection_only(api.CollectionMode(enabled=False))
    assert not api.overview()["collection_only"]
    api._status["fit_granted"] = True
    with pytest.raises(HTTPException):
        await api.collection_only(hold)
    api._status.pop("fit_granted")
    await api.collection_only(hold)
    monkeypatch.setattr(config, "MODE_AC_RADAR_ENABLED", False)
    task = asyncio.create_task(api.supervise())
    await asyncio.sleep(0)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert not api.overview()["collection_only"]
    with pytest.raises(HTTPException):
        await api.collection_only(hold)

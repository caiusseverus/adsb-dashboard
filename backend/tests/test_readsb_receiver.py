"""receiver.json, which readsb writes, may hold anything; the aircraft must still be read."""
import asyncio
import json
from types import SimpleNamespace

import pytest

import config
import readsb_ingest


@pytest.mark.parametrize("receiver, place", [
    ({"lat": 51.5, "lon": -0.25}, (51.5, -0.25)),
    ({"lat": "north", "lon": 1}, (None, None)), ({"lat": [], "lon": {}}, (None, None)),
    ({"lat": 91, "lon": 1}, (None, None)), ({"lat": 5}, (None, None)), ([1], (None, None)),
])
def test_the_aircraft_are_read_whatever_the_receiver_file_says(tmp_path, monkeypatch, receiver, place):
    monkeypatch.setattr(config, "READSB_JSON_DIR", str(tmp_path))
    monkeypatch.setattr(config, "RECEIVER_LAT", None)
    monkeypatch.setattr(config, "RECEIVER_LON", None)
    (tmp_path / "receiver.json").write_text(json.dumps(receiver))
    (tmp_path / "aircraft.json").write_text(json.dumps({"now": 1, "aircraft": [{"hex": "4ca123"}]}))
    read = []

    async def go():
        got = asyncio.Event()
        loop = asyncio.get_running_loop()

        def update(aircraft, *_args, **_kwargs):
            read.extend(aircraft)
            loop.call_soon_threadsafe(got.set)
        task = asyncio.create_task(readsb_ingest.readsb_poller(SimpleNamespace(update_from_json=update)))
        await asyncio.wait_for(got.wait(), 3)
        task.cancel()
    asyncio.run(go())
    assert read == [{"hex": "4ca123"}] and (config.RECEIVER_LAT, config.RECEIVER_LON) == place

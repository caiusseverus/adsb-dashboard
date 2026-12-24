"""The receiver location saved in Settings goes before the server's configuration, and is used at once."""
import asyncio

import pytest
from fastapi import BackgroundTasks
from pydantic import ValidationError

import config
import main
import receiver_location
from db import StatsDB
from receiver_location import Place


@pytest.fixture
def told(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "s.db")
    monkeypatch.setattr(config, "RECEIVER_LAT", None)
    monkeypatch.setattr(config, "RECEIVER_LON", None)
    monkeypatch.setattr(receiver_location, "stats_db", StatsDB())
    told = []
    monkeypatch.setattr(receiver_location, "on_change", lambda *place: told.append(place))
    return told


def _put(lat, lon):
    tasks = BackgroundTasks()
    return asyncio.run(receiver_location.set_receiver_location(Place(lat=lat, lon=lon), tasks)), len(tasks.tasks)


def test_a_saved_place_is_used_at_once_and_after_a_restart(told, monkeypatch):
    assert receiver_location.get_receiver_location() == {"lat": None, "lon": None}
    assert _put(50.5, -4.25) == ({"lat": 50.5, "lon": -4.25}, 1)
    assert (config.RECEIVER_LAT, config.RECEIVER_LON) == (50.5, -4.25)
    assert told == [(50.5, -4.25)]

    monkeypatch.setattr(config, "RECEIVER_LAT", 10.0)  # as the configuration has it at the next start
    monkeypatch.setattr(config, "RECEIVER_LON", 20.0)
    receiver_location.load()
    assert (config.RECEIVER_LAT, config.RECEIVER_LON) == (50.5, -4.25)


def test_without_a_saved_place_the_configuration_stays(told, monkeypatch):
    monkeypatch.setattr(config, "RECEIVER_LAT", 10.0)
    monkeypatch.setattr(config, "RECEIVER_LON", 20.0)
    receiver_location.load()
    assert (config.RECEIVER_LAT, config.RECEIVER_LON) == (10.0, 20.0)


def test_the_same_place_again_restarts_nothing(told):
    _put(0, 0)  # on the equator and the meridian, and still a place
    assert _put(0, 0) == ({"lat": 0, "lon": 0}, 0)
    assert told == [(0, 0)]


@pytest.mark.parametrize("lat, lon", [(91, 0), (0, 181), (float("nan"), 0), (0, float("inf"))])
def test_a_place_not_on_earth_is_refused(lat, lon):
    with pytest.raises(ValidationError):
        Place(lat=lat, lon=lon)


def test_the_radar_worker_and_the_locator_are_told(monkeypatch):
    sent, moved = [], []

    class Client:
        def send_config_update(self, key, value):
            sent.append((key, value))

    class Locator:
        def receiver_moved(self):
            moved.append(True)

    monkeypatch.setattr(main, "_radar_core_client", Client())
    monkeypatch.setattr(main, "_locate_service", Locator())
    main._receiver_moved(50.5, -4.25)
    assert sent == [("RECEIVER_LAT", 50.5), ("RECEIVER_LON", -4.25)] and moved == [True]
    assert receiver_location.on_change is main._receiver_moved

"""The switch of aircraft location: saved, and starting and stopping everything at once."""
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

import config
from db import StatsDB
from radar import locate_service
from radar.locate_api import Mode, get_localise_mode, set_localise_mode
from radar.locate_service import LocateService


@pytest.fixture
def make(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "RADAR_CORE_SOCKET", str(tmp_path / "radar-core.sock"))
    monkeypatch.setattr(config, "LOCALISE_OBSERVATION_SOCKET", "")
    monkeypatch.setattr(config, "RECEIVER_LAT", 51.5)
    monkeypatch.setattr(config, "RECEIVER_LON", -0.1)
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "s.db")
    monkeypatch.setattr(locate_service, "stats_db", StatsDB())
    made = []

    def new(has_worker=True):
        made.append(LocateService(SimpleNamespace(individual_replies=None), has_worker=has_worker))
        made[-1].load()
        return made[-1]
    yield new
    for service in made:
        service.close()


def test_on_until_switched_off_and_the_choice_is_kept(make, tmp_path):
    service, path = make(), tmp_path / "observations.sock"
    assert service.enabled and service.locator is not None and path.is_socket()
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(locate_service=service)))
    assert set_localise_mode(Mode(enabled=False), request) == {"enabled": False, "reason": "off"}
    assert set_localise_mode(Mode(enabled=True), request) == {"enabled": True, "reason": None}
    assert service.locator is not None and path.is_socket()
    service.close()
    assert not path.exists()

    service = make()
    assert service.enabled and service.locator is not None
    request.app.state.locate_service = service
    set_localise_mode(Mode(enabled=False), request)
    assert get_localise_mode(request) == {"enabled": False, "reason": "off"}
    assert service.locator is None and not path.exists()
    assert not make().enabled


def test_a_set_socket_is_the_one_used(make, tmp_path, monkeypatch):
    monkeypatch.setattr(config, "LOCALISE_OBSERVATION_SOCKET", str(tmp_path / "own.sock"))
    service = make()
    assert service.enabled and (tmp_path / "own.sock").is_socket()
    service.set_enabled(False)
    assert not make().enabled


def test_it_says_what_is_missing(make, tmp_path, monkeypatch):
    service = make(has_worker=False)
    service.set_enabled(True)
    assert service.reason() == "no_radar_worker" and service.locator is None
    monkeypatch.setattr(config, "RECEIVER_LAT", None)
    service = make()
    assert service.reason() == "no_receiver_position"
    Path(tmp_path / "observations.sock").write_text("unrelated")
    monkeypatch.setattr(config, "RECEIVER_LAT", 51.5)
    service.apply()
    assert service.reason() == "failed" and service.locator is None
    Path(tmp_path / "observations.sock").unlink()
    service.apply()
    assert service.reason() is None


def test_a_moved_receiver_starts_it_again_from_the_new_place(make, monkeypatch):
    service = make()
    before = service.locator
    monkeypatch.setattr(config, "RECEIVER_LAT", 48.0)
    service.receiver_moved()
    assert service.locator is not before and service.reason() is None
    service.set_enabled(False)
    service.receiver_moved()
    assert service.locator is None


def test_radar_places_are_recorded_unless_switched_off(make, monkeypatch):
    service = make()
    assert service.locator.core.radar_places.receiver == (51.5, -0.1)
    monkeypatch.setattr(config, "RECEIVER_LAT", 52.0)
    service.receiver_moved()
    assert service.locator.core.radar_places.receiver == (52.0, -0.1)
    monkeypatch.setattr(config, "RECORD_RADAR_PLACES", False)
    service.receiver_moved()
    assert service.locator.core.radar_places is None


def test_places_by_pairs_are_recorded_unless_switched_off(make, monkeypatch):
    service = make()
    assert config.RECORD_PAIR_PLACES
    service._radars = dict
    service.receiver_moved()
    assert service.locator.core.pair_places.receiver == (51.5, -0.1)
    monkeypatch.setattr(config, "RECORD_PAIR_PLACES", False)
    service.receiver_moved()
    assert service.locator.core.pair_places is None


def test_two_requests_at_once_leave_it_as_saved(make, monkeypatch):
    service = make()
    service.set_enabled(False)
    write, written, go = locate_service.stats_db.set_localise_enabled, threading.Event(), threading.Event()

    def slow(enabled):
        write(enabled)
        if enabled:
            written.set()
            go.wait(5)
    monkeypatch.setattr(locate_service.stats_db, "set_localise_enabled", slow)
    on = threading.Thread(target=service.set_enabled, args=(True,))
    on.start()
    written.wait(5)
    off = threading.Thread(target=service.set_enabled, args=(False,))
    off.start()
    off.join(0.2)
    go.set()
    on.join(5), off.join(5)
    assert service.enabled is locate_service.stats_db.get_localise_enabled() is False and service.locator is None


def test_a_lost_input_is_started_again(make):
    service = make()
    first = service._input
    first._stop.set()
    first._thread.join(5)
    service.apply()
    assert service._input is not first and service._input.stats()["running"] and service.reason() is None


def test_checks_outlast_the_locator_that_made_them(make, monkeypatch):
    service, rows = make(), []
    service.locator.record.append({"n": 1})
    monkeypatch.setattr(config, "RECEIVER_LAT", 48.0)
    service.receiver_moved()
    service.locator.record.append({"n": 2})
    service.set_enabled(False)
    service.checks.save(rows.extend)
    assert rows == [{"n": 1}, {"n": 2}]


def test_the_watchlist_reaches_the_locator(make):
    service = make()
    locate_service.stats_db.add_to_watchlist("4CA123", None, None)
    assert not service.locator.watched
    service.read_watchlist()
    assert service.locator.watched == {0x4CA123}
    service.receiver_moved()
    assert service.locator.watched == {0x4CA123}


def test_a_watchlist_entry_that_is_no_address_is_left_out(make, monkeypatch):
    rows = [{"icao": "ABCDEF"}, {"icao": "~123456"}, {"icao": ""}, {"icao": None}]
    monkeypatch.setattr(locate_service.stats_db, "get_notify_watchlist", lambda: rows)
    service = make()
    assert service.enabled and service.locator.watched == {0xABCDEF}

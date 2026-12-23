"""The switch of aircraft location: saved, and starting and stopping everything at once."""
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
        made.append(LocateService(None, has_worker=has_worker))
        made[-1].load()
        return made[-1]
    yield new
    for service in made:
        service.close()


def test_off_until_switched_on_and_the_choice_is_kept(make, tmp_path):
    service, path = make(), tmp_path / "observations.sock"
    assert (service.enabled, service.reason(), service.locator, path.exists()) == (False, "off", None, False)
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(locate_service=service)))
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


def test_a_set_socket_keeps_it_on_until_the_switch_is_used(make, tmp_path, monkeypatch):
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

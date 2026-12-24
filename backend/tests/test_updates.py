"""Checking for releases, the administrator password, and asking the helper for an update."""
import asyncio
import io
import json
import time
import urllib.error

import pytest
from fastapi import HTTPException, Response

import admin
import config
import updates
from db import StatsDB
from foreign_writes import is_foreign_write

RELEASE = {"tag_name": "v9.1.0", "body": "## New\n- Things", "published_at": "2027-01-01T00:00:00Z",
           "draft": False, "prerelease": False}


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "s.db")
    monkeypatch.setattr(config, "UPDATE_DIR", None)
    db = StatsDB()
    for module in (updates, admin):
        monkeypatch.setattr(module, "stats_db", db)
    monkeypatch.setattr(updates, "_last_asked", 0.0)
    monkeypatch.setattr(updates, "_checking", asyncio.Lock())
    monkeypatch.setattr(admin, "_sessions", {})
    monkeypatch.setattr(admin, "_wrong", [])
    return db


class Caller:
    def __init__(self, token=None):
        self.cookies = {admin.COOKIE: token} if token else {}


def _github(monkeypatch, answer):
    asked = []

    def urlopen(request, timeout):
        asked.append((request, timeout))
        if isinstance(answer, Exception):
            raise answer
        return io.BytesIO(json.dumps(answer).encode())
    monkeypatch.setattr(updates.urllib.request, "urlopen", urlopen)
    return asked


def _again(monkeypatch):
    monkeypatch.setattr(updates, "_last_asked", 0.0)


def test_a_newer_release_is_offered_with_its_notes(db, monkeypatch):
    asked = _github(monkeypatch, RELEASE)
    found = asyncio.run(updates.check_now(updates.Empty(), Caller()))
    assert found["newer"] and found["latest"]["version"] == "9.1.0" and "Things" in found["latest"]["notes"]
    request, timeout = asked[0]
    assert timeout == 5 and request.full_url == updates.LATEST and dict(request.headers)["User-agent"] == "adsb-dashboard"
    asyncio.run(updates.check_now(updates.Empty(), Caller()))
    assert len(asked) == 1, "at most one request a minute"


@pytest.mark.parametrize("fault, says", [
    (urllib.error.URLError("no route"), "could not be reached"), (TimeoutError(), "could not be reached"),
    (urllib.error.HTTPError("u", 403, "rate", {}, None), "limiting requests"),
    (urllib.error.HTTPError("u", 404, "none", {}, None), "no release"), ({"odd": 1}, "could not be read"),
    ({**RELEASE, "prerelease": True}, "could not be read"), ({**RELEASE, "tag_name": "v2.0.0-rc.1"}, "could not be read"),
])
def test_a_failed_check_keeps_the_last_answer(db, monkeypatch, fault, says):
    _github(monkeypatch, RELEASE)
    asyncio.run(updates.check())
    _again(monkeypatch)
    _github(monkeypatch, fault)
    found = asyncio.run(updates.check_now(updates.Empty(), Caller()))
    assert says in found["error"] and found["latest"]["version"] == "9.1.0" and found["tried"] >= found["checked"]


def _candidate(tag, **more):
    return {**RELEASE, "tag_name": tag, "prerelease": True, **more}


def test_test_versions_are_offered_only_where_an_administrator_wants_them(helper, monkeypatch):
    def ask(enabled, token):
        return asyncio.run(updates.set_tests(updates.Switch(enabled=enabled), Caller(token)))
    token = admin.sign_in("correct horse")
    with pytest.raises(HTTPException) as refused:
        ask(True, None)
    assert refused.value.status_code == 401
    # Docker's updater is a file of its own: an older one does not know test versions.
    monkeypatch.setattr(config, "INSTALLED_AS", "docker")
    with pytest.raises(HTTPException) as refused:
        ask(True, token)
    assert refused.value.status_code == 409
    (helper / "status/updater").write_text("test\n")
    asked = _github(monkeypatch, [_candidate("v9.2.0-rc.2"), _candidate("v9.2.0-rc.10"), RELEASE, _candidate("nightly"),
                                  _candidate("v9.9.0-rc.1", draft=True)])
    found = ask(True, token)
    assert found["tests"] and found["newer"] and found["latest"]["version"] == "9.2.0-rc.10"
    assert asked[0][0].full_url == updates.RELEASES, "it asks at once, though it asked a moment ago"
    _start(token)
    assert [p.name for p in (helper / "request").iterdir()] == ["test"]
    # The helper is replaced by one that knows only releases: so does the page.
    (helper / "status/updater").write_text("")
    assert not asyncio.run(updates.get_update(Caller()))["tests"]


def test_after_a_switch_nothing_of_the_other_kind_is_offered(helper, monkeypatch):
    monkeypatch.setattr(config, "INSTALLED_AS", "package")
    token = admin.sign_in("correct horse")
    _github(monkeypatch, [_candidate("v9.2.0-rc.1")])
    asyncio.run(updates.set_tests(updates.Switch(enabled=True), Caller(token)))
    _github(monkeypatch, TimeoutError())
    found = asyncio.run(updates.set_tests(updates.Switch(enabled=False), Caller(token)))
    assert found["latest"] is None and not found["newer"] and not found["tests"] and found["error"]


def test_the_release_after_its_candidates_is_offered_to_testers(helper, monkeypatch):
    monkeypatch.setattr(config, "INSTALLED_AS", "package")
    monkeypatch.setattr(updates.version, "VERSION", "9.1.0-rc.3")
    _github(monkeypatch, [_candidate("v9.1.0-rc.3"), RELEASE])
    found = asyncio.run(updates.set_tests(updates.Switch(enabled=True), Caller(admin.sign_in("correct horse"))))
    assert found["newer"] and found["latest"]["version"] == "9.1.0"


def _daily_asks(monkeypatch, *, tried, enabled=True):
    asked = []

    async def check():
        asked.append(True)

    async def sleep(seconds):
        if len(slept) == 1:
            raise asyncio.CancelledError
        slept.append(seconds)
    slept = []
    monkeypatch.setattr(updates, "check", check)
    monkeypatch.setattr(updates.asyncio, "sleep", sleep)
    updates.stats_db.set_notify_pref("update_check", json.dumps({"tried": tried}))
    updates.stats_db.set_notify_pref("update_check_daily", "true" if enabled else "false")
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(updates.daily_check())
    return len(asked)


def test_the_daily_check_is_daily_over_restarts_and_can_be_off(db, monkeypatch):
    assert _daily_asks(monkeypatch, tried=time.time() - 90_000) == 1
    assert _daily_asks(monkeypatch, tried=time.time() - 3600) == 0
    assert _daily_asks(monkeypatch, tried=time.time() - 90_000, enabled=False) == 0


# ── Password ──

def test_the_password_is_stored_hashed_and_the_first_one_wins(db):
    admin.set_first_password("correct horse")
    assert "correct horse" not in db.get_saved_setting("admin_password")
    with pytest.raises(admin.Refused, match="already set"):
        admin.set_first_password("another one")
    assert admin.signed_in(admin.sign_in("correct horse"))
    assert not admin.signed_in(None) and not admin.signed_in("guess")


def test_five_wrong_tries_cause_a_wait(db, monkeypatch):
    admin.set_first_password("correct horse")
    for _ in range(5):
        with pytest.raises(admin.Refused, match="Wrong"):
            admin.sign_in("wrong wrong")
    with pytest.raises(admin.Wait):
        admin.sign_in("correct horse")
    monkeypatch.setattr(admin, "_wrong", [at - 61 for at in admin._wrong])
    assert admin.sign_in("correct horse")


def test_sessions_end_with_time_a_change_and_a_reset(db, monkeypatch):
    admin.set_first_password("correct horse")
    token = admin.sign_in("correct horse")
    admin.change_password("correct horse", "battery staple")
    assert not admin.signed_in(token)
    token = admin.sign_in("battery staple")
    db.delete_setting("admin_password")
    assert not admin.signed_in(token)
    admin.set_first_password("correct horse")
    token = admin.sign_in("correct horse")
    now = time.monotonic()
    monkeypatch.setattr(admin.time, "monotonic", lambda: now + admin.SESSION_S + 1)
    assert not admin.signed_in(token)


def test_the_cookie_is_kept_from_scripts_and_other_sites(db):
    response = Response()
    asyncio.run(updates.set_password(updates.NewPassword(new="correct horse"), response))
    cookie = response.headers["set-cookie"].lower()
    assert "httponly" in cookie and "samesite=strict" in cookie
    assert is_foreign_write("POST", {"origin": "http://evil.example", "host": "pi:8000"}, [])


# ── Asking for an update ──

@pytest.fixture
def helper(db, tmp_path, monkeypatch):
    for folder in ("request", "status"):
        (tmp_path / "update" / folder).mkdir(parents=True)
    (tmp_path / "update/status/updater").touch()
    monkeypatch.setattr(config, "UPDATE_DIR", tmp_path / "update")
    _github(monkeypatch, RELEASE)
    asyncio.run(updates.check())
    admin.set_first_password("correct horse")
    return tmp_path / "update"


def _start(token=None):
    return asyncio.run(updates.start(updates.Empty(), Caller(token)))


def _refused(token, status):
    with pytest.raises(HTTPException) as refused:
        _start(token)
    assert refused.value.status_code == status


def test_an_administrator_leaves_an_empty_request(helper):
    _refused(None, 401)
    assert list((helper / "request").iterdir()) == []
    assert _start(admin.sign_in("correct horse")) == {"ok": True}
    assert [(p.name, p.read_bytes()) for p in (helper / "request").iterdir()] == [("update", b"")]


def test_no_request_without_a_helper_a_newer_version_or_during_an_update(helper, monkeypatch):
    token = admin.sign_in("correct horse")
    (helper / "status/update.json").write_text('{"state": "running"}')
    _refused(token, 409)
    (helper / "status/update.json").unlink()
    monkeypatch.setattr(updates.version, "VERSION", "9.1.0")
    _refused(token, 409)
    monkeypatch.setattr(updates.version, "VERSION", "9.0.0")
    monkeypatch.setattr(updates.pre_update, "missing_space", lambda: 5_000_000)
    _refused(token, 409)
    monkeypatch.setattr(updates.pre_update, "missing_space", lambda: 0)
    (helper / "status/updater").unlink()
    _refused(token, 409)
    assert list((helper / "request").iterdir()) == []


@pytest.mark.parametrize("installed_as, method", [("docker", "docker"), ("package", "command"), ("", "source")])
def test_without_a_helper_the_steps_for_this_install_are_shown(db, monkeypatch, installed_as, method):
    monkeypatch.setattr(config, "INSTALLED_AS", installed_as)
    assert asyncio.run(updates.get_update(Caller()))["method"] == method


# ── Ready ──

def test_ready_names_what_does_not_work(db, monkeypatch, tmp_path):
    page = tmp_path / "index.html"
    page.touch()
    monkeypatch.setattr(updates, "_PAGES", page)
    monkeypatch.setattr(updates.aircraft_state, "_NATIVE_DECODE", True)
    monkeypatch.setattr(config, "RADAR_CORE_ENABLED", True)
    monkeypatch.setattr(updates, "radar_connected", lambda: True)
    response = Response()
    assert asyncio.run(updates.ready(response))["ready"] and response.status_code == 200
    monkeypatch.setattr(updates, "radar_connected", lambda: False)
    monkeypatch.setattr(updates.aircraft_state, "_NATIVE_DECODE", False)
    monkeypatch.setattr(type(db), "can_write", lambda self: False)
    page.unlink()
    answer = asyncio.run(updates.ready(response))
    assert response.status_code == 503 and len(answer["problems"]) == 4

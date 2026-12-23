import asyncio
import os
import sys
from types import SimpleNamespace

import pytest
from fastapi import HTTPException


sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from radar import api as radar_api

# Until 15 Dec 2026 this file also tested the code-level sync (radar/sweep.py and the modules only it
# used), removed in stage 4b-4d:
# test_geographic_phase_calibration_persistence_reload_and_context_mismatch,
# test_geographic_phase_calibration_not_safe_in_holdover_or_non_operational,
# test_geographic_phase_calibration_stale_demotes.


# Until 15 Dec 2026 test_get_iids_reports_per_iid_last_seen_from_event_times covered GET /iids, the
# per-code list from the code-level model; the endpoint went with the model (stage 4b-4d).


def test_mark_unresolvable_writes_only_the_mark_and_can_clear():
    """Until 15 Dec 2026 a code also had a displayed place, hidden while marked (``display_source``
    "none"); a code no longer has a place. The mark is written column by column."""
    from radar.code_models import CodeModels

    state = CodeModels()
    state.load([{"iid": 45, "resolution_mode": "auto", "period_s": 4.8}])
    writes = []

    class FakeStatsDB:
        def set_radar_iid_unresolvable(self, iid, reason, updated_ts):
            writes.append((iid, reason, updated_ts is not None))

    prior_state = radar_api._state
    prior_db_module = sys.modules.get("db")
    radar_api._state = state
    sys.modules["db"] = SimpleNamespace(stats_db=FakeStatsDB())
    try:
        marked = asyncio.run(
            radar_api.mark_iid_unresolvable(
                45,
                radar_api.UnresolvablePayload(reason="Insufficient coherent pulse family"),
            )
        )
        cleared = asyncio.run(radar_api.clear_iid_unresolvable(45))
        with pytest.raises(HTTPException) as unseen:
            asyncio.run(radar_api.clear_iid_unresolvable(46))
    finally:
        radar_api._state = prior_state
        if prior_db_module is not None:
            sys.modules["db"] = prior_db_module
        else:
            del sys.modules["db"]

    assert marked["resolution_mode"] == "locked_unresolvable"
    assert marked["unresolvable_reason"] == "Insufficient coherent pulse family"
    assert "display_source" not in marked
    assert cleared["resolution_mode"] == "auto"
    assert unseen.value.status_code == 404
    assert writes == [(45, "Insufficient coherent pulse family", True), (45, None, False)]


def _unresolvable(monkeypatch, rows, write):
    from radar.code_models import CodeModels

    state = CodeModels()
    state.load(rows)
    monkeypatch.setattr(radar_api, "_state", state)
    monkeypatch.setitem(sys.modules, "db", SimpleNamespace(stats_db=SimpleNamespace(set_radar_iid_unresolvable=write)))
    return state


def test_a_mark_that_could_not_be_saved_fails_and_changes_nothing(monkeypatch):
    """Both answered 200 whatever happened, and the page, which reads the status, said it had worked."""
    def write(*_):
        raise OSError("disk full")

    state = _unresolvable(monkeypatch, [{"iid": 46, "resolution_mode": "locked_unresolvable",
                                         "unresolvable_reason": "noise", "unresolvable_updated_ts": 5.0}], write)
    for call in (radar_api.mark_iid_unresolvable(45, radar_api.UnresolvablePayload(reason="noise")),
                 radar_api.clear_iid_unresolvable(46)):
        with pytest.raises(HTTPException) as failed:
            asyncio.run(call)
        assert failed.value.status_code == 503
    assert {iid: model.unresolvable_reason for iid, model in state.all().items() if model.unresolvable_reason} == {46: "noise"}


def test_a_mark_before_the_radar_module_is_ready_fails(monkeypatch):
    monkeypatch.setattr(radar_api, "_state", None)
    for call in (radar_api.mark_iid_unresolvable(45, radar_api.UnresolvablePayload(reason="noise")),
                 radar_api.clear_iid_unresolvable(45)):
        with pytest.raises(HTTPException) as failed:
            asyncio.run(call)
        assert failed.value.status_code == 503


@pytest.mark.parametrize("reason", [None, "", "  "])
def test_a_mark_without_a_reason_still_shows(monkeypatch, reason):
    """The codes list shows a code as marked by its reason, so one without a reason never showed."""
    writes = []
    state = _unresolvable(monkeypatch, [], lambda *args: writes.append(args))
    asyncio.run(radar_api.mark_iid_unresolvable(45, radar_api.UnresolvablePayload(reason=reason)))
    assert state.all()[45].unresolvable_reason == "No reason given" and writes[0][:2] == (45, "No reason given")


def test_fit_schedule_http_persists_and_sends_only_explicit_boolean(monkeypatch, tmp_path):
    import json

    from fastapi import FastAPI
    import config
    import db

    monkeypatch.setattr(config, "DB_PATH", tmp_path / "fit-mode.sqlite")
    monkeypatch.setattr(db, "stats_db", db.StatsDB())
    sent = []
    monkeypatch.setattr(radar_api, "_fit_schedule_notify", lambda key, value: sent.append((key, value)))
    app = FastAPI()
    app.include_router(radar_api.router)

    async def request(method, body, path="/api/radar/fit-scheduling"):
        output = []

        async def receive():
            return {"type": "http.request", "body": json.dumps(body).encode(), "more_body": False}

        async def send(message):
            output.append(message)

        await app({
            "type": "http", "method": method, "scheme": "http",
            "path": path, "query_string": b"",
            "headers": [(b"content-type", b"application/json")], "server": ("test", 80),
        }, receive, send)
        return output[0]["status"], json.loads(output[1]["body"])

    assert asyncio.run(request("GET", {})) == (200, {"enabled": False, "configurable": True})
    assert asyncio.run(request("PUT", {"enabled": "true"}))[0] == 422
    assert sent == []
    assert asyncio.run(request("PUT", {"enabled": True})) == (200, {"enabled": True, "configurable": True})
    assert db.StatsDB().get_radar_fit_as_soon_as_eligible() is True
    assert sent == [("FIT_AS_SOON_AS_ELIGIBLE", "true")]
    assert asyncio.run(request("PUT", {"enabled": False}))[0] == 200
    assert not db.StatsDB().get_radar_fit_as_soon_as_eligible()
    assert sent[-1] == ("FIT_AS_SOON_AS_ELIGIBLE", "false")
    monkeypatch.setattr(radar_api, "_fit_schedule_notify", None)
    assert asyncio.run(request("GET", {})) == (200, {"enabled": False, "configurable": False})
    assert asyncio.run(request("PUT", {"enabled": True}))[0] == 409
    assert len(sent) == 2


    # A second viewer uses the existing polling endpoint, then sees edits
    # performed by another client without remount or a separate polling loop.
    monkeypatch.setattr(radar_api, "_fit_schedule_notify", lambda *_: None)
    monkeypatch.setattr(radar_api, "_state", SimpleNamespace(all=lambda: {}))
    assert asyncio.run(request("GET", {}, "/api/radar/codes"))[1]["fit_scheduling"]["enabled"] is False
    assert asyncio.run(request("PUT", {"enabled": True}))[0] == 200
    assert asyncio.run(request("GET", {}, "/api/radar/codes"))[1]["fit_scheduling"]["enabled"] is True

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

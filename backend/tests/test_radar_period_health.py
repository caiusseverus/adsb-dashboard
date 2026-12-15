import asyncio
import json
import logging
from collections import deque

import pytest
from fastapi import FastAPI

import radar.api as radar_api
import radar.sweep as sweep_module
from radar.models import BurstRecord, RotationModel
from radar.sweep import RadarIID, RadarState


def _get(app, path):
    """GET through the real ASGI routing; httpx is not a dependency here."""
    sent = []

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message):
        sent.append(message)

    asyncio.run(app({
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "GET",
        "scheme": "http", "path": path, "raw_path": path.encode(), "query_string": b"",
        "headers": [], "client": ("test", 1), "server": ("test", 80), "root_path": "",
    }, receive, send))
    assert sent[0]["status"] == 200, sent
    return json.loads(b"".join(m.get("body", b"") for m in sent[1:]))


@pytest.fixture
def served(monkeypatch):
    state = RadarState()
    monkeypatch.setattr(radar_api, "_state", state)
    monkeypatch.setattr(radar_api, "_radar_core_stats_provider", None)
    app = FastAPI()
    app.include_router(radar_api.router)
    return state, lambda path: _get(app, path)


def _frozen_model(now):
    # FM_STATE keeps last_updated fresh while the period analysis is hours old.
    return RadarIID(
        iid=1, status="SINGLE_RADAR", period_s=4.775, last_updated=now,
        rotation_model=RotationModel(
            dominant_period_s=4.772, status="SINGLE_RADAR", last_updated=now - 13 * 3600,
        ),
    )




def test_period_health_uses_candidate_only_when_not_refined(served):
    state, _http = served
    state._models[1] = _frozen_model(1.0)
    state._go_operational_contract_by_iid[1] = {
        "period_source": "df_alignment", "operational_period_s": 4.775, "candidate_period_s": 4.80,
    }
    health = state.get_period_health(1)
    assert (health["worker_period_s"], health["worker_period_source"]) == (4.80, "candidate")




def _result(run, period_s):
    return RotationModel(
        dominant_period_s=period_s, primary_direct_count=4, period_std_s=0.01,
        status="SINGLE_RADAR", last_updated=1_000.0 + 100 * run,
    )


def test_base_change_is_logged_at_default_level(monkeypatch, caplog):
    # Production root level is WARNING, so only the logger's own level may help.
    caplog.set_level(logging.WARNING)
    caplog.handler.setLevel(logging.NOTSET)  # like the production handler
    state = RadarState()
    results = iter(enumerate([4.0, 4.0, 4.4, 4.4, 4.4]))
    monkeypatch.setattr(sweep_module, "_analyse_burst_records", lambda _records: _result(*next(results)))
    for run in range(5):
        state._burst_records[7] = deque([
            BurstRecord(iid=7, icao="AAAAAA", centroid_us=1_000_000 + run, n_replies=1),
            BurstRecord(iid=7, icao="AAAAAA", centroid_us=5_000_000 + run, n_replies=1),
        ])
        if run:
            state._models[7].status = "UNKNOWN"
            state._models[7].rotation_model = None
        state._dirty_iids = {7}
        state.update_rotation_models()
    logged = [r.getMessage() for r in caplog.records if r.name.endswith(".period")]
    assert len(logged) == 2, logged
    assert logged[0].startswith("IID 7 base period set")
    assert logged[1].startswith("IID 7 base period 4.000000s ->")




def test_echoed_base_is_not_a_worker_estimate(served):
    # With no candidate yet the worker reports its base, which agrees trivially.
    state, _http = served
    state._models[1] = _frozen_model(1.0)
    state._go_operational_contract_by_iid[1] = {
        "period_source": "df_alignment", "base_period_s": 4.775, "candidate_period_s": 4.775,
    }
    health = state.get_period_health(1)
    assert health["worker_period_s"] is None
    assert health["base_vs_worker_pct"] is None

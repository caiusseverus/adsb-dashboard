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


def test_rotation_route_shows_stale_analysis_and_worker_gap(served, monkeypatch):
    state, http = served
    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000_000.0)
    state._models[1] = _frozen_model(1_000_000.0)
    state._go_operational_contract_by_iid[1] = {
        "period_source": "go_refined_locked", "operational_period_s": 4.8146,
    }
    expected = {
        "analysis_age_s": 46_800.0,
        "base_period_s": 4.775,
        "analysis_period_s": 4.772,
        "worker_period_s": 4.8146,
        "worker_period_source": "go_refined_locked",
        "base_vs_worker_pct": -0.8225,
    }
    assert http("/api/radar/iids/1/rotation")["period_health"] == expected
    assert http("/api/radar/rotation")[0]["period_health"] == expected
    debug = http("/api/radar/iids/1/pipeline-debug")
    assert debug["acquisition"]["period"]["health"] == expected


def test_period_health_uses_candidate_only_when_not_refined(served):
    state, _http = served
    state._models[1] = _frozen_model(1.0)
    state._go_operational_contract_by_iid[1] = {
        "period_source": "df_alignment", "operational_period_s": 4.775, "candidate_period_s": 4.80,
    }
    health = state.get_period_health(1)
    assert (health["worker_period_s"], health["worker_period_source"]) == (4.80, "candidate")


def test_period_health_is_unknown_without_analysis_or_worker(served):
    state, http = served
    state._models[1] = RadarIID(iid=1, status="SINGLE_RADAR", period_s=4.775)
    health = http("/api/radar/iids/1/rotation")["period_health"]
    assert health["base_period_s"] == 4.775
    for key in ("analysis_age_s", "analysis_period_s", "worker_period_s", "base_vs_worker_pct"):
        assert health[key] is None
    assert state.get_period_health(99) is None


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


def test_pipeline_debug_reads_counts_from_production_payload(served, monkeypatch):
    # With deep metrics off, main.py sends an empty "client" and these names.
    state, http = served
    state._models[1] = _frozen_model(1.0)
    monkeypatch.setattr(radar_api, "_radar_core_stats_provider", lambda: {
        "client": {}, "worker": {}, "client_connected": True,
        "go_frames_received_by_python": 189_668, "go_frames_emitted": 191_705,
        "events_sent_to_worker": 11, "position_updates_sent_to_worker": 12,
        "events_dropped_before_send": 13, "worker_load": {"health_age_s": 2.0},
    })
    debug = http("/api/radar/iids/1/pipeline-debug")
    assert debug["frame_position_pipeline"]["go_frames_received_by_python"] == 189_668
    go = debug["go"]
    assert go["frames_received_by_python"] == 189_668
    assert go["frames_emitted_total"] == 191_705
    assert go["client_connected"] is True
    assert (go["events_sent_to_worker"], go["position_updates_sent_to_worker"]) == (11, 12)
    assert go["events_dropped_before_send"] == 13
    assert go["latest_health_age_s"] == 2.0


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

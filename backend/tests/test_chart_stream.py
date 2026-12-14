import asyncio
import json
from collections import deque

from fastapi import FastAPI, WebSocketDisconnect

from radar import api
from radar.sweep import RadarState


def test_chart_stream_reconnect_and_epoch_reset(monkeypatch):
    state = RadarState()
    monkeypatch.setattr(api, "_state", state)
    bursts = deque({"event_seq": i, "beam_center_us": i * 1e6, "icao": "TEST",
                    "fit_eligible": True, "sync_update_eligible": True, "residual_deg": 2}
                   for i in range(1, 11))
    state._open_chart(7)
    state._live_burst_residual_events[7] = bursts
    state._chart_burst_residual_seq[7] = 10
    monkeypatch.setattr(state, "get_burst_sync_timeline", lambda *a, **kw: {
        "recorded_observations": list(bursts),
    })
    app = FastAPI()
    app.include_router(api.chart_router)

    async def receive_first(query=""):
        scope = {
            "type": "websocket", "path": "/ws/radar/iids/7/chart-history",
            "query_string": ("max_burst_points=4" + query).encode(), "headers": [],
        }
        messages = []

        async def receive():
            return {"type": "websocket.connect"}

        async def send(message):
            if message["type"] == "websocket.send":
                messages.append(json.loads(message["text"]))
                raise WebSocketDisconnect()

        await app(scope, receive, send)
        return messages[0]

    initial = asyncio.run(receive_first())
    assert "completed_sweep" not in initial
    assert asyncio.run(receive_first("&sweeps=true"))["completed_sweep"] == []
    assert not initial["chart_cursors"]["delta"]
    assert len(initial["recorded_observations"]) <= 4
    assert len(initial["alignment_observations"]) == 10
    epoch = initial["epoch"]
    delta = asyncio.run(receive_first(f"&epoch={epoch}&since_burst_seq=8"))
    assert delta["chart_cursors"]["delta"]
    assert [r["event_seq"] for r in delta["alignment_observations"]] == [9, 10]
    fallback = asyncio.run(api.get_iid_chart_history(
        7, 300, 4, 1200, "recorded", "runtime_effective", 8, 0, True, epoch,
    ))
    assert fallback["alignment_observations"] == delta["alignment_observations"]
    reset = asyncio.run(receive_first("&epoch=previous&since_burst_seq=8"))
    assert reset["chart_cursors"]["reset_reason"] == "chart_epoch_changed"
    assert reset["alignment_observations"] == initial["alignment_observations"]


def test_dashboard_snapshot_keeps_live_state_without_modifying_diagnostic_snapshot(monkeypatch):
    snapshot = {
        "type": "radar_sync", "schema_version": 1, "sequence": 12, "iid": 1,
        "sync_state": {"usable": True}, "rotation": {"iid": 1}, "server_ts": 42,
        "period_history": [1, 2], "period_authority_transitions": [{"id": 9}],
    }
    monkeypatch.setattr(api, "build_iid_sync_snapshot_payload", lambda *args: snapshot)
    small = asyncio.run(api.get_iid_sync_snapshot(1, dashboard=True))
    full = asyncio.run(api.get_iid_sync_snapshot(1))
    assert small == {key: full[key] for key in (
        "type", "schema_version", "sequence", "iid", "sync_state", "rotation", "server_ts", "transport",
    )}
    assert full["period_history"] == [1, 2]
    assert full["period_authority_transitions"] == [{"id": 9}]


def test_completed_sweep_cursor_and_bounded_history(monkeypatch):
    from radar.models import RadarIID, SweepFrame

    state = RadarState()
    monkeypatch.setattr(api, "_state", state)
    state._models = {7: RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0)}
    assert state.completed_sweep_cursor(7) == ()
    state._live_completed_frames[7] = deque(
        SweepFrame(frame_index=i, sweep_start_us=i * 4e6, ref_icao="AAAAAA",
                   ref_lat=51., ref_lon=-1., ref_arrival_us=i * 4e6,
                   observations=[], quality="good", period_s=4.)
        for i in range(1, 27)
    )
    assert state.completed_sweep_cursor(7) == ("python", 26, 104e6, 26)
    limited = asyncio.run(api.get_iid_sweep_frames(7, completed_only=True))
    assert limited["n_frames"] == 24
    assert [f["frame_index"] for f in limited["frames"] if f["completed"]] == list(range(3, 27))
    assert asyncio.run(api.get_iid_sweep_frames(7))["n_frames"] == 26

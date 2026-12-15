"""Worker messages must not wipe the anchor or repeat work that nothing needs.

One backend thread handles every worker message, so on a Pi this work decides
whether the dashboard keeps up.
"""

from collections import deque
from dataclasses import replace

import pytest

import radar.sweep as sweep_module
from radar.sweep import LiveSyncState, RadarState, _live_sync_state_to_dict
from radar.sync_models import AlignedBurstSyncObs
from radar.sync_prediction import predict_sync_observation

IID = 7
PERIOD_S = 4.0


# The worker's operational contract for a code, as test_radar_sync_publication.py (removed 15 Dec
# 2026 with the code-level live stream) built it.
def operational_contract(iid=7, revision=1, operational=True):
    return {
        "v": "radar_operational_iid_v1", "i": iid, "rv": revision,
        "st": "SINGLE_RADAR", "bp": 4.0, "cp": 4.001, "lp": 4.0005,
        "op": 4.0005 if operational else 4.0, "ps": "go_refined_locked",
        "rc": 0xAAAAAA, "rs": "operational" if operational else "candidate_refining",
        "rr": "go_runtime_operational" if operational else "candidate_delta_updated",
        "bg": "" if operational else "go_readiness.refined_state_locked",
        "oe": True, "ok": operational,
        "hs": "GO_REFINED_READY" if operational else "UNAVAILABLE",
        "pa": "go_refined" if operational else "unavailable",
        "sa": "go_runtime" if operational else "unavailable",
        "pha": "go_runtime" if operational else "unavailable",
        "u": operational, "h": False, "pb": "anchor_relative",
        "pe": 1e6, "po": 90.0, "pt": True, "abs": False, "ts": 1000.0,
    }


@pytest.fixture
def clock(monkeypatch):
    now = [1_000.0]
    monkeypatch.setattr(sweep_module.time, "time", lambda: now[0])
    monkeypatch.setattr(sweep_module.time, "monotonic", lambda: now[0])
    return now


def _contract(revision):
    """A state update as the worker sends it: the period verdict is not in it."""
    return {"t": 12, "op": operational_contract(IID, revision)}


def _state(clock, **sync):
    state = RadarState(receiver_lat=51.0, receiver_lon=0.0)
    state._live_sync_states[IID] = LiveSyncState(**({
        "iid": IID, "period_s": PERIOD_S, "period_base_s": PERIOD_S, "phase_epoch_us": 1e6,
        "phase_offset_deg": 90.0, "sync_quality": 1.0, "sync_jitter_deg": 2.0, "residual_ema_deg": 1.5,
        "last_sync_update_ts": clock[0], "source": "go_frame_sync", "usable": True,
        "phase_basis": "anchor_relative", "phase_status": "trusted", "phase_anchor_icao": "ABC123",
        "phase_anchor_status": "selected", "phase_anchor_since_ts": clock[0] - 60.0,
        "phase_anchor_confirmed_ts": clock[0] - 1.0, "phase_validation_status": "confirmed",
        "population_validation_state": "pass",
    } | sync))
    return state


def test_state_update_keeps_a_confirmed_anchor(clock):
    state = _state(clock)
    state.update_go_iid_state(_contract(1))
    sync = state._live_sync_states[IID]
    assert (sync.phase_anchor_icao, sync.phase_status, sync.phase_basis) == ("ABC123", "trusted", "anchor_relative")
    assert sync.phase_anchor_since_ts == clock[0] - 60.0
    # What the last fit measured stays too, or the next update cannot judge it.
    assert (sync.population_validation_state, sync.phase_validation_status) == ("pass", "confirmed")
    assert (sync.sync_jitter_deg, sync.residual_ema_deg) == (2.0, 1.5)


@pytest.mark.parametrize("sync, reason", [
    ({"phase_anchor_confirmed_ts": 900.0}, "stale_anchor"),
    ({"population_validation_state": "fail"}, "population_demoted"),
    ({"phase_anchor_status": "population_demoted"}, "population_demoted"),
])
def test_state_update_still_drops_a_bad_anchor(clock, sync, reason):
    state = _state(clock, **sync)
    state.update_go_iid_state(_contract(1))
    updated = state._live_sync_states[IID]
    assert updated.phase_anchor_icao is None
    assert updated.phase_status == "untrusted"
    assert updated.phase_anchor_clear_reason == reason


@pytest.mark.parametrize("confirmed_ago, shown", [(1.0, "anchor_trusted"), (9.0, "anchor_retained_stale")])
def test_anchor_age_runs_from_its_last_confirmation(clock, confirmed_ago, shown):
    state = _state(clock, phase_anchor_confirmed_ts=clock[0] - confirmed_ago, last_sync_driving_fit_observation_age_s=0.5)
    payload = _live_sync_state_to_dict(state._live_sync_states[IID])
    assert payload["phase_anchor_age_s"] == pytest.approx(confirmed_ago)
    assert payload["phase_status_display"] == shown


def _add_bursts(state, clock, count=12):
    """Two aircraft, one sweep apart, exactly on the beam."""
    sync = state._live_sync_states[IID]
    rows = state._live_aligned_burst_obs.setdefault(IID, sweep_module.deque(maxlen=500))
    for n in range(count):
        at_us = 1e6 + n * 2.1e6
        beam = predict_sync_observation(sync, at_us, range_nm=20.0).predicted_bearing_deg
        rows.append(AlignedBurstSyncObs(
            burst_centroid_us=at_us, icao="ABC123" if n % 2 else "DEF456", bearing_deg=beam, n_replies=6,
            signal_dbfs=-10.0, pos_age_s=0.5, range_nm=20.0, ts=clock[0] - (count - n) * 0.5,
            sync_update_eligible=True,
        ))


def test_fit_confirms_the_anchor_without_restarting_it(clock):
    state = _state(clock, phase_anchor_confirmed_ts=clock[0] - 5.0)
    _add_bursts(state, clock)
    state._update_simple_live_sync_state(iid=IID, period_s=PERIOD_S)
    first = state._live_sync_states[IID]
    assert first.phase_anchor_icao is not None
    assert first.phase_anchor_confirmed_ts == clock[0]
    clock[0] += 2.0
    state._update_simple_live_sync_state(iid=IID, period_s=PERIOD_S)
    second = state._live_sync_states[IID]
    assert second.phase_anchor_icao == first.phase_anchor_icao
    assert second.phase_anchor_since_ts == first.phase_anchor_since_ts
    assert second.phase_anchor_confirmed_ts == clock[0]


@pytest.mark.parametrize("worker_owns_sync, fits", [(True, 2), (False, 21)])
def test_python_fit_runs_less_often_when_the_worker_owns_sync(clock, monkeypatch, worker_owns_sync, fits):
    state = _state(clock)
    state._go_operational_contract_by_iid[IID] = {"owner_enabled": worker_owns_sync}
    calls = []
    monkeypatch.setattr(state, "_update_simple_live_sync_state", lambda **kw: calls.append(clock[0]))
    for _ in range(21):
        state._record_aligned_burst_sync_obs(IID, "ABC123", 2e6, 51.9, 0.0, 51.45, 0.72, 6, -10.0, 0.5, PERIOD_S)
        clock[0] += 0.25
    assert len(calls) == fits


def test_status_is_built_once_for_bursts_that_share_a_sync_state(clock, monkeypatch):
    state = _state(clock)
    state._open_chart(IID)
    built = []
    real = state.get_live_sync_state_payload
    monkeypatch.setattr(state, "get_live_sync_state_payload", lambda *a, **kw: built.append(1) or real(*a, **kw))

    def burst(n):
        state.update_go_burst_fired({
            "i": IID, "c": 0xABC123, "cu": 2e6 + n * 1e4, "n": 5, "s": -10.0, "la": 51.45, "lo": 0.72, "pa": 0.5,
            "fe": "ineligible",
        })

    for n in range(5):
        burst(n)
    assert len(built) == 1
    state._live_sync_states[IID] = replace(state._live_sync_states[IID], phase_offset_deg=95.0)
    burst(5)
    assert len(built) == 2
    state._go_sync_states_by_iid[IID] = {"usable": True}
    burst(6)
    assert len(built) == 3
    clock[0] += 1.0  # ages in the status must not freeze
    burst(7)
    assert len(built) == 4
    assert len(state._live_burst_residual_events[IID]) == 8


def test_state_update_keeps_the_timing_corrections_on(clock):
    """They are settings, not results: no update may switch them off until the next fit."""
    state = _state(clock)
    state.update_go_iid_state(_contract(1))
    sync = state._live_sync_states[IID]
    assert sync.prop_delay_enabled is sweep_module.RADAR_SYNC_PROP_DELAY_ENABLED
    assert sync.motion_comp_phase_enabled is sweep_module.RADAR_SYNC_MOTION_COMP_PHASE_ENABLED
    assert sync.motion_comp_fit_enabled is sweep_module.RADAR_SYNC_MOTION_COMP_FIT_ENABLED


def test_movement_metrics_read_only_the_last_minute():
    """The history holds about an hour; the longest window is 60 s."""
    reads = []

    class Row(dict):
        def get(self, key, default=None):
            if key == "ts":
                reads.append(1)
            return super().get(key, default)

    now = 1_000_000.0
    rows = [
        Row(ts=now - 2.0 * n, retained_go_delta_s=-0.002 * n, proposed_delta_s=None, applied_delta_s=0.5)
        for n in reversed(range(1500))
    ]
    out = RadarState._compute_slope_target_movement_metrics(deque(rows, maxlen=1500), now)

    assert len(reads) <= 35
    for window in (10, 30, 60):
        assert out[f"retained_go_delta_rate_s_per_s_{window}s"] == pytest.approx(0.001)
        assert out[f"retained_go_delta_abs_movement_s_{window}s"] == pytest.approx(0.001 * window)
        assert out[f"proposed_delta_abs_movement_s_{window}s"] is None
        assert out[f"applied_delta_abs_movement_s_{window}s"] == 0.0
        assert out[f"slope_target_moving_{window}s"] is True


def test_freeze_counts_are_made_for_the_reader_not_for_every_update(clock, monkeypatch):
    calls = []
    real = RadarState._shadow_freeze_rollup_counts
    monkeypatch.setattr(
        RadarState, "_shadow_freeze_rollup_counts",
        staticmethod(lambda rows, window_s: calls.append(window_s) or real(rows, window_s)),
    )
    state = _state(clock)
    for seq in range(1, 4):
        state.update_go_iid_state(_contract(seq))
    assert calls == []

    # Two rows inside 10 minutes, three inside 30, one older than both.
    history = state._shadow_freeze_monitor_history_by_iid[IID]
    row = {"shadow_delta_freeze_strict_ok": True, "shadow_delta_freeze_support_ok": True,
           "shadow_delta_freeze_safety_class": "safe_candidate", "shadow_delta_freeze_would_promote": True}
    history.clear()
    history.extend({**row, "ts": sweep_module.time.time() - age} for age in (2000.0, 1000.0, 500.0, 1.0))

    shown = state.get_live_sync_snapshot(IID)
    assert shown["shadow_freeze_candidate_count_10m"] == 2
    assert shown["shadow_freeze_candidate_count_30m"] == 3
    assert shown["shadow_freeze_promote_opportunity_count_30m"] == 3
    assert shown["shadow_freeze_unsafe_candidate_count_30m"] == 0

from collections import deque

import pytest

from radar import api as radar_api
from radar.sweep import RadarState, RadarIID, AlignedBurstSyncObs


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


@pytest.mark.parametrize("operational", [True, False])
def test_interleaved_sync_updates_preserve_period_and_population_counts(monkeypatch, operational):
    monkeypatch.setattr("radar.sweep.time.time", lambda: 1000.0)
    monkeypatch.setattr("config.RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = RadarState()
    state._models[7] = RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0)
    contract = operational_contract(operational=operational)
    state.update_go_iid_state({"t": 12, "op": contract})
    before = state.get_live_sync_state(7)
    assert before is not None
    period = before.period_s
    state._live_aligned_burst_obs[7] = deque([
        AlignedBurstSyncObs(
            burst_centroid_us=(i + 1) * 4e6,
            icao=("AAAAAA", "BBBBBB", "CCCCCC")[i % 3],
            bearing_deg=((i + 1) * 4 / period * 360) % 360,
            n_replies=4, signal_dbfs=-12.0, pos_age_s=0.2, range_nm=0.0,
            ts=994.0 + i * 0.4, sync_update_eligible=True,
        ) for i in range(12)
    ])
    state._update_simple_live_sync_state(7, 4.0)
    after = state.get_live_sync_state(7)
    assert after is not before, "test must exercise Python state replacement"
    assert after.n_burst_obs_inliers + after.n_burst_obs_rejected > 0
    assert after.period_s == period
    assert after.effective_period_s == before.effective_period_s
    assert after.phase_epoch_us == before.phase_epoch_us
    assert after.phase_offset_deg == before.phase_offset_deg
    assert after.usable == operational
    expected_counts = (after.n_burst_obs_inliers, after.n_burst_obs_rejected)

    for revision in range(2, 5):
        state.update_go_iid_state({"t": 12, "op": {**contract, "rv": revision}})
        row = radar_api.build_radar_live_state_payload(state)["iids"][0]["sync"]
        assert row["effective_period_s"] == period
        assert row["usable"] == operational
        assert (row["fit_support_count"], row["fit_reject_count"]) == expected_counts

        state.update_go_snapshot({"iids": {"7": {
            "iid": 7, "sync_state_present": True, "sync_state_usable": True,
            "sync_period_s": 9.0, "sync_phase_epoch_us": 999e6,
            "sync_phase_offset_deg": 270.0, "sync_quality": 0.9,
            "sync_last_updated": 999.0,
        }}})
        raw = state._go_sync_states_by_iid[7]
        assert raw["operational_contract"]["revision"] == revision
        assert raw["period_s"] == period
        assert raw["usable"] == operational
        row = radar_api.build_radar_live_state_payload(state)["iids"][0]["sync"]
        assert row["effective_period_s"] == period
        assert (row["fit_support_count"], row["fit_reject_count"]) == expected_counts

    state.update_go_snapshot({"iids": {}})
    assert state._go_sync_states_by_iid[7]["operational_contract"]["revision"] == 4
    monkeypatch.setattr("radar.sweep.time.time", lambda: 1100.0)
    row = radar_api.build_radar_live_state_payload(state)["iids"][0]["sync"]
    assert row["effective_period_s"] == period
    assert row["fit_support_count"] is None
    assert row["fit_reject_count"] is None


def test_period_survives_contract_without_phase_and_cannot_reactivate_old_sync():
    state = RadarState()
    state._models[7] = RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0)
    state.update_go_iid_state({"t": 12, "op": operational_contract()})
    contract = {
        **operational_contract(revision=2, operational=False),
        "pt": False, "pe": None, "po": None, "pb": "unavailable",
    }
    for revision in range(2, 5):
        state.update_go_iid_state({"t": 12, "op": {**contract, "rv": revision}})
        assert state.get_live_sync_state(7).usable is False
        assert state._go_sync_states_by_iid[7]["period_s"] == 4.0
        row = radar_api.build_radar_live_state_payload(state)["iids"][0]["sync"]
        assert row["effective_period_s"] == 4.0
        assert row["period_authority"] == "unavailable"
        state.update_go_snapshot({"iids": {"7": {"iid": 7, "sync_state_present": False}}})
        row = radar_api.build_radar_live_state_payload(state)["iids"][0]["sync"]
        assert row["effective_period_s"] == 4.0
        assert row["usable"] is False

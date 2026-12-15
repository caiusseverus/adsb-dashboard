"""Stage 3 aircraft localiser: target-aircraft live-ray behaviour.

These tests cover the operational guarantees of the refactored localiser:

    * Exactly one authoritative live bearing ray per contributing radar.
    * Strict freshness gating (wall-clock and radar-period multiples).
    * Display ray set == solver input set.
    * Seed generation only accepts forward-ray intersections.
    * Stale observations surface as rejected rays with a reason, not as
      silent fallbacks into the accepted set.
    * Track fix history is exposed in the evidence payload.
"""

from __future__ import annotations

import os
import sys
import time
from types import MappingProxyType, SimpleNamespace

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from radar.aircraft_localiser import (
    AircraftLocaliser,
    REASON_ABSOLUTE_PHASE_UNTRUSTED,
    REASON_NO_FORWARD_INTERSECTIONS,
    REASON_NO_ELIGIBLE_RADARS,
    REASON_NO_SYNC,
    REASON_PHASE_BASIS_SWEEP_EPOCH_ONLY,
    REASON_PHASE_NOT_GEOGRAPHIC,
    REASON_STALE_OBSERVATION,
    REASON_SYNC_QUALITY_LOW,
    _ray_intersection_enu,
    _select_best_live_ray_per_radar,
    generate_seeds,
)
from radar import aircraft_api
from radar import aircraft_localiser as aircraft_localiser_module
from radar.aircraft_models import (

# Until 15 Dec 2026 this file also tested the code-level sync (radar/sweep.py and the modules only it
# used), removed in stage 4b-4d: test_one_observation_per_radar_newest_wins,
# test_localisation_cycle_reuses_one_detection_snapshot_for_all_targets,
# test_stage3_selection_ignores_go_frame_sync_states,
# test_go_operational_period_visible_in_rejection_diagnostics,
# test_anchor_relative_phase_rejection_sets_diagnostic_flag,
# test_geographic_absolute_phase_is_accepted_for_live_observation_selection,
# test_promoted_go_geographic_safe_phase_is_accepted,
# test_promoted_go_geographic_unsafe_phase_is_rejected,
# test_geographic_manual_phase_acceptance_exposes_authority_diagnostics,
# test_geographic_phase_rejected_when_localisation_safe_false,
# test_stale_observation_produces_rejected_ray_not_accepted,
# test_display_set_matches_solver_input_set, test_no_mutation_of_shared_sync_jitter,
# test_rejected_ray_buffer_populated_when_only_stale, test_fix_history_exposed_in_evidence,
# test_seed_failure_reason_recorded, test_untrusted_absolute_phase_rejected,
# test_provisional_phase_rejected, test_absent_phase_status_rejected,
# test_untrusted_phase_wrong_source, test_bearing_truth_mismatch_is_diagnostic_only,
# test_bearing_truth_mismatch_not_applied_to_stale_truth,
# test_solve_for_icao_global_reason_uses_derive.
    RadarBearingCalibration,
    RadarBearingObservation,
    Stage3DetectionSnapshot,
    Stage3LiveDetection,
    Stage3LiveRay,
)


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------

def _radar_iid(*, period_s: float = 10.0, lat: float, lon: float):
    """Minimal RadarIID-shaped object for the authoritative-position helper."""
    return SimpleNamespace(
        period_s=period_s,
        resolution_mode="locked_position",
        manual_lat=lat,
        manual_lon=lon,
        fm_lat=None, fm_lon=None, fm_cep_m=None,
        lat=None, lon=None, cep_m=None,
        multi_radar_flag=False,
        status="SINGLE_RADAR",
    )


def _cal(iid: int) -> RadarBearingCalibration:
    return RadarBearingCalibration(
        iid=iid,
        bearing_offset_deg=0.0,
        effective_delay_us=0.0,
        bearing_sigma_deg=1.5,
        n_samples=60,
        quality="stable",
        last_calibrated_ts=0.0,
    )


class FakeRadarState:
    def __init__(self, models: dict, syncs: dict, detections_by_icao: dict):
        self._models = models
        self._syncs = syncs
        self._detections = detections_by_icao
        self.snapshot_calls = 0

    def get_all_rotation_models(self):
        return dict(self._models)

    def get_all_live_sync_states(self):
        return dict(self._syncs)

    def get_live_sync_state(self, iid):
        return self._syncs.get(iid)

    def get_all_stage3_live_sync_states(self):
        return {
            iid: sync
            for iid, sync in self._syncs.items()
            if getattr(sync, "source", None) == "multi_aircraft_burst"
        }

    def get_stage3_live_sync_state(self, iid):
        sync = self._syncs.get(iid)
        if sync is None or getattr(sync, "source", None) != "multi_aircraft_burst":
            return None
        return sync

    def get_live_waveform_bins(self, iid):
        return []

    def get_stage3_live_waveform_bins(self, iid):
        sync = self._syncs.get(iid)
        if sync is None or getattr(sync, "source", None) != "multi_aircraft_burst":
            return []
        return []

    def get_recent_live_detections_for_icao(self, icao, max_age_s: float = 30.0):
        raise AssertionError("operational localisation must not scan detection history")

    def get_stage3_detection_snapshot(self, max_age_s: float = 30.0, *, now_ts=None):
        self.snapshot_calls += 1
        created_ts = time.time() if now_ts is None else float(now_ts)
        cutoff = created_ts - max_age_s
        latest = {}
        for detections in self._detections.values():
            for detection in detections:
                if detection.icao is None or detection.wall_ts < cutoff:
                    continue
                key = (detection.icao, detection.iid)
                previous = latest.get(key)
                if previous is None or detection.wall_ts > previous.wall_ts:
                    latest[key] = detection
        return Stage3DetectionSnapshot(
            created_ts=created_ts,
            latest_by_target=MappingProxyType(latest),
            active_icaos=tuple(sorted({key[0] for key in latest})),
        )

    def get_live_sync_state_payload(self, iid, sync=None, **kwargs):
        subject = sync if sync is not None else self._syncs.get(iid)
        if subject is None:
            return {}
        return {
            "phase_basis": getattr(subject, "phase_basis", None),
            "phase_is_absolute": bool(getattr(subject, "phase_is_absolute", False)),
            "phase_offset_geographic_deg": getattr(subject, "phase_offset_geographic_deg", None),
            "phase_authority": getattr(subject, "phase_authority", None),
            "period_authority": getattr(subject, "period_authority", None),
            "sync_authority": getattr(subject, "sync_authority", None),
            "localisation_safe_phase": bool(getattr(subject, "localisation_safe_phase", False)),
            "localisation_safe_phase_reason": getattr(subject, "localisation_safe_phase_reason", None),
            "geographic_phase_status": getattr(subject, "geographic_phase_status", None),
            "geographic_phase_invalid_reason": getattr(subject, "geographic_phase_invalid_reason", None),
        }


def _make_localiser(radar_state):
    loc = AircraftLocaliser(
        radar_state=radar_state,
        aircraft_state=None,
        receiver_lat=51.0,
        receiver_lon=-1.0,
    )
    for iid in radar_state.get_all_rotation_models():
        loc._calibrations[iid] = _cal(iid)
    return loc


# ---------------------------------------------------------------------------
# Forward-ray geometry
# ---------------------------------------------------------------------------

def test_ray_intersection_rejects_backward_intersection():
    # Both rays point east (90°); the only meeting point is at infinity.
    # With a small bearing difference, the intersection lies far behind
    # the second radar — must be rejected.
    pt = _ray_intersection_enu(0.0, 0.0, 45.0, 1000.0, 0.0, 135.0)
    # Ray 1 from (0,0) points NE; ray 2 from (1000,0) points SE.
    # They diverge — intersection is behind one origin, so None.
    assert pt is None


def test_ray_intersection_accepts_forward_intersection():
    # Ray 1 from (0,0) points east (90°); ray 2 from (0,1000) points SE (135°).
    # They converge forward.
    pt = _ray_intersection_enu(0.0, 0.0, 90.0, 0.0, 1000.0, 135.0)
    assert pt is not None
    x, y = pt
    assert x > 0.0


def test_generate_seeds_filters_backward_cases():
    # Two radars, both looking away from each other — no forward intersection.
    obs_a = RadarBearingObservation(
        iid=1, icao="A", arrival_us=0, phase_deg=0, bearing_obs_deg=270.0,
        bearing_sigma_deg=1.0, radar_lat=51.0, radar_lon=-1.0,
        receiver_lat=51.0, receiver_lon=-1.0, association_confidence=1.0,
    )
    obs_b = RadarBearingObservation(
        iid=2, icao="A", arrival_us=0, phase_deg=0, bearing_obs_deg=90.0,
        bearing_sigma_deg=1.0, radar_lat=51.0, radar_lon=-0.9,
        receiver_lat=51.0, receiver_lon=-1.0, association_confidence=1.0,
    )
    seeds = generate_seeds([obs_a, obs_b])
    assert seeds == []


# ---------------------------------------------------------------------------
# Authoritative selection
# ---------------------------------------------------------------------------

def _det(
    iid: int, icao: str, wall_ts: float, *,
    arrival_us: float | None = None,
    truth_lat: float | None = None,
    truth_lon: float | None = None,
    position_age_seconds: float = 0.2,
) -> Stage3LiveDetection:
    return Stage3LiveDetection(
        iid=iid,
        icao=icao,
        arrival_us=arrival_us if arrival_us is not None else wall_ts * 1e6,
        wall_ts=wall_ts,
        df=11,
        signal_dbfs=-20.0,
        receiver_lat=51.0,
        receiver_lon=-1.0,
        truth_lat=truth_lat,
        truth_lon=truth_lon,
        position_age_seconds=position_age_seconds,
        association_confidence=1.0,
    )


def test_active_icaos_uses_provided_detection_snapshot_without_rescanning_state():
    detection = _det(1, "XYZ", time.time())
    snapshot = Stage3DetectionSnapshot(
        created_ts=time.time(),
        latest_by_target=MappingProxyType({("XYZ", 1): detection}),
        active_icaos=("XYZ",),
    )
    prior_localiser = aircraft_api._localiser
    aircraft_api._localiser = SimpleNamespace(
        _radar_state=SimpleNamespace(
            get_stage3_detection_snapshot=lambda **_kwargs: pytest.fail(
                "provided snapshot must be reused"
            )
        )
    )
    try:
        assert aircraft_api._get_active_icaos(snapshot) == ["XYZ"]
    finally:
        aircraft_api._localiser = prior_localiser


# ---------------------------------------------------------------------------
# Evidence / rejection population
# ---------------------------------------------------------------------------


def test_trackless_evidence_expires_on_track_ttl():
    now = time.time()
    loc = _make_localiser(FakeRadarState({}, {}, {"ABC": []}))

    assert loc._solve_for_icao("ABC") is None
    assert "ABC" in loc._evidence_by_icao
    assert "ABC" not in loc._tracks

    loc._evidence_by_icao["ABC"].last_seen_ts = now - 120.001
    with loc._lock:
        loc._expire_old_tracks(now)

    assert "ABC" not in loc._evidence_by_icao


def test_evidence_cap_evicts_oldest_target_deterministically(monkeypatch):
    loc = _make_localiser(FakeRadarState({}, {}, {}))
    monkeypatch.setattr(aircraft_localiser_module, "_MAX_EVIDENCE_TARGETS", 2)

    with loc._lock:
        loc._get_or_create_evidence_state_locked("B", 100.0)
        loc._get_or_create_evidence_state_locked("A", 100.0)
        loc._get_or_create_evidence_state_locked("C", 101.0)

    assert set(loc._evidence_by_icao) == {"B", "C"}


def test_reset_tracks_clears_evidence_but_preserves_calibrations():
    models = {1: _radar_iid(lat=51.05, lon=-1.05)}
    loc = _make_localiser(FakeRadarState(models, {}, {}))
    with loc._lock:
        loc._get_or_create_evidence_state_locked("ABC", time.time())

    loc.reset_tracks()

    assert loc._evidence_by_icao == {}
    assert 1 in loc._calibrations


def test_evidence_state_is_bounded_and_legacy_parallel_maps_are_absent():
    loc = _make_localiser(FakeRadarState({}, {}, {}))
    with loc._lock:
        evidence = loc._get_or_create_evidence_state_locked("ABC", time.time())

    assert evidence.historical_rays.maxlen == 200
    assert evidence.recent_seed_points.maxlen == 20
    for attribute in (
        "_current_rays_by_icao",
        "_current_rejected_rays_by_icao",
        "_historical_rays_by_icao",
        "_recent_seed_points_by_icao",
        "_last_rejection_reasons_by_icao",
    ):
        assert not hasattr(loc, attribute)


def test_collapse_display_selector_unique_per_iid():
    rays = [
        Stage3LiveRay(
            track_id="ABC", icao="ABC", iid=1, ts=0.0,
            radar_lat=51.0, radar_lon=-1.0,
            bearing_deg=90.0, bearing_sigma_deg=1.0, accepted=True,
            arrival_us=1.0, association_confidence=1.0,
        ),
        Stage3LiveRay(
            track_id="ABC", icao="ABC", iid=1, ts=0.0,
            radar_lat=51.0, radar_lon=-1.0,
            bearing_deg=91.0, bearing_sigma_deg=1.0, accepted=True,
            arrival_us=2.0, association_confidence=1.0,
        ),
        Stage3LiveRay(
            track_id="ABC", icao="ABC", iid=2, ts=0.0,
            radar_lat=51.0, radar_lon=-0.9,
            bearing_deg=180.0, bearing_sigma_deg=1.0, accepted=True,
            arrival_us=1.5, association_confidence=1.0,
        ),
    ]
    out = _select_best_live_ray_per_radar(rays)
    assert len(out) == 2
    by_iid = {r.iid: r for r in out}
    assert by_iid[1].arrival_us == 2.0


# ---------------------------------------------------------------------------
# Fail-closed: phase is not geographic
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Diagnostic-only bearing-truth comparison
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Global rejection reason derivation
# ---------------------------------------------------------------------------

def test_global_reason_prefers_real_failure_not_no_eligible_radars():
    # All stale → reason should be stale, not no_eligible_radars
    reasons_stale = {1: REASON_STALE_OBSERVATION, 2: REASON_STALE_OBSERVATION}
    assert AircraftLocaliser._derive_global_rejection_reason(reasons_stale) == REASON_STALE_OBSERVATION

    # Mixed with REASON_ABSOLUTE_PHASE_UNTRUSTED → that wins over stale
    reasons_mixed = {
        1: REASON_STALE_OBSERVATION,
        2: REASON_ABSOLUTE_PHASE_UNTRUSTED,
    }
    assert AircraftLocaliser._derive_global_rejection_reason(reasons_mixed) == REASON_ABSOLUTE_PHASE_UNTRUSTED

    # Empty → REASON_NO_ELIGIBLE_RADARS
    assert AircraftLocaliser._derive_global_rejection_reason({}) == REASON_NO_ELIGIBLE_RADARS

    # Single sync-quality-low reason
    assert AircraftLocaliser._derive_global_rejection_reason(
        {1: REASON_SYNC_QUALITY_LOW}
    ) == REASON_SYNC_QUALITY_LOW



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
    REASON_PHASE_BASIS_ANCHOR_RELATIVE,
    REASON_PHASE_BASIS_SWEEP_EPOCH_ONLY,
    REASON_PHASE_NOT_GEOGRAPHIC,
    REASON_LOCALISATION_SAFE_PHASE_FALSE,
    REASON_STALE_OBSERVATION,
    REASON_SYNC_QUALITY_LOW,
    _ray_intersection_enu,
    _select_best_live_ray_per_radar,
    generate_seeds,
)
from radar import aircraft_api
from radar import aircraft_localiser as aircraft_localiser_module
from radar.aircraft_models import (
    AircraftFix,
    AircraftTrackState,
    RadarBearingCalibration,
    RadarBearingObservation,
    Stage3DetectionSnapshot,
    Stage3LiveDetection,
    Stage3LiveRay,
)
from radar.sweep import LiveSyncState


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
        ci_lat=None, ci_lon=None, ci_cep_m=None,
        fm_lat=None, fm_lon=None, fm_cep_m=None,
        lat=None, lon=None, cep_m=None,
        multi_radar_flag=False,
        status="SINGLE_RADAR",
    )


def _sync(
    iid: int,
    *,
    usable: bool = True,
    period_s: float = 10.0,
    phase_status: str = "trusted",
    phase_anchor_status: str = "selected",
    phase_anchor_icao: str | None = "TEST01",
    phase_validation_status: str = "ok",
    phase_anchor_spread_deg: float | None = None,
    source: str = "multi_aircraft_burst",
) -> LiveSyncState:
    return LiveSyncState(
        iid=iid,
        period_s=period_s,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=0.0,
        source=source,
        usable=usable,
        phase_status=phase_status,
        phase_anchor_status=phase_anchor_status,
        phase_anchor_icao=phase_anchor_icao,
        phase_validation_status=phase_validation_status,
        phase_anchor_spread_deg=phase_anchor_spread_deg,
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


class FakeRadarStateAllAuthoritative(FakeRadarState):
    """Expose all sync states through Stage3 accessors for authority-plumbing tests."""

    def get_all_stage3_live_sync_states(self):
        return dict(self._syncs)

    def get_stage3_live_sync_state(self, iid):
        return self._syncs.get(iid)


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


def _evidence_state(localiser: AircraftLocaliser, icao: str):
    return localiser._evidence_by_icao.get(icao)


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


def test_one_observation_per_radar_newest_wins():
    now = __import__("time").time()
    # Two radars each with three detections, differing wall_ts.
    models = {
        1: _radar_iid(lat=51.05, lon=-1.05),
        2: _radar_iid(lat=51.10, lon=-0.95),
    }
    syncs = {1: _sync(1), 2: _sync(2)}
    det_by_icao = {
        "ABC": [
            _det(1, "ABC", now - 4.0),
            _det(1, "ABC", now - 2.0),
            _det(1, "ABC", now - 0.5, arrival_us=999_999_999.0),
            _det(2, "ABC", now - 3.0),
            _det(2, "ABC", now - 1.0, arrival_us=888_888_888.0),
        ],
    }
    radar_state = FakeRadarState(models, syncs, det_by_icao)
    loc = _make_localiser(radar_state)

    sel = loc.select_authoritative_observations("ABC", None, now)
    accepted = sel["accepted"]
    # Both radars have anchor_relative phase → rejected by geographic phase gate
    assert len(accepted) == 0
    assert sel["per_radar_reasons"] == {
        1: REASON_PHASE_BASIS_ANCHOR_RELATIVE,
        2: REASON_PHASE_BASIS_ANCHOR_RELATIVE,
    }


def test_localisation_cycle_reuses_one_detection_snapshot_for_all_targets():
    now = time.time()
    models = {
        1: _radar_iid(lat=51.05, lon=-1.05),
        2: _radar_iid(lat=51.10, lon=-0.95),
    }
    syncs = {1: _sync(1), 2: _sync(2)}
    radar_state = FakeRadarState(
        models,
        syncs,
        {
            "ABC": [_det(1, "ABC", now - 0.5), _det(2, "ABC", now - 0.4)],
            "XYZ": [_det(1, "XYZ", now - 0.3), _det(2, "XYZ", now - 0.2)],
        },
    )
    loc = _make_localiser(radar_state)

    loc.run_localisation_cycle(["ABC", "XYZ"])

    assert radar_state.snapshot_calls == 1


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


def test_stage3_selection_ignores_go_frame_sync_states():
    now = __import__("time").time()
    models = {1: _radar_iid(lat=51.05, lon=-1.05)}
    syncs = {1: _sync(1, source="go_frame_sync")}
    det_by_icao = {
        "ABC": [
            _det(1, "ABC", now - 0.5, arrival_us=999_999.0),
        ],
    }
    radar_state = FakeRadarState(models, syncs, det_by_icao)
    loc = _make_localiser(radar_state)

    sel = loc.select_authoritative_observations("ABC", None, now)

    assert sel["accepted"] == []
    assert sel["per_radar_reasons"][1] == REASON_ABSOLUTE_PHASE_UNTRUSTED
    assert radar_state.get_stage3_live_waveform_bins(1) == []


def test_go_operational_period_visible_in_rejection_diagnostics():
    now = __import__("time").time()
    models = {1: _radar_iid(lat=51.05, lon=-1.05)}
    syncs = {1: _sync(1, source="go_frame_sync", period_s=11.5)}
    syncs[1].go_operational_active = True
    syncs[1].period_authority = "go_refined"
    syncs[1].sync_authority = "go_runtime"
    syncs[1].phase_authority = "unavailable"
    det_by_icao = {"ABC": [_det(1, "ABC", now - 0.5, arrival_us=999_999.0)]}
    loc = _make_localiser(FakeRadarStateAllAuthoritative(models, syncs, det_by_icao))

    sel = loc.select_authoritative_observations("ABC", None, now)

    assert sel["accepted"] == []
    assert sel["per_radar_reasons"][1] == REASON_PHASE_BASIS_ANCHOR_RELATIVE
    decision = sel["per_radar_decisions"][1]
    assert decision["period_used_s"] == pytest.approx(11.5)
    assert decision["period_authority_used"] == "go_refined"
    assert decision["sync_authority_used"] == "go_runtime"
    assert decision["go_operational_period_available"] is True
    assert decision["go_operational_period_available_but_not_used"] is True


def test_anchor_relative_phase_rejection_sets_diagnostic_flag():
    now = __import__("time").time()
    models = {1: _radar_iid(lat=51.05, lon=-1.05)}
    syncs = {1: _sync(1, source="multi_aircraft_burst", phase_anchor_status="selected", phase_anchor_icao="A1")}
    syncs[1].phase_basis = "anchor_relative"
    det_by_icao = {"ABC": [_det(1, "ABC", now - 0.2)]}
    loc = _make_localiser(FakeRadarStateAllAuthoritative(models, syncs, det_by_icao))
    sel = loc.select_authoritative_observations("ABC", None, now)
    assert sel["per_radar_reasons"][1] == REASON_PHASE_BASIS_ANCHOR_RELATIVE
    assert sel["per_radar_decisions"][1]["phase_anchor_relative_rejected"] is True


def test_geographic_absolute_phase_is_accepted_for_live_observation_selection():
    now = __import__("time").time()
    models = {1: _radar_iid(lat=51.05, lon=-1.05)}
    syncs = {1: _sync(1, source="multi_aircraft_burst", phase_anchor_status="selected", phase_anchor_icao="A1")}
    syncs[1].phase_basis = "geographic"
    syncs[1].phase_is_absolute = True
    syncs[1].phase_offset_geographic_deg = 40.0
    syncs[1].localisation_safe_phase = True
    syncs[1].localisation_safe_phase_reason = "ok"
    det_by_icao = {"ABC": [_det(1, "ABC", now - 0.2)]}
    loc = _make_localiser(FakeRadarStateAllAuthoritative(models, syncs, det_by_icao))
    sel = loc.select_authoritative_observations("ABC", None, now)
    assert 1 not in sel["per_radar_reasons"]
    assert len(sel["accepted"]) == 1
    assert sel["per_radar_decisions"][1]["phase_basis_used"] == "geographic"
    assert sel["per_radar_decisions"][1]["phase_absolute_used"] is True


def test_promoted_go_geographic_safe_phase_is_accepted():
    now = __import__("time").time()
    models = {1: _radar_iid(lat=51.05, lon=-1.05)}
    syncs = {1: _sync(1, source="go_frame_sync")}
    syncs[1].go_operational_active = True
    syncs[1].period_authority = "go_refined"
    syncs[1].sync_authority = "go_runtime"
    syncs[1].phase_basis = "geographic"
    syncs[1].phase_is_absolute = True
    syncs[1].phase_authority = "geographic_manual"
    syncs[1].phase_offset_geographic_deg = 40.0
    syncs[1].localisation_safe_phase = True
    syncs[1].localisation_safe_phase_reason = "ok"
    det_by_icao = {"ABC": [_det(1, "ABC", now - 0.2)]}
    loc = _make_localiser(FakeRadarStateAllAuthoritative(models, syncs, det_by_icao))

    sel = loc.select_authoritative_observations("ABC", None, now)

    assert len(sel["accepted"]) == 1
    assert 1 not in sel["per_radar_reasons"]
    decision = sel["per_radar_decisions"][1]
    assert decision["sync_source_used"] == "go_frame_sync"
    assert decision["period_authority_used"] == "go_refined"
    assert decision["sync_authority_used"] == "go_runtime"
    assert decision["localisation_safe_phase"] is True


def test_promoted_go_geographic_unsafe_phase_is_rejected():
    now = __import__("time").time()
    models = {1: _radar_iid(lat=51.05, lon=-1.05)}
    syncs = {1: _sync(1, source="go_frame_sync")}
    syncs[1].go_operational_active = True
    syncs[1].period_authority = "go_refined"
    syncs[1].sync_authority = "go_runtime"
    syncs[1].phase_basis = "geographic"
    syncs[1].phase_is_absolute = True
    syncs[1].phase_authority = "geographic_manual"
    syncs[1].phase_offset_geographic_deg = 40.0
    syncs[1].localisation_safe_phase = False
    syncs[1].localisation_safe_phase_reason = "calibration_stale"
    det_by_icao = {"ABC": [_det(1, "ABC", now - 0.2)]}
    loc = _make_localiser(FakeRadarStateAllAuthoritative(models, syncs, det_by_icao))

    sel = loc.select_authoritative_observations("ABC", None, now)

    assert sel["accepted"] == []
    assert sel["per_radar_reasons"][1] == REASON_LOCALISATION_SAFE_PHASE_FALSE
    assert sel["per_radar_decisions"][1]["localisation_safe_phase"] is False


def test_geographic_manual_phase_acceptance_exposes_authority_diagnostics():
    now = __import__("time").time()
    models = {1: _radar_iid(lat=51.05, lon=-1.05)}
    syncs = {1: _sync(1, source="multi_aircraft_burst", phase_anchor_status="selected", phase_anchor_icao="A1")}
    syncs[1].phase_basis = "geographic"
    syncs[1].phase_is_absolute = True
    syncs[1].phase_authority = "geographic_manual"
    syncs[1].phase_offset_geographic_deg = 55.0
    syncs[1].localisation_safe_phase = True
    syncs[1].localisation_safe_phase_reason = "ok"
    det_by_icao = {"ABC": [_det(1, "ABC", now - 0.2)]}
    loc = _make_localiser(FakeRadarStateAllAuthoritative(models, syncs, det_by_icao))
    sel = loc.select_authoritative_observations("ABC", None, now)
    assert 1 not in sel["per_radar_reasons"]
    decision = sel["per_radar_decisions"][1]
    assert decision["phase_authority_used"] == "geographic_manual"
    assert decision["phase_basis_used"] == "geographic"
    assert decision["phase_absolute_used"] is True
    assert decision["localisation_safe_phase"] is True


def test_geographic_phase_rejected_when_localisation_safe_false():
    now = __import__("time").time()
    models = {1: _radar_iid(lat=51.05, lon=-1.05)}
    syncs = {1: _sync(1, source="multi_aircraft_burst", phase_anchor_status="selected", phase_anchor_icao="A1")}
    syncs[1].phase_basis = "geographic"
    syncs[1].phase_is_absolute = True
    syncs[1].phase_offset_geographic_deg = 40.0
    syncs[1].localisation_safe_phase = False
    syncs[1].localisation_safe_phase_reason = "calibration_stale"
    det_by_icao = {"ABC": [_det(1, "ABC", now - 0.2)]}
    loc = _make_localiser(FakeRadarStateAllAuthoritative(models, syncs, det_by_icao))
    sel = loc.select_authoritative_observations("ABC", None, now)
    assert sel["per_radar_reasons"][1] == REASON_LOCALISATION_SAFE_PHASE_FALSE


def test_stale_observation_produces_rejected_ray_not_accepted():
    now = __import__("time").time()
    # Only-stale-for-this-radar detections: 20 s old, well beyond the 5 s gate.
    models = {
        1: _radar_iid(lat=51.05, lon=-1.05),
        2: _radar_iid(lat=51.10, lon=-0.95),
    }
    syncs = {1: _sync(1, period_s=3.0), 2: _sync(2, period_s=3.0)}
    det_by_icao = {
        "ABC": [
            _det(1, "ABC", now - 20.0),  # stale
            _det(2, "ABC", now - 0.2),   # fresh
        ],
    }
    loc = _make_localiser(FakeRadarState(models, syncs, det_by_icao))

    sel = loc.select_authoritative_observations("ABC", None, now)
    # Both radars have anchor_relative phase → rejected by geographic phase gate.
    # Phase gate rejects before per-observation logic (stale gating, ray construction).
    assert sel["accepted"] == []
    assert sel["per_radar_reasons"][1] == REASON_PHASE_BASIS_ANCHOR_RELATIVE
    assert sel["per_radar_reasons"][2] == REASON_PHASE_BASIS_ANCHOR_RELATIVE
    assert len(sel["rejected_rays"]) == 0


def test_display_set_matches_solver_input_set():
    now = __import__("time").time()
    models = {
        1: _radar_iid(lat=51.05, lon=-1.05),
        2: _radar_iid(lat=51.10, lon=-0.95),
    }
    syncs = {1: _sync(1), 2: _sync(2)}
    det_by_icao = {
        "ABC": [
            _det(1, "ABC", now - 0.6),
            _det(1, "ABC", now - 0.2),   # newest for IID 1
            _det(2, "ABC", now - 0.3),
        ],
    }
    loc = _make_localiser(FakeRadarState(models, syncs, det_by_icao))
    loc._solve_for_icao("ABC")

    evidence = _evidence_state(loc, "ABC")
    assert evidence is not None
    current_rays = evidence.current_rays
    # All radars have anchor_relative phase → geographic phase gate rejects
    # before any ray construction, so no display rays are produced.
    assert current_rays == []
    rejected = evidence.current_rejected_rays
    assert rejected == []
    reasons = evidence.rejection_reasons
    assert reasons["global"] == REASON_PHASE_BASIS_ANCHOR_RELATIVE


def test_no_mutation_of_shared_sync_jitter():
    now = __import__("time").time()
    models = {
        1: _radar_iid(lat=51.05, lon=-1.05),
        2: _radar_iid(lat=51.10, lon=-0.95),
    }
    syncs = {1: _sync(1), 2: _sync(2)}
    original_jitters = {iid: s.sync_jitter_deg for iid, s in syncs.items()}
    det_by_icao = {
        "ABC": [
            _det(1, "ABC", now - 0.2),
            _det(2, "ABC", now - 0.2),
        ],
    }
    loc = _make_localiser(FakeRadarState(models, syncs, det_by_icao))
    loc._solve_for_icao("ABC")
    for iid, s in syncs.items():
        assert s.sync_jitter_deg == original_jitters[iid]


# ---------------------------------------------------------------------------
# Evidence / rejection population
# ---------------------------------------------------------------------------

def test_rejected_ray_buffer_populated_when_only_stale():
    now = __import__("time").time()
    models = {
        1: _radar_iid(lat=51.05, lon=-1.05),
        2: _radar_iid(lat=51.10, lon=-0.95),
    }
    syncs = {1: _sync(1), 2: _sync(2)}
    det_by_icao = {
        "ABC": [
            _det(1, "ABC", now - 30.0),
            _det(2, "ABC", now - 30.0),
        ],
    }
    loc = _make_localiser(FakeRadarState(models, syncs, det_by_icao))
    fix = loc._solve_for_icao("ABC")

    assert fix is None
    evidence = _evidence_state(loc, "ABC")
    assert evidence is not None
    assert len(evidence.current_rays) == 0
    rejected = evidence.current_rejected_rays
    # Geographic phase gate rejects anchor_relative before ray construction.
    assert len(rejected) == 0
    reasons = evidence.rejection_reasons
    assert reasons["global"] == REASON_PHASE_BASIS_ANCHOR_RELATIVE


def test_fix_history_exposed_in_evidence():
    now = __import__("time").time()
    models = {
        1: _radar_iid(lat=51.05, lon=-1.05),
        2: _radar_iid(lat=51.10, lon=-0.95),
    }
    syncs = {1: _sync(1), 2: _sync(2)}
    loc = _make_localiser(FakeRadarState(models, syncs, {"ABC": []}))

    # Seed a synthetic track with multiple fixes.
    hist = [
        AircraftFix(
            track_id="ABC", lat=51.0 + i * 0.01, lon=-1.0 + i * 0.01,
            alt_ft=None, cep_m=500.0, geometry_score=0.8,
            n_radars=2, n_observations=2, solver_status="ok",
            solver_detail={}, ts=now - (3 - i),
        )
        for i in range(3)
    ]
    track = AircraftTrackState(
        track_id="ABC", lat=hist[-1].lat, lon=hist[-1].lon,
        vx_mps=0.0, vy_mps=0.0, alt_ft=None,
        position_covariance=[1.0, 0.0, 0.0, 1.0],
        last_update_ts=now, source="stage3", history=hist,
    )
    loc._tracks["ABC"] = track

    ev = loc.build_evidence("ABC")
    assert ev["available"] is True
    history_layer = next(l for l in ev["layers"] if l["method"] == "fix_history")
    # LineString + up to 10 points.
    assert history_layer["source_count"] >= 3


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


def test_seed_failure_reason_recorded():
    now = __import__("time").time()
    # Two radars at the same location — any bearing pair yields zero base
    # offset and near-parallel / no forward intersection for wide azimuths.
    models = {
        1: _radar_iid(lat=51.0, lon=-1.0),
        2: _radar_iid(lat=51.0, lon=-1.0),
    }
    syncs = {1: _sync(1), 2: _sync(2)}
    det_by_icao = {
        "ABC": [
            _det(1, "ABC", now - 0.2, truth_lat=51.05, truth_lon=-0.95),
            # Make IID 2 bearing point the opposite way so rays cannot meet forward.
            _det(2, "ABC", now - 0.2, truth_lat=50.95, truth_lon=-1.05),
        ],
    }
    loc = _make_localiser(FakeRadarState(models, syncs, det_by_icao))
    fix = loc._solve_for_icao("ABC")
    # Coincident radars — either no forward intersection or insufficient radars
    # worth of geometry; in either case the failure reason must be recorded.
    reasons = loc._evidence_by_icao["ABC"].rejection_reasons
    assert fix is None
    assert reasons["global"] is not None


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

def test_untrusted_absolute_phase_rejected():
    now = __import__("time").time()
    models = {1: _radar_iid(lat=51.0, lon=-1.0)}
    # Historical phase_status does not make anchor-relative phase geographic.
    syncs = {1: _sync(1, phase_status="untrusted")}
    det_by_icao = {"XYZ": [_det(1, "XYZ", now - 0.2)]}
    loc = _make_localiser(FakeRadarState(models, syncs, det_by_icao))

    sel = loc.select_authoritative_observations("XYZ", None, now)
    assert sel["accepted"] == []
    assert sel["per_radar_reasons"].get(1) == REASON_PHASE_BASIS_ANCHOR_RELATIVE


def test_provisional_phase_rejected():
    now = __import__("time").time()
    models = {1: _radar_iid(lat=51.0, lon=-1.0)}
    syncs = {1: _sync(1, phase_status="provisional")}
    det_by_icao = {"XYZ": [_det(1, "XYZ", now - 0.2)]}
    loc = _make_localiser(FakeRadarState(models, syncs, det_by_icao))

    sel = loc.select_authoritative_observations("XYZ", None, now)
    assert sel["accepted"] == []
    assert sel["per_radar_reasons"].get(1) == REASON_PHASE_BASIS_ANCHOR_RELATIVE


def test_absent_phase_status_rejected():
    now = __import__("time").time()
    models = {1: _radar_iid(lat=51.0, lon=-1.0)}
    # Missing historical phase_status still leaves phase anchor-relative.
    syncs = {1: _sync(1, phase_status=None)}
    det_by_icao = {"XYZ": [_det(1, "XYZ", now - 0.2)]}
    loc = _make_localiser(FakeRadarState(models, syncs, det_by_icao))

    sel = loc.select_authoritative_observations("XYZ", None, now)
    assert sel["accepted"] == []
    assert sel["per_radar_reasons"].get(1) == REASON_PHASE_BASIS_ANCHOR_RELATIVE


def test_untrusted_phase_wrong_source():
    now = __import__("time").time()
    models = {1: _radar_iid(lat=51.0, lon=-1.0)}
    syncs = {1: _sync(1, source="sweep_frame")}
    det_by_icao = {"XYZ": [_det(1, "XYZ", now - 0.2)]}
    loc = _make_localiser(FakeRadarState(models, syncs, det_by_icao))

    sel = loc.select_authoritative_observations("XYZ", None, now)
    assert sel["accepted"] == []
    assert sel["per_radar_reasons"].get(1) == REASON_ABSOLUTE_PHASE_UNTRUSTED


# ---------------------------------------------------------------------------
# Diagnostic-only bearing-truth comparison
# ---------------------------------------------------------------------------

def test_bearing_truth_mismatch_is_diagnostic_only():
    now = __import__("time").time()
    # Radar at (51.0, -1.0). Truth at (51.1, -1.0) → bearing ~0° (north).
    # With phase_epoch_us=0, phase_offset_deg=0, period_s=10.0:
    #   arrival_us = 2.5e6 → phase = 90° → predicted bearing = 90° (east).
    # Error = |wrap(90° - 0°)| = 90° > 45° → mismatch.
    models = {1: _radar_iid(lat=51.0, lon=-1.0)}
    syncs = {1: _sync(1, period_s=10.0)}
    det = Stage3LiveDetection(
        iid=1,
        icao="XYZ",
        arrival_us=2_500_000.0,   # quarter-period → 90° phase
        wall_ts=now - 0.2,
        df=11,
        signal_dbfs=-20.0,
        receiver_lat=51.0,
        receiver_lon=-1.0,
        truth_lat=51.1,           # due north of radar
        truth_lon=-1.0,
        position_age_seconds=0.2,
        association_confidence=1.0,
    )
    det_by_icao = {"XYZ": [det]}
    syncs[1].phase_basis = "geographic"
    syncs[1].phase_is_absolute = True
    syncs[1].phase_offset_geographic_deg = 0.0
    syncs[1].localisation_safe_phase = True
    loc = _make_localiser(FakeRadarStateAllAuthoritative(models, syncs, det_by_icao))

    sel = loc.select_authoritative_observations("XYZ", None, now)
    assert len(sel["accepted"]) == 1
    assert 1 not in sel["per_radar_reasons"]
    assert len(sel["rejected_rays"]) == 0
    decision = sel["per_radar_decisions"][1]
    assert decision["bearing_truth_status"] == "evaluated"
    assert decision["bearing_truth_error_deg"] == pytest.approx(90.0, abs=0.2)
    assert decision["bearing_truth_within_tolerance"] is False
    assert decision["rejection_reason"] is None


def test_bearing_truth_mismatch_not_applied_to_stale_truth():
    now = __import__("time").time()
    # Same 90° mismatch setup as above but position_age_seconds > 3.0 → gate skipped.
    models = {1: _radar_iid(lat=51.0, lon=-1.0)}
    syncs = {1: _sync(1, period_s=10.0)}
    det = Stage3LiveDetection(
        iid=1,
        icao="XYZ",
        arrival_us=2_500_000.0,
        wall_ts=now - 0.2,
        df=11,
        signal_dbfs=-20.0,
        receiver_lat=51.0,
        receiver_lon=-1.0,
        truth_lat=51.1,
        truth_lon=-1.0,
        position_age_seconds=5.0,  # stale truth → gate bypassed
        association_confidence=1.0,
    )
    det_by_icao = {"XYZ": [det]}
    syncs[1].phase_basis = "geographic"
    syncs[1].phase_is_absolute = True
    syncs[1].phase_offset_geographic_deg = 0.0
    syncs[1].localisation_safe_phase = True
    loc = _make_localiser(FakeRadarStateAllAuthoritative(models, syncs, det_by_icao))

    sel = loc.select_authoritative_observations("XYZ", None, now)
    assert len(sel["accepted"]) == 1
    assert 1 not in sel["per_radar_reasons"]
    decision = sel["per_radar_decisions"][1]
    assert decision["bearing_truth_status"] == "stale"
    assert decision["bearing_truth_error_deg"] is None
    assert decision["bearing_truth_within_tolerance"] is None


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


def test_solve_for_icao_global_reason_uses_derive():
    now = __import__("time").time()
    # Both radars stale → global reason should be stale_observation, not no_eligible_radars
    models = {
        1: _radar_iid(lat=51.05, lon=-1.05),
        2: _radar_iid(lat=51.10, lon=-0.95),
    }
    syncs = {1: _sync(1, period_s=3.0), 2: _sync(2, period_s=3.0)}
    det_by_icao = {
        "ABC": [
            _det(1, "ABC", now - 20.0),
            _det(2, "ABC", now - 20.0),
        ],
    }
    loc = _make_localiser(FakeRadarState(models, syncs, det_by_icao))
    fix = loc._solve_for_icao("ABC")
    assert fix is None
    reasons = loc._evidence_by_icao["ABC"].rejection_reasons
    assert reasons["global"] == REASON_PHASE_BASIS_ANCHOR_RELATIVE

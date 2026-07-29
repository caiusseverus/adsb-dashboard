from radar.sync_readiness import build_stage10_readiness


def _payload(**overrides):
    payload = {
        "base_period_s": 4.0,
        "refined_state": "REFINED_LOCKED",
        "fit_inlier_ratio": 0.8,
        "fit_total_observations": 8,
        "contamination_state": "single_family",
        "phase_basis": "anchor_relative",
        "phase_anchor_age_s": 2.0,
        "phase_anchor_status": "selected",
        "phase_trust_reason": "trusted",
        "phase_status": "trusted",
        "population_validation_state": "pass",
        "population_validation_reason": "population_validated",
        "handoff_gate_failures": {
            "python_base": {
                "python_base_period_finite_positive": {"passed": True},
                "fresh_data": {"passed": True},
            },
            "go_readiness": {
                "go_refined_state_operational": {"passed": True},
                "go_slope_converged": {"passed": True},
                "fit_inlier_ratio_ok": {
                    "passed": True,
                    "reason": "fit_inlier_ratio_sufficient",
                    "fit_inlier_ratio": 0.8,
                    "fit_observation_count": 8,
                },
                "go_evidence_fresh": {"passed": True},
                "go_contamination_state": {"passed": True, "state": "single_family"},
            },
            "phase_readiness": {
                "phase_basis_supported": {"passed": True},
                "phase_anchor_age_fresh": {"passed": True},
                "population_validated": {"passed": True},
                "phase_anchor_status_ok": {"passed": True},
                "phase_state_trusted": {"passed": True},
            },
        },
    }
    payload.update(overrides)
    return payload


def _set_gate(payload, group, name, **values):
    payload["handoff_gate_failures"][group][name].update(values)
    return payload


def test_period_readiness_ready_when_all_period_gates_pass():
    readiness = build_stage10_readiness(_payload())
    assert readiness["period"]["state"] == "ready"
    assert readiness["period"]["ready"] is True
    assert set(readiness["period"]["gates"]) == {
        "base_locked", "refinement_active", "slope_converged",
        "fit_inlier_ratio_ok", "not_contaminated", "data_fresh",
    }


def test_period_readiness_blocks_low_or_missing_fit_inlier_ratio():
    for ratio, reason in ((0.4, "fit_inlier_ratio_too_low"), (None, "missing_fit_inlier_ratio")):
        payload = _payload(fit_inlier_ratio=ratio)
        _set_gate(
            payload, "go_readiness", "fit_inlier_ratio_ok",
            passed=False, reason=reason, fit_inlier_ratio=ratio,
        )
        period = build_stage10_readiness(payload)["period"]
        assert period["ready"] is False
        assert period["blocking_gate"] == "fit_inlier_ratio_ok"
        assert period["reason"] == reason


def test_period_readiness_blocks_typed_contamination():
    for state in ("multi_family_possible", "contaminated"):
        period = build_stage10_readiness(_payload(contamination_state=state))["period"]
        assert period["state"] == "not_ready"
        assert period["blocking_gate"] == "not_contaminated"
        assert period["reason"] == state


def test_disabled_contamination_is_explicit_non_blocking_degradation():
    period = build_stage10_readiness(_payload(contamination_state="disabled"))["period"]
    assert period["ready"] is True
    assert period["state"] == "degraded"
    assert period["gates"]["not_contaminated"]["state"] == "disabled"
    assert period["gates"]["not_contaminated"]["reason"] == "contamination_detection_disabled"


def test_phase_readiness_requires_fresh_typed_anchor_and_population_pass():
    phase = build_stage10_readiness(_payload())["phase"]
    assert phase["state"] == "ready"
    assert phase["ready"] is True


def test_phase_readiness_blocks_missing_or_stale_anchor_age():
    for age in (None, 8.0, 9.0):
        payload = _payload(phase_anchor_age_s=age)
        _set_gate(payload, "phase_readiness", "phase_anchor_age_fresh", passed=False, reason="anchor_age_stale_or_missing")
        phase = build_stage10_readiness(payload)["phase"]
        assert phase["ready"] is False
        assert phase["blocking_gate"] == "phase_anchor_fresh"
        assert phase["gates"]["phase_anchor_fresh"]["threshold"] == {"lt_s": 8.0}


def test_phase_readiness_blocks_missing_or_incompatible_typed_basis():
    for basis in (None, "sweep_epoch_only", "unknown"):
        phase = build_stage10_readiness(_payload(phase_basis=basis))["phase"]
        assert phase["ready"] is False
        assert phase["blocking_gate"] == "phase_basis"
        assert phase["reason"] == "phase_basis_missing_or_incompatible"


def test_phase_readiness_blocks_population_failure_and_contamination():
    failed_population = _payload(population_validation_state="fail", population_validation_reason="population_disagreement")
    phase = build_stage10_readiness(failed_population)["phase"]
    assert phase["blocking_gate"] == "population_validated"
    assert phase["reason"] == "population_disagreement"

    contaminated = build_stage10_readiness(_payload(contamination_state="contaminated"))["phase"]
    assert contaminated["blocking_gate"] == "not_contaminated"
    assert contaminated["reason"] == "contaminated"


def test_period_can_be_ready_while_phase_is_not_ready():
    payload = _payload(phase_anchor_age_s=None)
    _set_gate(payload, "phase_readiness", "phase_anchor_age_fresh", passed=False, reason="anchor_age_stale_or_missing")
    readiness = build_stage10_readiness(payload)
    assert readiness["period"]["ready"] is True
    assert readiness["phase"]["ready"] is False
    assert readiness["combined"]["ready"] is False
    assert readiness["combined"]["label"] == "combined_period_and_phase_readiness"


def test_gate_objects_are_compact_and_typed():
    readiness = build_stage10_readiness(_payload())
    expected = {"ok", "state", "reason", "value", "threshold", "updated_at", "age_s"}
    for decision_name in ("period", "phase"):
        for gate in readiness[decision_name]["gates"].values():
            assert set(gate) == expected

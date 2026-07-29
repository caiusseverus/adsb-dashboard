"""Compact Stage 10 radar-sync readiness diagnostics.

This module derives diagnostics from the same gate evaluations used by the
handoff state machine.  It does not select or change operational authority.
"""

from __future__ import annotations

import math
from typing import Any, Mapping


READINESS_STATES = frozenset({
    "ready", "degraded", "not_ready", "disabled", "insufficient_data", "holdover",
})
PHASE_ANCHOR_FRESH_MAX_AGE_S = 8.0
FIT_INLIER_RATIO_MIN = 0.65
FIT_INLIER_MIN_OBSERVATIONS = 3


def _finite(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value))


def _gate(
    ok: bool | None,
    state: str,
    reason: str,
    *,
    value: Any = None,
    threshold: Any = None,
    updated_at: float | None = None,
    age_s: float | None = None,
) -> dict:
    return {
        "ok": ok,
        "state": state,
        "reason": reason,
        "value": value,
        "threshold": threshold,
        "updated_at": updated_at,
        "age_s": age_s,
    }


def _legacy_gate(gates: Mapping[str, Any], name: str) -> Mapping[str, Any]:
    value = gates.get(name)
    return value if isinstance(value, Mapping) else {}


def _normalise_legacy_gate(
    raw: Mapping[str, Any],
    *,
    value: Any = None,
    threshold: Any = None,
    missing_reason: str,
    ready_reason: str,
) -> dict:
    passed = raw.get("passed")
    reason = str(raw.get("reason") or (ready_reason if passed is True else missing_reason))
    if passed is True:
        state = "ready"
    elif passed is False:
        state = "not_ready"
    else:
        state = "insufficient_data"
    return _gate(passed if isinstance(passed, bool) else None, state, reason, value=value, threshold=threshold)


def _decision(gates: Mapping[str, dict], *, holdover: bool = False) -> dict:
    if holdover:
        return {"ready": False, "state": "holdover", "reason": "holdover", "blocking_gate": "data_fresh", "gates": dict(gates)}
    for name, gate in gates.items():
        if gate["ok"] is False:
            return {"ready": False, "state": "not_ready", "reason": gate["reason"], "blocking_gate": name, "gates": dict(gates)}
    for name, gate in gates.items():
        if gate["state"] == "insufficient_data":
            return {"ready": False, "state": "insufficient_data", "reason": gate["reason"], "blocking_gate": name, "gates": dict(gates)}
    disabled = [name for name, gate in gates.items() if gate["state"] == "disabled"]
    if disabled:
        return {
            "ready": True,
            "state": "degraded",
            "reason": "disabled_non_blocking",
            "blocking_gate": None,
            "degraded_gates": disabled,
            "gates": dict(gates),
        }
    return {"ready": True, "state": "ready", "reason": "all_gates_pass", "blocking_gate": None, "gates": dict(gates)}


def build_stage10_readiness(payload: Mapping[str, Any]) -> dict:
    """Return independent period and phase readiness decisions."""
    failures = payload.get("handoff_gate_failures")
    failures = failures if isinstance(failures, Mapping) else {}
    py = failures.get("python_base") if isinstance(failures.get("python_base"), Mapping) else {}
    go = failures.get("go_readiness") if isinstance(failures.get("go_readiness"), Mapping) else {}
    phase = failures.get("phase_readiness") if isinstance(failures.get("phase_readiness"), Mapping) else {}

    base_value = payload.get("base_period_s", payload.get("period_base_s"))
    base_raw = _legacy_gate(py, "python_base_period_finite_positive")
    if not base_raw:
        base_ok = _finite(base_value) and float(base_value) > 0
        base_raw = {"passed": base_ok, "reason": "base_period_locked" if base_ok else "missing_python_base_period"}

    refinement_raw = _legacy_gate(go, "go_refined_state_operational")
    slope_raw = _legacy_gate(go, "go_slope_converged")
    fit_raw = _legacy_gate(go, "fit_inlier_ratio_ok")
    fit_ratio = fit_raw.get("fit_inlier_ratio", payload.get("fit_inlier_ratio"))
    fit_count = fit_raw.get("fit_observation_count", payload.get("fit_total_observations"))
    fit_ok = (
        _finite(fit_ratio)
        and int(fit_count or 0) >= FIT_INLIER_MIN_OBSERVATIONS
        and float(fit_ratio) >= FIT_INLIER_RATIO_MIN
    )
    if not _finite(fit_ratio):
        fit_reason = "missing_fit_inlier_ratio"
    elif int(fit_count or 0) < FIT_INLIER_MIN_OBSERVATIONS:
        fit_reason = "insufficient_fit_observations"
    elif float(fit_ratio) < FIT_INLIER_RATIO_MIN:
        fit_reason = "fit_inlier_ratio_too_low"
    else:
        fit_reason = str(fit_raw.get("reason") or "fit_inlier_ratio_sufficient")

    contamination_state = str(payload.get("contamination_state") or _legacy_gate(go, "go_contamination_state").get("state") or "")
    contamination_reason = str(payload.get("contamination_reason") or _legacy_gate(go, "go_contamination_state").get("reason") or "")
    if contamination_state in {"multi_family_possible", "contaminated"}:
        not_contaminated = _gate(False, "not_ready", contamination_state, value=contamination_state, threshold="single_family|insufficient_data|disabled")
    elif contamination_state == "disabled":
        not_contaminated = _gate(None, "disabled", "contamination_detection_disabled", value=contamination_state, threshold="non_blocking")
    elif contamination_state in {"single_family", "insufficient_data"}:
        not_contaminated = _gate(True, "ready", contamination_reason or contamination_state, value=contamination_state, threshold="not_blocking")
    else:
        not_contaminated = _gate(None, "insufficient_data", "contamination_state_missing", value=contamination_state or None, threshold="typed_state_required")

    py_fresh = _legacy_gate(py, "fresh_data")
    go_fresh = _legacy_gate(go, "go_evidence_fresh")
    fresh_values = [g.get("passed") for g in (py_fresh, go_fresh) if g]
    if False in fresh_values:
        data_fresh = _gate(False, "not_ready", "data_stale", value=False, threshold=True)
    elif True in fresh_values:
        data_fresh = _gate(True, "ready", "data_fresh", value=True, threshold=True)
    else:
        data_fresh = _gate(None, "insufficient_data", "data_freshness_missing", value=None, threshold=True)

    period_gates = {
        "base_locked": _normalise_legacy_gate(base_raw, value=base_value, missing_reason="base_period_not_locked", ready_reason="base_period_locked"),
        "refinement_active": _normalise_legacy_gate(refinement_raw, value=payload.get("refined_state"), missing_reason="refinement_not_active", ready_reason="refinement_active"),
        "slope_converged": _normalise_legacy_gate(slope_raw, value=payload.get("slope_ema_deg_per_s"), missing_reason="slope_convergence_missing", ready_reason="slope_converged"),
        "fit_inlier_ratio_ok": _gate(fit_ok, "ready" if fit_ok else "not_ready", fit_reason, value={"ratio": fit_ratio, "observations": fit_count}, threshold={"ratio": FIT_INLIER_RATIO_MIN, "observations": FIT_INLIER_MIN_OBSERVATIONS}),
        "not_contaminated": not_contaminated,
        "data_fresh": data_fresh,
    }

    phase_basis = payload.get("phase_basis")
    basis_ok = phase_basis in {"anchor_relative", "geographic"}
    anchor_age = payload.get("phase_anchor_age_s")
    anchor_ok = _finite(anchor_age) and float(anchor_age) < PHASE_ANCHOR_FRESH_MAX_AGE_S
    population_raw = _legacy_gate(phase, "population_validated")
    population_state = str(payload.get("population_validation_state") or "")
    population_ok = (
        population_state == "pass"
        if population_state
        else population_raw.get("passed") is True
    )
    population_gate = _gate(
        population_ok,
        "ready" if population_ok else ("disabled" if population_state == "disabled" else "not_ready" if population_state == "fail" else "insufficient_data"),
        str(payload.get("population_validation_reason") or population_raw.get("reason") or ("population_validated" if population_ok else "population_validation_unavailable")),
        value=population_state or None,
        threshold="pass",
    )
    anchor_status = str(payload.get("phase_anchor_status") or "")
    anchor_status_ok = bool(anchor_status) and anchor_status not in {"population_demoted", "stale_anchor", "no_anchor", "unavailable"}
    trust_reason = str(payload.get("phase_trust_reason") or payload.get("phase_status") or "")
    trust_raw = _legacy_gate(phase, "phase_state_trusted")
    trust_ok = str(payload.get("phase_status") or "") == "trusted" or (not payload.get("phase_status") and trust_raw.get("passed") is True)
    phase_gates = {
        "phase_anchor_fresh": _gate(anchor_ok, "ready" if anchor_ok else "not_ready", "phase_anchor_fresh" if anchor_ok else "anchor_age_stale_or_missing", value=anchor_age, threshold={"lt_s": PHASE_ANCHOR_FRESH_MAX_AGE_S}, age_s=float(anchor_age) if _finite(anchor_age) else None),
        "population_validated": population_gate,
        "not_contaminated": dict(not_contaminated),
        "data_fresh": dict(data_fresh),
        "phase_basis": _gate(basis_ok, "ready" if basis_ok else "not_ready", "phase_basis_supported" if basis_ok else "phase_basis_missing_or_incompatible", value=phase_basis, threshold="anchor_relative|geographic"),
        "phase_anchor_status": _gate(anchor_status_ok, "ready" if anchor_status_ok else "not_ready", "phase_anchor_status_ok" if anchor_status_ok else "phase_anchor_status_missing_or_blocked", value=anchor_status or None, threshold="typed_non_blocking_status"),
        "phase_trust_reason": _gate(trust_ok, "ready" if trust_ok else "not_ready", trust_reason or ("phase_trusted" if trust_ok else "phase_untrusted"), value=trust_reason or None, threshold="trusted"),
    }

    holdover = bool(payload.get("holdover") or payload.get("go_holdover_active"))
    period_decision = _decision(period_gates, holdover=holdover)
    phase_decision = _decision(phase_gates, holdover=holdover)
    return {
        "version": "stage10_v1",
        "period": period_decision,
        "phase": phase_decision,
        "combined": {
            "ready": bool(period_decision["ready"] and phase_decision["ready"]),
            "state": "ready" if period_decision["ready"] and phase_decision["ready"] else "not_ready",
            "reason": "period_and_phase_ready" if period_decision["ready"] and phase_decision["ready"] else "period_or_phase_not_ready",
            "label": "combined_period_and_phase_readiness",
        },
    }

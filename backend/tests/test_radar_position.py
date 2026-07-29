from types import SimpleNamespace
import time

from radar.radar_position import (
    RadarPosition,
    RadarPositionResolver,
    get_authoritative_radar_position,
    get_radar_position_candidates,
    resolve_radar_position,
)


def _model(**overrides):
    values = {
        "resolution_mode": "auto",
        "manual_lat": None,
        "manual_lon": None,
        "manual_note": None,
        "manual_updated_ts": None,
        "ci_lat": None,
        "ci_lon": None,
        "ci_cep_m": None,
        "ci_source": None,
        "ci_n_pairs": 0,
        "ci_last_updated": None,
        "ci_valid": False,
        "ci_quality": None,
        "ci_provenance": {},
        "ci_config_epoch": None,
        "ci_retired_config_epoch": None,
        "ci_solve_epoch": 0,
        "fm_lat": None,
        "fm_lon": None,
        "fm_cep_m": None,
        "fm_source": None,
        "fm_n_observations": 0,
        "lat": None,
        "lon": None,
        "cep_m": None,
        "n_pairs": 0,
        "last_updated": 0.0,
        "multi_radar_flag": False,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def test_resolver_returns_typed_manual_authority_and_metadata():
    model = _model(
        resolution_mode="locked_position",
        manual_lat=51.5,
        manual_lon=-0.1,
        manual_note="surveyed",
        manual_updated_ts=1234.0,
        fm_lat=52.0,
        fm_lon=-1.0,
        fm_cep_m=100.0,
    )

    result = resolve_radar_position(model)

    assert isinstance(result, RadarPosition)
    assert result.source == "manual"
    assert result.valid is True
    assert result.quality == "operator_locked"
    assert result.updated_at == 1234.0
    assert result.provenance["note"] == "surveyed"


def test_resolver_ranks_canonical_automatic_candidates_and_excludes_multi_tdoa():
    updated_at = time.time()
    model = _model(
        ci_lat=51.1,
        ci_lon=-0.1,
        ci_cep_m=900.0,
        ci_source="cluster",
        ci_n_pairs=8,
        ci_last_updated=updated_at,
        ci_valid=True,
        ci_quality="accepted",
        ci_config_epoch=7,
        ci_solve_epoch=2,
        fm_lat=51.2,
        fm_lon=-0.2,
        fm_cep_m=900.0,
        fm_source="go_frame_accumulation",
        fm_n_observations=12,
        fm_updated_ts=updated_at,
        fm_valid=True,
        fm_quality="accepted",
        fm_config_epoch=7,
        fm_solve_epoch=3,
        position_config_epoch=7,
        lat=51.3,
        lon=-0.3,
        cep_m=100.0,
        multi_radar_flag=True,
        last_updated=1300.0,
    )

    candidates = get_radar_position_candidates(model)
    result = resolve_radar_position(model)

    assert [candidate.source for candidate in candidates] == [
        "coincident_illumination",
        "fm",
    ]
    assert result.source == "coincident_illumination"
    payload = result.to_payload()
    assert payload["source"] == "coincident_illumination"
    assert payload["authority_eligible"] is True
    assert payload["updated_at"] == updated_at
    assert payload["config_epoch"] == 7
    assert payload["provenance"]["n_pairs"] == 8


def test_ci_authority_fails_closed_for_stale_missing_or_wrong_epoch_metadata():
    resolver = RadarPositionResolver(
        ci_max_age_s=120.0,
        future_clock_skew_s=5.0,
        now_fn=lambda: 1000.0,
    )
    base = {
        "ci_lat": 51.0,
        "ci_lon": -0.1,
        "ci_cep_m": 500.0,
        "ci_source": "coincident_intersection",
        "ci_last_updated": 880.0,
        "ci_valid": True,
        "ci_quality": "accepted",
        "ci_config_epoch": 7,
        "ci_solve_epoch": 3,
        "position_config_epoch": 7,
    }

    assert resolver.resolve(_model(**base)).source == "coincident_illumination"
    for overrides, reason in (
        ({"ci_last_updated": 879.999}, "stale"),
        ({"ci_last_updated": None}, "missing_updated_at"),
        ({"ci_config_epoch": None}, "config_epoch_mismatch"),
        ({"ci_config_epoch": 6}, "config_epoch_mismatch"),
        ({"ci_retired_config_epoch": 7}, "config_epoch_mismatch"),
        ({"ci_valid": False}, "solver_invalid"),
        ({"ci_quality": "legacy_unverified"}, "quality_ineligible"),
        ({"ci_last_updated": 1005.001}, "future_updated_at"),
        ({"ci_solve_epoch": 0}, "missing_solve_epoch"),
    ):
        candidate = resolver.candidates(_model(**(base | overrides)))[0]
        assert candidate.valid is False
        assert candidate.provenance["ineligible_reason"] == reason
        assert resolver.resolve(_model(**(base | overrides))).source == "none"


def test_disabled_tdoa_coordinates_remain_diagnostic_only():
    model = _model(
        lat=51.3,
        lon=-0.3,
        cep_m=100.0,
        n_pairs=20,
        last_updated=1000.0,
    )

    candidate = get_radar_position_candidates(model)[0]

    assert candidate.source == "tdoa"
    assert candidate.valid is False
    assert candidate.quality == "solver_disabled"
    assert candidate.provenance["ineligible_reason"] == "solver_disabled"
    assert resolve_radar_position(model).source == "none"


def test_resolver_fails_closed_for_unresolvable_and_invalid_coordinates():
    unresolvable = get_authoritative_radar_position(_model(
        resolution_mode="locked_unresolvable",
        fm_lat=51.0,
        fm_lon=-0.1,
        fm_cep_m=500.0,
    ))
    invalid = get_authoritative_radar_position(_model(
        fm_lat=95.0,
        fm_lon=-0.1,
        fm_cep_m=500.0,
    ))

    for payload in (unresolvable, invalid):
        assert payload["source"] == "none"
        assert payload["valid"] is False
        assert payload["authority_eligible"] is False
        assert payload["lat"] is None
        assert payload["lon"] is None


def test_fm_authority_requires_current_valid_fresh_metadata():
    resolver = RadarPositionResolver(
        fm_max_age_s=120.0,
        future_clock_skew_s=5.0,
        now_fn=lambda: 1000.0,
    )
    valid = _model(
        fm_lat=51.0,
        fm_lon=-0.1,
        fm_cep_m=500.0,
        fm_source="go_frame_accumulation",
        fm_updated_ts=880.0,
        fm_valid=True,
        fm_quality="accepted",
        fm_provenance={"engine": "go_radar_core"},
        fm_config_epoch=7,
        fm_solve_epoch=3,
        position_config_epoch=7,
    )

    result = resolver.resolve(valid)

    assert result.source == "fm"
    assert result.updated_at == 880.0
    assert result.config_epoch == 7
    assert result.provenance["solve_epoch"] == 3


def test_fm_authority_fails_closed_for_stale_missing_or_wrong_epoch_metadata():
    resolver = RadarPositionResolver(
        fm_max_age_s=120.0,
        future_clock_skew_s=5.0,
        now_fn=lambda: 1000.0,
    )
    base = {
        "fm_lat": 51.0,
        "fm_lon": -0.1,
        "fm_cep_m": 500.0,
        "fm_source": "go_frame_accumulation",
        "fm_updated_ts": 879.999,
        "fm_valid": True,
        "fm_quality": "accepted",
        "fm_config_epoch": 7,
        "fm_solve_epoch": 3,
        "position_config_epoch": 7,
    }

    for overrides, reason in (
        ({}, "stale"),
        ({"fm_updated_ts": None}, "missing_updated_at"),
        ({"fm_updated_ts": 880.0, "fm_config_epoch": None}, "config_epoch_mismatch"),
        ({"fm_updated_ts": 880.0, "fm_config_epoch": 6}, "config_epoch_mismatch"),
        ({"fm_updated_ts": 880.0, "fm_valid": False}, "solver_invalid"),
        ({"fm_updated_ts": 880.0, "fm_quality": "legacy_unverified"}, "quality_ineligible"),
        ({"fm_updated_ts": 1005.001}, "future_updated_at"),
        ({"fm_updated_ts": 880.0, "fm_solve_epoch": 0}, "missing_solve_epoch"),
    ):
        candidate = resolver.candidates(_model(**(base | overrides)))[0]
        assert candidate.valid is False
        assert candidate.provenance["ineligible_reason"] == reason
        assert resolver.resolve(_model(**(base | overrides))).source == "none"

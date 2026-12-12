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
        "fm_lat": None,
        "fm_lon": None,
        "fm_cep_m": None,
        "fm_source": None,
        "fm_n_observations": 0,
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


def test_a_leftover_coincident_fix_is_ignored():
    # Older databases still hold ci_* values; only the frame solver's site is a candidate.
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
        last_updated=1300.0,
    )

    candidates = get_radar_position_candidates(model)
    result = resolve_radar_position(model)

    assert [candidate.source for candidate in candidates] == ["fm"]
    assert result.source == "fm"
    payload = result.to_payload()
    assert payload["lat"] == 51.2
    assert payload["authority_eligible"] is True
    assert payload["updated_at"] == updated_at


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


def test_the_radar_list_place_comes_before_the_code_pin_and_the_frame_solver():
    places = {14: {"lat": 49.36, "lon": 1.17, "period_s": 4.023, "track_id": 55, "source": "fits"}}
    resolver = RadarPositionResolver()
    resolver.radar_place = places.get
    pinned = dict(resolution_mode="locked_position", manual_lat=51.0, manual_lon=0.5, fm_lat=52.0, fm_lon=1.0)

    result = resolver.resolve(_model(iid=14, **pinned))
    assert (result.source, result.lat, result.lon, result.quality, result.valid) == ("radar", 49.36, 1.17, "fits", True)
    assert result.to_payload()["track_id"] == 55 and result.to_payload()["place"] == "fits"

    assert resolver.resolve(_model(iid=15, **pinned)).source == "manual", "no listed radar: the code's pin"
    unresolvable = resolver.resolve(_model(iid=14, resolution_mode="locked_unresolvable"))
    assert unresolvable.source == "none"


def test_without_a_radar_list_the_resolver_is_unchanged():
    resolver = RadarPositionResolver()
    model = _model(iid=14, resolution_mode="locked_position", manual_lat=51.0, manual_lon=0.5)
    assert resolver.resolve(model).source == "manual"
    resolver.radar_place = lambda iid: {"lat": None, "lon": None}
    assert resolver.resolve(model).source == "manual", "a place without coordinates is ignored"


def test_a_code_pin_beats_the_frame_solver_even_unlocked():
    updated_at = time.time()
    solved = dict(
        fm_lat=51.2, fm_lon=-0.2, fm_cep_m=900.0, fm_source="go_frame_accumulation", fm_updated_ts=updated_at,
        fm_valid=True, fm_quality="accepted", fm_config_epoch=7, fm_solve_epoch=3, position_config_epoch=7,
    )
    resolver = RadarPositionResolver()
    assert resolver.resolve(_model(**solved)).source == "fm", "no pin: the frame solver"
    result = resolver.resolve(_model(resolution_mode="auto", manual_lat=51.0, manual_lon=0.5, **solved))
    assert (result.source, result.lat, result.quality) == ("manual", 51.0, "pin")

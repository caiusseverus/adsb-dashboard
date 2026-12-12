from types import SimpleNamespace
import time

from radar.radar_position import (
    RadarPosition,
    RadarPositionResolver,
    get_authoritative_radar_position,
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


def test_the_radar_list_place_comes_before_the_code_pin():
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


def test_a_saved_frame_solver_site_is_not_a_position():
    # The frame solver is retired; databases still hold its last sites.
    solved = dict(
        fm_lat=51.2, fm_lon=-0.2, fm_cep_m=900.0, fm_source="go_frame_accumulation", fm_updated_ts=time.time(),
        fm_valid=True, fm_quality="accepted", fm_config_epoch=7, fm_solve_epoch=3, position_config_epoch=7,
    )
    resolver = RadarPositionResolver()
    assert resolver.resolve(_model(**solved)).source == "none"
    result = resolver.resolve(_model(resolution_mode="auto", manual_lat=51.0, manual_lon=0.5, **solved))
    assert (result.source, result.lat, result.quality) == ("manual", 51.0, "pin")

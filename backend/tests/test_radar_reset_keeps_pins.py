"""A reset clears what the system learned, never what the operator entered."""

import pytest

import config
import db as db_module
from radar import api as radar_api
from radar.models import RadarIID
from radar.sweep import RadarState

OPERATOR_FIELDS = (
    "resolution_mode", "manual_lat", "manual_lon", "manual_note", "manual_updated_ts",
    "unresolvable_reason", "unresolvable_updated_ts",
)


def _learned(iid, **operator):
    return RadarIID(
        iid=iid, status="SINGLE_RADAR", period_s=4.0, verified_period_s=4.0, rpm=15.0,
        primary_support_count=8, fm_lat=50.0, fm_lon=1.0, fm_cep_m=100.0, fm_source="go",
        fm_updated_ts=5.0, fm_valid=True, fm_config_epoch=9, last_updated=5.0, **operator,
    )


MODELS = {
    1: dict(manual_lat=52.4, manual_lon=0.5, manual_note="Pinned", manual_updated_ts=3.0),
    2: dict(resolution_mode="locked_position", manual_lat=0.0, manual_lon=0.0, manual_updated_ts=3.0),
    3: dict(resolution_mode="locked_unresolvable", unresolvable_reason="Ship", unresolvable_updated_ts=3.0),
    4: {},
}


@pytest.fixture
def radar(tmp_path, monkeypatch):
    """The real state, database and routes, on a scratch database."""
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "radar.db")
    stats_db = db_module.StatsDB()
    state = RadarState()
    state._models = {iid: _learned(iid, **operator) for iid, operator in MODELS.items()}
    stats_db.upsert_radar_iids(list(state._models.values()))
    monkeypatch.setattr(db_module, "stats_db", stats_db)
    monkeypatch.setattr(radar_api, "_state", state)
    return state, stats_db


def _reloaded(stats_db):
    state = RadarState()
    state.load_from_db(stats_db.load_radar_iids())
    return state._models


def _assert_only_operator_entries_left(model, iid):
    expected = RadarIID(iid=iid, **MODELS[iid])
    assert {f: getattr(model, f) for f in OPERATOR_FIELDS} == {f: getattr(expected, f) for f in OPERATOR_FIELDS}
    assert model.period_s is None and model.verified_period_s is None
    assert model.fm_lat is None and model.fm_valid is False and model.fm_config_epoch is None
    assert model.status == "UNKNOWN" and model.primary_support_count == 0


# The reset routes and their buttons were removed (2026-12-14); the state and database resets they
# called remain until the clean-up, so they are checked here directly, as the routes called them.
@pytest.mark.parametrize("iid", [1, 2, 3])
def test_resetting_one_iid_keeps_its_operator_entries(radar, iid):
    state, stats_db = radar
    assert state.reset_iid(iid) is True
    stats_db.delete_radar_iid_learning(iid)
    _assert_only_operator_entries_left(state._models[iid], iid)
    reloaded = _reloaded(stats_db)
    _assert_only_operator_entries_left(reloaded[iid], iid)
    assert reloaded[4].period_s == 4.0


def test_resetting_an_iid_without_operator_entries_removes_it(radar):
    state, stats_db = radar
    state.reset_iid(4)
    stats_db.delete_radar_iid_learning(4)
    assert 4 not in state._models
    assert sorted(_reloaded(stats_db)) == [1, 2, 3]


def test_resetting_everything_keeps_operator_entries(radar):
    state, stats_db = radar
    state.reset_all()
    stats_db.clear_radar_learning()
    for models in (state._models, _reloaded(stats_db)):
        assert sorted(models) == [1, 2, 3]
        for iid, model in models.items():
            _assert_only_operator_entries_left(model, iid)


@pytest.mark.parametrize("endpoint", ["reset_iid_rotation", "reset_all_radar_learning"])
def test_the_reset_routes_are_gone(endpoint):
    assert not hasattr(radar_api, endpoint)


@pytest.mark.parametrize("iid", [1, 2])
def test_clearing_a_codes_pin_leaves_learning_alone(radar, iid):
    """A code's pin is cleared when its radar's pin is; nothing learned goes with it."""
    state, _ = radar
    ok, model = state.clear_manual_position(iid)
    assert ok is True
    assert (model.manual_lat, model.manual_lon, model.manual_note, model.manual_updated_ts) == (None,) * 4
    assert model.resolution_mode == "auto"
    assert model.period_s == 4.0 and model.fm_lat == 50.0


def test_clearing_a_codes_pin_keeps_an_unresolvable_mark(radar):
    state, _ = radar
    state._models[3].manual_lat, state._models[3].manual_lon = 51.0, 1.0
    state.clear_manual_position(3)
    assert state._models[3].manual_lat is None
    assert state._models[3].resolution_mode == "locked_unresolvable"


@pytest.mark.parametrize("iid", [4, 99])
def test_clearing_a_missing_pin_changes_nothing(radar, iid):
    state, _ = radar
    ok, _ = state.clear_manual_position(iid)
    assert ok is False


@pytest.mark.parametrize("endpoint", ["set_iid_manual_position", "clear_iid_manual_position", "lock_iid_position"])
def test_a_code_can_no_longer_be_pinned_or_locked_directly(endpoint):
    assert not hasattr(radar_api, endpoint)  # pins belong to radars: PUT /api/radar/tracks/{id}/pin

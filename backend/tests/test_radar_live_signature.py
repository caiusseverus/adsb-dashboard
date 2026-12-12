"""The live socket sends only when _radar_live_signature changes, so every
slow-changing field the payload carries must move the signature."""
from radar import api as radar_api
from radar.models import RadarIID
from radar.sweep import RadarState


def _state():
    state = RadarState()
    state._models[23] = RadarIID(iid=23, status="SINGLE_RADAR", period_s=4.0)
    return state


def test_operator_fields_and_status_change_the_signature():
    for change in (
        lambda m: setattr(m, "manual_lat", 51.5),
        lambda m: setattr(m, "manual_lon", -1.2),
        lambda m: setattr(m, "manual_note", "seen on imagery"),
        lambda m: setattr(m, "unresolvable_reason", "too far"),
        lambda m: setattr(m, "status", "MULTI_RADAR"),
    ):
        state = _state()
        before = radar_api._radar_live_signature(state)
        change(state._models[23])
        assert radar_api._radar_live_signature(state) != before


def test_the_operational_period_changes_the_signature():
    state = _state()
    state._go_operational_contract_by_iid[23] = {"operational_period_s": 4.0, "base_period_s": 4.0}
    before = radar_api._radar_live_signature(state)
    state._go_operational_contract_by_iid[23] = {"operational_period_s": 4.01, "base_period_s": 4.0}
    assert radar_api._radar_live_signature(state) != before

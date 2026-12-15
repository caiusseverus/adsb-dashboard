import asyncio
import os
import sys
from types import SimpleNamespace


sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from radar import api as radar_api

# Until 15 Dec 2026 this file also tested the code-level sync (radar/sweep.py and the modules only it
# used), removed in stage 4b-4d:
# test_geographic_phase_calibration_persistence_reload_and_context_mismatch,
# test_geographic_phase_calibration_not_safe_in_holdover_or_non_operational,
# test_geographic_phase_calibration_stale_demotes.


# Until 15 Dec 2026 test_get_iids_reports_per_iid_last_seen_from_event_times covered GET /iids, the
# per-code list from the code-level model; the endpoint went with the model (stage 4b-4d).


def test_mark_unresolvable_writes_only_the_mark_and_can_clear():
    """Until 15 Dec 2026 a code also had a displayed place, hidden while marked (``display_source``
    "none"); a code no longer has a place. The mark is written column by column."""
    from radar.code_models import CodeModels

    state = CodeModels()
    state.load([{"iid": 45, "resolution_mode": "auto", "period_s": 4.8}])
    writes = []

    class FakeStatsDB:
        def set_radar_iid_unresolvable(self, iid, reason, updated_ts):
            writes.append((iid, reason, updated_ts is not None))

    prior_state = radar_api._state
    prior_db_module = sys.modules.get("db")
    radar_api._state = state
    sys.modules["db"] = SimpleNamespace(stats_db=FakeStatsDB())
    try:
        marked = asyncio.run(
            radar_api.mark_iid_unresolvable(
                45,
                radar_api.UnresolvablePayload(reason="Insufficient coherent pulse family"),
            )
        )
        cleared = asyncio.run(radar_api.clear_iid_unresolvable(45))
        unseen = asyncio.run(radar_api.clear_iid_unresolvable(46))
    finally:
        radar_api._state = prior_state
        if prior_db_module is not None:
            sys.modules["db"] = prior_db_module
        else:
            del sys.modules["db"]

    assert marked["updated"] is True and marked["persisted"] is True
    assert marked["resolution_mode"] == "locked_unresolvable"
    assert marked["unresolvable_reason"] == "Insufficient coherent pulse family"
    assert "display_source" not in marked
    assert cleared["updated"] is True and cleared["persisted"] is True
    assert cleared["resolution_mode"] == "auto"
    assert unseen["updated"] is False
    assert writes == [(45, "Insufficient coherent pulse family", True), (45, None, False)]

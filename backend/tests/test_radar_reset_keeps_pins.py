"""A reset clears what the system learned, never what the operator entered."""

import pytest

from radar import api as radar_api

# Until 15 Dec 2026 this file also tested the code-level sync (radar/sweep.py and the modules only it
# used), removed in stage 4b-4d: test_resetting_one_iid_keeps_its_operator_entries,
# test_resetting_an_iid_without_operator_entries_removes_it,
# test_resetting_everything_keeps_operator_entries, test_clearing_a_codes_pin_leaves_learning_alone,
# test_clearing_a_codes_pin_keeps_an_unresolvable_mark, test_clearing_a_missing_pin_changes_nothing.

# The reset routes and their buttons were removed (2026-12-14). The resets they called on the
# code-level state went with it in stage 4b-4d; StatsDB's are still checked in test_db.py.


@pytest.mark.parametrize("endpoint", ["reset_iid_rotation", "reset_all_radar_learning"])
def test_the_reset_routes_are_gone(endpoint):
    assert not hasattr(radar_api, endpoint)


@pytest.mark.parametrize("endpoint", ["set_iid_manual_position", "clear_iid_manual_position", "lock_iid_position"])
def test_a_code_can_no_longer_be_pinned_or_locked_directly(endpoint):
    assert not hasattr(radar_api, endpoint)  # pins belong to radars: PUT /api/radar/tracks/{id}/pin

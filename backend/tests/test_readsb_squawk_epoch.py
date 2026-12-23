"""Squawk transitions observed through the readsb aircraft.json ingestion path."""
import pytest

import aircraft_state


@pytest.fixture
def feed(monkeypatch):
    wall = [1000.0]
    monkeypatch.setattr(aircraft_state.time, "time", lambda: wall[0])
    monkeypatch.setattr(aircraft_state.config, "INGEST_MODE", "readsb")
    state = aircraft_state.AircraftState()

    def poll(at, total, code="7000", emergency=None, *, seen=0, present=True, known=True,
             receipt=None):
        wall[0] = at if receipt is None else receipt
        row = dict(hex="abcdef", messages=20, seen=seen, squawk=code)
        if emergency is not None:
            row["emergency"] = emergency
        state.update_from_json([row] if present else [], at, total, source_timestamp_known=known)
        return state.get_aircraft_live("ABCDEF")

    return state, poll


def test_current_readsb_clear_survives_backward_step_and_replay(feed):
    s, poll = feed
    poll(1000, 100)
    poll(1001, 101, "7700", "general")
    before, = s.drain_event_updates(1001)
    assert before["status"] == "active"

    # Neither stale file nor stale aircraft evidence can clear the code.
    assert poll(930, 100)["squawk"] == "7700"
    assert poll(931, 102, seen=6)["squawk"] == "7700"
    assert s.drain_event_updates(931) == []
    row = poll(932, 103)
    assert (row["squawk"], row["emergency"]) == ("7000", None)
    closed, = s.drain_event_updates(932)
    assert (closed["event_key"], closed["next_squawk"], closed["status"]) == (
        before["event_key"], "7000", "cleared")
    # No fake measured seconds; existing UTC persistence policy stays intact.
    assert closed["ts"] == closed["ts_last"] == closed["code_change_ts"] == 1001
    poll(1001, 101, "7700", "general")  # old snapshot replayed
    assert s._aircraft["ABCDEF"].squawk == "7000"
    assert s.drain_event_updates(932) == []


def test_current_readsb_emergency_opens_after_absent_on_epoch_change(feed):
    s, poll = feed
    poll(1001, 101)
    poll(931, 102, present=False)
    assert poll(932, 103, "7700", "general")["squawk"] == "7700"
    row, = s.drain_event_updates(932)
    assert (row["status"], row["ts"], row["observations"]) == ("active", 932, 1)
    assert poll(933, 104)["squawk"] == "7000"


def test_duplicate_snapshot_cannot_create_or_discard_corroboration(feed):
    s, poll = feed
    poll(1000, 100, "7700")
    poll(1001, 101, "7700")  # cached value, so the last event is still at 1000
    pending, = s.drain_event_updates(1001)
    assert pending["status"] == "pending"
    # Same snapshot identity with a different payload is not fresh evidence.
    row = poll(1001, 101, "7700", "general")
    assert row["emergency"] is None and s.drain_event_updates(1001) == []
    poll(931, 102, "7700", "general")
    active, = s.drain_event_updates(931)
    assert (active["status"], active["observations"]) == ("active", 2)


def test_unknown_timestamp_cannot_assert_cross_epoch_order(feed):
    s, poll = feed
    poll(1001, 101, "7700", "general")
    s.drain_event_updates(1001)
    assert poll(931, 102, known=False)["squawk"] == "7700"
    assert s.drain_event_updates(931) == []
    assert poll(932, 103)["squawk"] == "7000"


@pytest.mark.parametrize("new_total", [102, 4], ids=["advancing", "confirmed-restart"])
def test_clear_on_first_eligible_new_epoch(feed, new_total):
    s, poll = feed
    poll(1001, 101, "7700", "general")
    s.drain_event_updates(1001)
    if new_total == 4:
        # A single low-count file must not confirm a receiver restart.
        assert poll(930, 3)["squawk"] == "7700"
        assert s.drain_event_updates(930) == []
    assert poll(931, new_total)["squawk"] == "7000"
    closed, = s.drain_event_updates(931)
    assert closed["status"] == "cleared"


def test_same_epoch_timestamp_tie_cannot_consume_corroboration(feed):
    s, poll = feed
    poll(1001, 101, "7700")
    s.drain_event_updates(1001)
    # Different snapshot but the same wall instant in this epoch.
    assert poll(1001, 102, "7700", "general")["emergency"] is None
    assert s.drain_event_updates(1001) == []
    poll(1002, 103, "7700", "general")
    row, = s.drain_event_updates(1002)
    assert (row["status"], row["observations"]) == ("active", 2)


def test_unseen_lower_counter_at_same_wall_does_not_clear_emergency(feed):
    s, poll = feed
    poll(1000, 99)
    poll(1001, 101, "7700", "general")
    before, = s.drain_event_updates(1001)
    row = poll(1001, 100)
    assert (row["squawk"], row["emergency"]) == ("7700", "general")
    assert s.drain_event_updates(1001) == []
    assert poll(1002, 102)["squawk"] == "7000"
    closed, = s.drain_event_updates(1002)
    assert (closed["event_key"], closed["status"]) == (before["event_key"], "cleared")


def test_unseen_pre_rollback_snapshots_do_not_clear_emergency(feed):
    s, poll = feed
    poll(1001, 101, "7700", "general")
    before, = s.drain_event_updates(1001)
    poll(995, 102, "7700", "general")
    # Both were never seen. The second advances against the rejected old
    # snapshot, but neither advances against the trusted one after the step.
    for at, total in [(999, 98), (998, 100)]:
        row = poll(at, total, receipt=996)
        assert (row["squawk"], row["emergency"]) == ("7700", "general")
        assert s.drain_event_updates(996) == []
    assert poll(996, 103)["squawk"] == "7000"
    closed, = s.drain_event_updates(996)
    assert (closed["event_key"], closed["status"]) == (before["event_key"], "cleared")


def test_forward_counter_restart_still_uses_ordinary_wall_order(feed):
    s, poll = feed
    poll(1001, 101, "7700", "general")
    before, = s.drain_event_updates(1001)
    assert poll(1002, 3)["squawk"] == "7000"
    closed, = s.drain_event_updates(1002)
    assert (closed["event_key"], closed["status"]) == (before["event_key"], "cleared")


def test_restored_row_without_producer_epoch_keeps_wall_order(feed):
    s, poll = feed
    s.restore_events([dict(kind="squawk", icao="ABCDEF", event_key="old", status="active",
                           ts=1000, ts_last=1001, squawk="7700", source="readsb",
                           observations=2)], 931)
    poll(931, 102)
    assert s.drain_event_updates(931) == []
    poll(1002, 103)
    row, = s.drain_event_updates(1002)
    assert (row["event_key"], row["status"], row["next_squawk"]) == ("old", "cleared", "7000")


def test_stale_row_and_duplicate_keep_emergency_label(feed):
    _, poll = feed
    poll(1001, 101, "7700", "general")
    for row in (poll(931, 102, seen=6), poll(931, 102, code=None)):
        assert (row["squawk"], row["emergency"]) == ("7700", "general")

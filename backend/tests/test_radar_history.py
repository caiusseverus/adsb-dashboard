"""The radar change history: which differences between snapshots become events."""

import asyncio

import pytest

import config
import db as db_module
from radar import api as radar_api
from radar.history import MOVE_EVERY_S, QUIET_S, RadarHistory

T0 = 2_000_000_000.0


def row(rid, iid=1, number=1, confirmed=True, lat=52.0, lon=0.5, spread_km=0.2, last_seen=T0 - 600, pin=None):
    return {"id": rid, "iid": iid, "number": number, "confirmed": confirmed, "lat": lat, "lon": lon,
            "spread_km": spread_km, "last_seen": last_seen, "pin": pin}


def pin(lat=52.0, lon=0.5, note="Pinned", elsewhere=False, overridden=False, agrees=True):
    return {"lat": lat, "lon": lon, "note": note, "fits_elsewhere": elsewhere, "overridden": overridden, "agrees": agrees}


def kinds(events):
    return [e["kind"] for e in events]


class SavingHistory(RadarHistory):
    """As the radar loop uses it when every write succeeds: each batch is stored."""

    def observe(self, rows, now):
        events = super().observe(rows, now)
        self.saved(len(events))
        return events


def started(rows, history=None):
    history = history or SavingHistory()
    first = history.observe(rows, T0)
    return history, first


def test_the_first_snapshot_is_only_a_baseline():
    _, first = started([row(1), row(2, confirmed=False), row(3, last_seen=T0 - 2 * QUIET_S)])
    assert kinds(first) == ["restarted"]
    assert first[0]["detail"] == {"radars": 3}
    assert first[0]["radar_id"] is None


def test_nothing_changes_nothing_fires():
    history, _ = started([row(1, pin=pin())])
    assert history.observe([row(1, pin=pin())], T0 + 60) == []


def test_a_radar_is_found_once_when_confirmed():
    history, _ = started([row(1, confirmed=False, number=None)])
    events = history.observe([row(1, confirmed=True, number=2)], T0 + 60)
    assert kinds(events) == ["found"]
    assert (events[0]["radar_id"], events[0]["iid"], events[0]["number"]) == (1, 1, 2)
    assert history.observe([row(1, confirmed=True, number=2)], T0 + 120) == []


def test_a_radar_saved_after_confirming_is_found_when_it_gets_its_id():
    history, _ = started([])
    unsaved = row(None)
    assert history.observe([unsaved], T0 + 60) == [], "no id yet: it waits"
    assert kinds(history.observe([row(7)], T0 + 120)) == ["found"]


def test_a_new_tentative_radar_fires_nothing_and_its_drop_is_recorded():
    history, _ = started([])
    assert history.observe([row(4, confirmed=False, number=None)], T0 + 60) == []
    events = history.observe([], T0 + 120)
    assert kinds(events) == ["dropped"]
    assert events[0]["detail"] == {"confirmed": False}


def test_pin_set_moved_renamed_and_cleared():
    history, _ = started([row(1)])
    set_ = history.observe([row(1, pin=pin())], T0 + 60)
    assert kinds(set_) == ["pin"] and set_[0]["detail"]["old"] is None and set_[0]["detail"]["moved_km"] is None
    moved = history.observe([row(1, pin=pin(lat=52.01))], T0 + 120)
    assert abs(moved[0]["detail"]["moved_km"] - 1.11) < 0.01
    renamed = history.observe([row(1, pin=pin(lat=52.01, note="RAF Lakenheath"))], T0 + 180)
    assert renamed[0]["detail"]["moved_km"] == 0 and renamed[0]["detail"]["new"]["note"] == "RAF Lakenheath"
    cleared = history.observe([row(1)], T0 + 240)
    assert cleared[0]["detail"]["new"] is None


def test_fits_leaving_and_coming_back_to_the_pin():
    history, _ = started([row(1, pin=pin())])
    left = history.observe([row(1, lat=52.04, pin=pin(elsewhere=True))], T0 + 60)
    assert kinds(left) == ["fits_left_pin"]
    assert abs(left[0]["detail"]["distance_km"] - 4.45) < 0.01
    assert kinds(history.observe([row(1, lat=52.04, pin=pin(overridden=True))], T0 + 120)) == [], "still clear"
    assert kinds(history.observe([row(1, pin=pin())], T0 + 180)) == ["fits_back_on_pin"]


def test_moving_only_the_pin_is_a_pin_event_not_the_fits_moving():
    # Review 23.2: the fits stay put; the pin moves 6.67 km away from them.
    history, _ = started([row(1, pin=pin())])
    moved = history.observe([row(1, pin=pin(lat=52.06, elsewhere=True, agrees=False))], T0 + 60)
    assert kinds(moved) == ["pin"] and moved[0]["detail"]["fits"] == "clear"
    assert kinds(history.observe([row(1, pin=pin(lat=52.06, elsewhere=True, agrees=False))], T0 + 120)) == []
    back = history.observe([row(1, pin=pin())], T0 + 180)
    assert kinds(back) == ["pin"] and back[0]["detail"]["fits"] == "on", "moving the pin back is not the fits returning"


def test_a_widening_spread_is_not_the_fits_coming_back():
    # Review 23.2: same separation, spread 0.2 -> 4 km, so no longer clear, but still beyond the pin check.
    history, _ = started([row(1, lat=52.06, pin=pin(elsewhere=True, agrees=False))])
    wide = history.observe([row(1, lat=52.06, spread_km=4.0, pin=pin(agrees=False))], T0 + 60)
    assert kinds(wide) == []
    again = history.observe([row(1, lat=52.06, pin=pin(elsewhere=True, agrees=False))], T0 + 120)
    assert kinds(again) == [], "clear again, having never come back, is not a new departure"
    assert kinds(history.observe([row(1, pin=pin())], T0 + 180)) == ["fits_back_on_pin"]


def test_settling_on_the_pin_without_having_left_it_fires_nothing():
    history, _ = started([row(1, lat=52.06, spread_km=4.0, pin=pin(agrees=False))])
    assert kinds(history.observe([row(1, pin=pin())], T0 + 60)) == []


def test_a_failed_write_keeps_its_events_for_the_next_snapshot():
    # Review 23.3: the write fails, the next snapshot is unchanged; the event is still stored once.
    history, first = started([row(1)], history=RadarHistory())
    history.saved(len(first))
    pending = history.observe([row(1, pin=pin())], T0 + 60)
    assert kinds(pending) == ["pin"]  # write fails: saved() not called
    retried = history.observe([row(1, pin=pin())], T0 + 120)
    assert retried == pending
    history.saved(len(retried))
    assert history.observe([row(1, pin=pin())], T0 + 180) == []


def test_events_held_while_writes_fail_are_capped(monkeypatch):
    from radar import history as history_module
    monkeypatch.setattr(history_module, "UNSAVED_MAX", 3)
    history, first = started([row(1)], history=RadarHistory())
    history.saved(len(first))
    for i in range(5):
        held = history.observe([row(1, pin=pin(note=f"n{i}"))], T0 + 60 * (i + 1))
    assert len(held) == 3 and held[-1]["detail"]["new"]["note"] == "n4"


def test_setting_a_pin_away_from_the_fits_is_a_pin_event_only():
    history, _ = started([row(1)])
    assert kinds(history.observe([row(1, pin=pin(lat=52.1, elsewhere=True))], T0 + 60)) == ["pin"]


def test_the_place_moving_beyond_its_spread_at_most_every_6_hours():
    history, _ = started([row(1, spread_km=0.2)])
    later = T0 + MOVE_EVERY_S + 60
    assert history.observe([row(1, lat=52.005)], later) == [], "550 m is within max(1 km, 3 x spread)"
    events = history.observe([row(1, lat=52.02)], later + 60)
    assert kinds(events) == ["place_moved"]
    assert abs(events[0]["detail"]["moved_km"] - 2.22) < 0.01
    assert history.observe([row(1, lat=52.04)], later + 120) == [], "within 6 h of the last"
    assert kinds(history.observe([row(1, lat=52.04)], later + 60 + MOVE_EVERY_S)) == ["place_moved"]


def test_a_wide_spread_needs_a_bigger_move():
    history, _ = started([row(1, spread_km=1.0)])
    assert history.observe([row(1, lat=52.02, spread_km=1.0)], T0 + MOVE_EVERY_S + 60) == [], "2.2 km < 3 x 1 km"


def test_gone_quiet_once_then_fitting_again():
    history, _ = started([row(1, last_seen=T0 - 600)])
    quiet = history.observe([row(1, last_seen=T0 - 600)], T0 - 600 + QUIET_S + 60)
    assert kinds(quiet) == ["gone_quiet"]
    assert quiet[0]["detail"] == {"last_fit": T0 - 600}
    assert history.observe([row(1, last_seen=T0 - 600)], T0 + 2 * QUIET_S) == []
    back = history.observe([row(1, last_seen=T0 + 2 * QUIET_S)], T0 + 2 * QUIET_S + 60)
    assert kinds(back) == ["fitting_again"]
    assert back[0]["detail"]["quiet_s"] == 2 * QUIET_S + 600


def test_a_radar_already_quiet_at_start_is_not_reported_again():
    history, _ = started([row(1, last_seen=T0 - 3 * QUIET_S)])
    assert history.observe([row(1, last_seen=T0 - 3 * QUIET_S)], T0 + 60) == []
    assert kinds(history.observe([row(1, last_seen=T0 + 100)], T0 + 120)) == ["fitting_again"]


def test_tentative_radars_are_never_quiet():
    history, _ = started([row(1, confirmed=False, number=None)])
    assert history.observe([row(1, confirmed=False, number=None)], T0 + 2 * QUIET_S) == []


# --- Storage and the API -------------------------------------------------------------------

@pytest.fixture
def stats_db(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "history.db")
    instance = db_module.StatsDB()
    monkeypatch.setattr(db_module, "stats_db", instance)
    return instance


def event(ts, kind, rid=1, detail=None):
    return {"ts": ts, "radar_id": rid, "iid": 8, "number": 2, "kind": kind, "detail": detail or {}}


def test_events_are_stored_and_read_newest_first(stats_db):
    stats_db.insert_radar_events([event(T0, "found"), event(T0 + 60, "pin", detail={"old": None, "new": {"lat": 52.0, "lon": 0.5, "note": "X"}})])
    stats_db.insert_radar_events([event(T0 + 120, "gone_quiet", rid=2)])
    stats_db.insert_radar_events([])
    rows = stats_db.load_radar_events()
    assert [r["kind"] for r in rows] == ["gone_quiet", "pin", "found"]
    assert rows[1]["detail"]["new"]["note"] == "X"
    assert [r["kind"] for r in stats_db.load_radar_events(radar_id=1)] == ["pin", "found"]
    assert [r["kind"] for r in stats_db.load_radar_events(since=T0 + 60)] == ["gone_quiet", "pin"]
    assert len(stats_db.load_radar_events(limit=1)) == 1


def test_the_history_is_never_pruned(stats_db):
    stats_db.insert_radar_events([event(1_000_000.0, "found")])  # 1970: far past any retention
    stats_db.prune()
    assert len(stats_db.load_radar_events()) == 1


def test_the_events_route(stats_db):
    stats_db.insert_radar_events([event(T0, "found"), event(T0 + 60, "found", rid=3)])
    payload = asyncio.run(radar_api.get_radar_events(since=None, radar=3, limit=100))
    assert [(e["radar_id"], e["kind"], e["iid"], e["number"]) for e in payload["events"]] == [(3, "found", 8, 2)]


def test_a_real_radar_list_feeds_the_watcher():
    """The watcher reads RadarTracks.overview() rows as they are, pins included."""
    from radar.tracks import Fit, Pin, RadarTracks
    tracks = RadarTracks()
    for n in range(3):
        tracks.add(5, Fit(T0 + n, 4.8, 52.0 + n * 1e-4, 0.5, 900, None, None, 2))
    tracks.save(lambda rows, dropped: [11 for _ in rows])
    history = SavingHistory()
    history.observe(tracks.overview(), T0 + 10)
    tracks.set_pin(11, Pin(52.0, 0.5, "Somewhere"))
    events = history.observe(tracks.overview(), T0 + 70)
    assert [(e["kind"], e["radar_id"], e["number"]) for e in events] == [("pin", 11, 1)]


def test_a_merged_radar_is_recorded_as_merged_not_dropped():
    history = RadarHistory()
    rows = [row(1, iid=1, number=2), row(2, iid=1, number=4)]
    history.observe(rows, 1000.0)
    history.saved(1)
    history.merged([{"ts": 1060.0, "iid": 1, "how": "beam", "km": 4.9, "kept": 1, "kept_number": 2,
                     "gone": 2, "gone_number": 4, "gone_fits": 40}])
    events = history.observe(rows[:1], 1060.0)
    assert [(e["kind"], e["radar_id"], e["number"]) for e in events] == [("merged", 2, 4)]
    assert events[0]["detail"] == {"into": 1, "into_number": 2, "how": "beam", "km": 4.9, "fits": 40}


def test_a_code_change_is_recorded_on_the_radar_kept_and_the_other_entry_is_not_dropped():
    history = RadarHistory()
    rows = [row(1, iid=9, number=3), row(2, iid=3, number=4)]
    history.observe(rows, 1000.0)
    history.saved(1)
    history.code_changed([{"ts": 1060.0, "radar": 1, "from_iid": 9, "from_number": 3, "last_fit_before": 500.0,
                           "iid": 3, "number": 4, "first_fit": 900.0, "gone": 2, "gone_fits": 5, "km": 1.2}])
    events = history.observe([row(1, iid=3, number=4)], 1060.0)
    assert [(e["kind"], e["radar_id"], e["iid"], e["number"]) for e in events] == [("code_changed", 1, 3, 4)]
    assert events[0]["detail"] == {"from_iid": 9, "from_number": 3, "km": 1.2, "last_fit_before": 500.0,
                                   "first_fit": 900.0, "joined": 2, "fits": 5}


def test_a_code_change_takes_the_quiet_state_of_the_entry_it_joins():
    """A radar long quiet on its old code was heard on the new one: it did not start fitting again."""
    old, fresh, stale = T0 - 8 * QUIET_S, T0 - 600, T0 - 2 * QUIET_S
    change = {"ts": T0 + 60, "radar": 1, "from_iid": 9, "from_number": 3, "last_fit_before": old,
              "iid": 3, "number": 4, "first_fit": old + 3600, "gone": 2, "gone_fits": 5, "km": 1.2}
    for joined_last_seen in (fresh, stale):  # the new code's entry still fits, or has gone quiet as well
        history, _ = started([row(1, iid=9, number=3, last_seen=old), row(2, iid=3, number=4, last_seen=joined_last_seen)])
        history.code_changed([change])
        assert kinds(history.observe([row(1, iid=3, number=4, last_seen=joined_last_seen)], T0 + 60)) == ["code_changed"]

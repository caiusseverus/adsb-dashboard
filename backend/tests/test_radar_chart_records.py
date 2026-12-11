"""Chart records are only made for radars somebody is looking at.

They cost most of the time spent on an event and several hundred MB, but
nothing except the chart may depend on them.
"""

from collections import Counter

import pytest

import radar.sweep as sweep_module
from radar.models import RadarIID
from radar.sweep import LiveSyncState, RadarState

IID = 7
OTHER = 9
TICKS_PER_US = sweep_module.BEAST_TICKS_PER_US


@pytest.fixture
def clock(monkeypatch):
    now = [1_000.0]
    monkeypatch.setattr(sweep_module.time, "time", lambda: now[0])
    monkeypatch.setattr(sweep_module.time, "monotonic", lambda: now[0])
    return now


@pytest.fixture
def state(clock):
    state = RadarState(receiver_lat=51.0, receiver_lon=0.0)
    for iid in (IID, OTHER):
        state._models[iid] = RadarIID(
            iid=iid, status="SINGLE_RADAR", period_s=4.0,
            resolution_mode="locked_position", manual_lat=51.9, manual_lon=0.0,
        )
        state._live_sync_states[iid] = LiveSyncState(
            iid=iid, period_s=4.0, period_base_s=4.0, phase_epoch_us=0.0, phase_offset_deg=135.0,
            sync_quality=1.0, sync_jitter_deg=2.0, last_sync_update_ts=clock[0],
            source="go_frame_sync", usable=True,
        )
    return state


def _traffic(state, clock, n=1, iid=IID, icao="ABC123"):
    """One DF11 reply and one burst per second, as the decoder and worker send them."""
    for _ in range(n):
        clock[0] += 1.0
        us = (clock[0] - 1_000.0) * 1e6
        state._adsb_tracker.update(icao, 51.45, 0.72, ts=clock[0])
        state.on_df11_batch([(int(us * TICKS_PER_US), iid, icao, -15.0)])
        state.update_go_burst_fired({
            "i": iid, "c": int(icao, 16), "cu": us, "n": 5, "s": -10.0,
            "la": 51.45, "lo": 0.72, "pa": 0.5, "fe": "eligible",
        })


def _records(state, iid=IID):
    return (
        list(state._live_burst_residual_events.get(iid) or []),
        list(state._live_df11_recorded_residual_events.get(iid) or []),
    )


def _ids(rows):
    return [row["event_id"] for row in rows]


def test_nothing_is_built_for_a_radar_nobody_is_viewing(state, clock, monkeypatch):
    def fail(*_a, **_kw):
        pytest.fail("built a chart record for an unviewed radar")

    monkeypatch.setattr(state, "_build_recorded_residual_event", fail)
    monkeypatch.setattr(state, "get_live_sync_state_payload", fail)
    _traffic(state, clock, 3)
    assert _records(state) == ([], [])
    # What the rest of the system uses is still kept.
    assert len(state._go_evidence_events) == 3
    assert len(state._live_aligned_burst_obs[IID]) == 3
    assert len(state._df11_residual_events_by_iid[IID]) == 3


def test_opening_a_chart_shows_recent_points_marked_as_recomputed(state, clock):
    _traffic(state, clock, 5)
    chart = state.get_chart_history(IID, window_s=300.0)
    for rows in (chart["recorded_observations"], chart["recorded_df11_residual_observations"]):
        assert len(rows) == 5
        assert all(row["recomputed"] is True for row in rows)
        assert all(abs(row["residual_deg"]) <= 180.0 for row in rows)


def test_points_after_opening_are_recorded_and_reach_the_page(state, clock):
    _traffic(state, clock, 5)
    cursors = state.get_chart_history(IID, window_s=300.0)["chart_cursors"]
    _traffic(state, clock, 2)
    delta = state.get_chart_history(
        IID, window_s=300.0, incremental=True,
        since_burst_seq=cursors["burst_seq"], since_df11_seq=cursors["df11_seq"],
    )
    assert delta["chart_cursors"]["delta"] is True
    for rows in (delta["recorded_observations"], delta["recorded_df11_residual_observations"]):
        assert len(rows) == 2
        assert not any(row["recomputed"] for row in rows)


def test_only_the_viewed_radar_is_recorded(state, clock):
    state.get_chart_history(IID)
    _traffic(state, clock, 2)
    _traffic(state, clock, 2, iid=OTHER)
    assert [len(rows) for rows in _records(state)] == [2, 2]
    assert _records(state, OTHER) == ([], [])


def test_a_recomputed_point_matches_the_one_recorded_live(state, clock):
    """Same event, same sync state: the two must agree on everything but the label."""
    state._open_chart(IID)
    _traffic(state, clock, 1)
    live = _records(state)
    state._chart_viewed_until.clear()
    state._live_burst_residual_events.clear()
    state._live_df11_recorded_residual_events.clear()
    state._open_chart(IID)
    labels = {"recomputed", "source_path", "recording_path_kind", "event_seq", "sync_seq"}
    for before, after in zip(live, _records(state)):
        assert len(before) == len(after) == 1
        assert {k: v for k, v in before[0].items() if k not in labels} == {
            k: v for k, v in after[0].items() if k not in labels
        }


def test_recording_stops_and_memory_is_freed_after_the_page_closes(state, clock):
    state.get_chart_history(IID)
    _traffic(state, clock, 3)
    clock[0] += state._CHART_VIEW_TTL_S + 1.0
    _traffic(state, clock, 1)
    assert [len(rows) for rows in _records(state)] == [3, 3]
    state.update_rotation_models()
    assert _records(state) == ([], [])
    assert not state._chart_history_cache


def test_polling_keeps_the_record_going(state, clock):
    state.get_chart_history(IID)
    for _ in range(4):
        clock[0] += state._CHART_VIEW_TTL_S * 0.6
        cursors = {"since_burst_seq": state._chart_burst_residual_seq.get(IID, 0),
                   "since_df11_seq": state._chart_df11_residual_seq.get(IID, 0)}
        state.get_chart_history(IID, incremental=True, **cursors)
        _traffic(state, clock, 1)
    assert not any(row["recomputed"] for rows in _records(state) for row in rows)
    assert len(_records(state)[0]) == 4


def test_reopening_leaves_no_gap_and_no_duplicates(state, clock):
    state.get_chart_history(IID)
    _traffic(state, clock, 2)
    clock[0] += state._CHART_VIEW_TTL_S + 1.0
    _traffic(state, clock, 3)
    bursts = state.get_chart_history(IID, window_s=300.0)["recorded_observations"]
    assert len(bursts) == 5
    assert max(Counter(_ids(bursts)).values()) == 1
    times = [row["beam_center_us"] for row in bursts]
    assert times == sorted(times)


def test_an_old_page_is_told_to_reload_after_a_gap(state, clock):
    cursors = state.get_chart_history(IID, window_s=300.0)["chart_cursors"]
    _traffic(state, clock, 2)
    clock[0] += state._CHART_VIEW_TTL_S + 1.0
    _traffic(state, clock, 3)
    chart = state.get_chart_history(
        IID, window_s=300.0, incremental=True,
        since_burst_seq=cursors["burst_seq"], since_df11_seq=cursors["df11_seq"],
    )
    assert len(chart["recorded_observations"]) == 5


def test_event_arriving_while_a_chart_opens_is_drawn_once(state, clock, monkeypatch):
    _traffic(state, clock, 3)
    real = state._recompute_chart_events

    def during(*args, **kwargs):
        _traffic(state, clock, 1)
        return real(*args, **kwargs)

    monkeypatch.setattr(state, "_recompute_chart_events", during)
    state.get_chart_history(IID)
    for rows in _records(state):
        assert [row["recomputed"] for row in rows] == [True, True, True, False]
        assert [row["event_seq"] for row in rows] == [1, 2, 3, 4]
        assert len(set(_ids(rows))) == 4


def test_status_is_built_once_for_a_batch(state, clock, monkeypatch):
    state.get_chart_history(IID)
    built = []
    real = state.get_live_sync_state_payload
    monkeypatch.setattr(state, "get_live_sync_state_payload", lambda *a, **kw: built.append(1) or real(*a, **kw))
    state._adsb_tracker.update("ABC123", 51.45, 0.72, ts=clock[0])
    state.on_df11_batch([(int(n * 1e4 * TICKS_PER_US), IID, "ABC123", -15.0) for n in range(1, 21)])
    assert len(_records(state)[1]) == 20
    assert len(built) == 1


def test_the_two_radar_check_does_not_depend_on_viewing(clock, monkeypatch):
    """It feeds readiness, so looking at a chart must not change its verdict."""
    import config

    monkeypatch.setattr(config, "RADAR_SYNC_CONTAMINATION_DETECTION_ENABLED", True)
    verdicts = []
    for viewed in (False, True):
        clock[0] = 1_000.0
        state = RadarState(receiver_lat=51.0, receiver_lon=0.0)
        state._models[IID] = RadarIID(
            iid=IID, status="SINGLE_RADAR", period_s=4.0,
            resolution_mode="locked_position", manual_lat=51.9, manual_lon=0.0,
        )
        # A sync state that fits: one turn every 4 s, pointing at 135 degrees.
        state._live_sync_states[IID] = LiveSyncState(
            iid=IID, period_s=4.0, period_base_s=4.0, phase_epoch_us=0.0, phase_offset_deg=135.0,
            sync_quality=1.0, sync_jitter_deg=2.0, last_sync_update_ts=1_000.0,
            source="go_frame_sync", usable=True,
        )
        if viewed:
            state.get_chart_history(IID)
        for turn in range(1, 7):
            clock[0] = 1_000.0 + 4.0 * turn
            for n in range(4):
                state.update_go_burst_fired({
                    "i": IID, "c": 0xABC120 + n, "cu": 4e6 * turn, "n": 5, "s": -10.0,
                    "la": 51.45, "lo": 0.72 + n * 0.001, "pa": 0.5, "fe": "eligible",
                })
        verdicts.append(state._detect_contamination_locked(IID))
    assert verdicts[0] == verdicts[1]
    assert verdicts[0]["total_observations"] == 24
    assert verdicts[0]["state"] == "single_family"


@pytest.mark.parametrize("reset", [lambda s: s.reset_iid(IID), lambda s: s.reset_all()])
def test_reset_clears_what_the_two_radar_check_uses(state, clock, reset):
    _traffic(state, clock, 3)
    assert state._burst_residual_evidence[IID]
    reset(state)
    assert not state._burst_residual_evidence.get(IID)

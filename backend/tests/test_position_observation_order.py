"""Only a committed Beast fix may move a track or trigger publication."""
from types import SimpleNamespace

import pytest

import aircraft_state as state


@pytest.mark.parametrize("when, lat", [(99, 52), (100, 51), (100, 52)])
@pytest.mark.parametrize("global_fix", [False, True])
def test_rejected_fix_preserves_history_confidence_and_source(monkeypatch, when, lat, global_fix):
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 180)
    ac = state.Aircraft(icao="ABC123")
    assert state._accept_adsb_position(ac, 51, 0, global_fix, False, 100, 123)
    assert not state._accept_adsb_position(ac, lat, 0, True, True, when, 321)
    # A valid late MLAT fix can anchor its own network without changing the display.
    assert state._record_mlat_fix(ac, "secondary", lat, 0, when)
    assert ac.mlat_fix_counts == {"secondary": 1}
    assert list(ac.mlat_fixes["secondary"]) == [state.MlatFix(ts=when, lat=lat, lon=0)]
    assert (ac.lat, ac.lon, ac.last_pos_ts, ac._position_sequence) == (51, 0, 100, 1)
    assert (ac.pos_reliable_even, ac.pos_reliable_odd) == (1, 0)
    assert ac.pos_global == global_fix
    assert ac.pos_by_ref != global_fix
    sample, = ac.adsb_position_history
    assert (sample.ts, sample.beast_ts_us, sample.position_sequence) == (100, 123, 1)


def test_late_frame_cannot_evict_newer_unpaired_parity(monkeypatch):
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 300)
    ac = state.Aircraft(icao="ABC123")
    nd = dict(cpr_lat=10, cpr_lon=20, cpr_odd=0)
    state._apply_cpr(ac, 17, b"even", nd, False, None, 105, 5)
    state._apply_cpr(ac, 17, b"old", dict(nd, cpr_lat=0), True, None, 104, 4)
    pair = ac._cpr_pairs[None, 17, 0, False]
    assert not pair.surface
    assert pair.frames == [(10, 20, 105), None]
    assert pair.recent == [(b"even", 0, 105)]


@pytest.mark.parametrize("paired_lat", [51, 52])
def test_tied_pair_may_confirm_but_never_move_first_relative_fix(monkeypatch, paired_lat):
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 100)
    monkeypatch.setattr(state.config, "RECEIVER_LAT", 51)
    monkeypatch.setattr(state.config, "RECEIVER_LON", 0)
    monkeypatch.setattr(state, "_decode_cffi", SimpleNamespace(
        solve_cpr_relative=lambda *args: (51, 0),
        solve_cpr_airborne=lambda *args: (paired_lat, 0),
    ), raising=False)
    ac = state.Aircraft(icao="ABC123")
    for odd in (0, 1):
        nd = dict(cpr_lat=10, cpr_lon=20, cpr_odd=odd)
        state._apply_cpr(ac, 17, bytes([odd]), nd, False, None, 100, 0)
    assert ac.pos_global == (paired_lat == 51)
    assert (ac.lat, ac.lon, ac.last_pos_ts, ac._position_sequence) == (51, 0, 100, 1)
    assert len(ac.adsb_position_history) == 1


def test_mlat_anchor_is_not_a_published_fix(monkeypatch):
    monkeypatch.setattr(state.config, "MLAT_FUSION", "none")
    monkeypatch.setattr(state.config, "POS_FRESH_S", 10)
    ac = state.Aircraft(icao="ABC123", lat=51, lon=0, last_pos_ts=100, pos_global=True,
                        pos_reliable_odd=3, pos_reliable_even=3)
    assert state._record_mlat_fix(ac, "network", 51, 0, 101)
    assert ac._position_sequence == 0
    assert state._record_mlat_fix(ac, "network", 51, 0, 111)
    assert ac._position_sequence == 1
    assert not state._record_mlat_fix(ac, "network", 52, 0, 111)
    assert (ac.lat, ac.last_pos_ts, ac._position_sequence) == (51, 111, 1)


def test_accepted_history_and_publication_are_batch_independent(monkeypatch):
    from receiver_metrics import Second

    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 300)
    monkeypatch.setattr(state.config, "RECEIVER_LAT", 52)
    monkeypatch.setattr(state.config, "RECEIVER_LON", 4)
    parity = [bytes.fromhex(frame) for frame in (
        "8D40621D58C386435CC412692AD6", "8D40621D58C382D690C8AC2863A7",
    )]
    wall = 1_700_000_000
    frames = []
    for i in range(132):
        t = 500 + i * 8
        frames.append((dict(raw=parity[i % 2], signal=55, timestamp=t * state.TICKS_PER_S,
                            received_wall=wall + t, received_mono=t), None))

    original = Second.position
    published = []

    def record(second, ac, ts, *, sequence=None):
        published.append((sequence, ts))
        original(second, ac, ts, sequence=sequence)

    monkeypatch.setattr(Second, "position", record)
    for size in (1, 16, 128):
        receiver = state.AircraftState()
        published.clear()
        for start in range(0, len(frames), size):
            receiver.process_messages_batch(frames[start:start + size])
        ac = receiver._aircraft["40621D"]
        history = [(s.position_sequence, s.ts) for s in ac.adsb_position_history]
        # The first frame supplies a single parity. The next two fixes build
        # confidence on each parity before public receiver metrics begin.
        assert history == [(i, wall + 500 + i * 8) for i in range(1, 132)]
        assert published == history[2:]
        assert ac.pos_rejected_count == 0


@pytest.mark.parametrize("sent_first", [True, False])
def test_the_age_of_its_own_last_position_outlives_mlat(monkeypatch, sent_first):
    receiver = state.AircraftState()
    ac = receiver._aircraft["ABC123"] = state.Aircraft(icao="ABC123")
    now = state.time.time()
    if sent_first:
        assert state._accept_adsb_position(ac, 51, 0, True, False, now - 60)
    assert state._record_mlat_fix(ac, "network", 51.01, 0, now - 2)
    live = receiver.get_aircraft_live("ABC123")
    assert live["pos_source"] == "mlat" and live["last_pos_age"] == pytest.approx(2, abs=0.5)
    assert live["adsb_age_s"] == (pytest.approx(60, abs=0.5) if sent_first else None)

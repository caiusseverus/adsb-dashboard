"""A network that always delivers late: its delay is learned and taken off its fixes' times."""
import sqlite3
import time

import pytest

import aircraft_state as state
import mlat_delay_record as record

SPEED = 450 / 3600 / 60  # degrees of latitude per second at 450 kt
MODES = ["none", "spike_filter", "weighted", "kalman"]
QUICK = {"a": 0, "b": 0, "c": 0}


@pytest.fixture(autouse=True)
def fresh(monkeypatch):
    monkeypatch.setattr(state.config, "MLAT_FUSION", "none")
    state.mlat_delays.clear()
    yield
    state.mlat_delays.clear()


def fly(delays, icao="400001", seconds=40, start=1000.0, ac=None):
    """A northbound aircraft reported by networks with these delays. Returns it and (time, latitude) as shown."""
    ac, shown = ac or state.Aircraft(icao), []
    for t in range(0, seconds, 2):
        for i, (name, late) in enumerate(delays.items()):
            when = start + t + i * 0.5
            state._record_mlat_fix(ac, name, (when - late - 1000) * SPEED, 1.0, when)
            if not shown or shown[-1][0] != ac.last_pos_ts:
                shown.append((ac.last_pos_ts, ac.lat))
    return ac, shown


def learn(late=5, aircraft=3):
    for n in range(aircraft):
        fly({**QUICK, "late": late}, f"40000{n}")


def error_s(shown):
    """How far each shown position is from where the aircraft was at its time, as seconds of flight."""
    return [abs(lat / SPEED - (ts - 1000)) for ts, lat in shown]


@pytest.mark.parametrize("mode", MODES)
def test_a_late_network_no_longer_pulls_the_position_back(monkeypatch, mode):
    monkeypatch.setattr(state.config, "MLAT_FUSION", mode)
    # The late network is the first to report the aircraft, and the only one at times.
    fleet = {"late": 5, "a": 0}
    _, before = fly(fleet)
    learn()
    _, after = fly(fleet)
    assert max(error_s(before)) > 2
    # "weighted" averages fixes up to 4 s old, so it always trails a little.
    assert max(error_s(after)) < (1 if mode == "weighted" else 0.2)
    assert all(b[1] > a[1] for a, b in zip(after, after[1:]))


@pytest.mark.parametrize("mode", MODES)
def test_a_late_network_alone_is_shown_with_its_true_age(monkeypatch, mode):
    monkeypatch.setattr(state.config, "MLAT_FUSION", mode)
    learn()
    ac, shown = fly({"late": 5}, "400009")
    assert len(shown) == 20 and max(error_s(shown)) < 0.2
    assert ac.last_pos_ts == pytest.approx(1038 - 5, abs=0.1) and ac.mlat_source == "late"


def test_the_whole_delay_is_still_measured_once_it_is_corrected():
    learn()
    ac, _ = fly({**QUICK, "late": 5}, "400009")
    late = state._aircraft_to_dict(ac, 1040)[0]["mlat_sources"]["late"]
    assert (late["delay_s"], late["delay_removed_s"]) == pytest.approx((5, 5), abs=0.1)
    assert state.mlat_delays.of("late") == pytest.approx(5, abs=0.1)
    assert state.mlat_delays.of("a") == 0


@pytest.mark.parametrize("late, aircraft", [(5, 2), (1.5, 5)])
def test_too_few_aircraft_or_too_small_a_delay_changes_nothing(late, aircraft):
    learn(late, aircraft)
    assert state.mlat_delays.of("late") == 0


def test_no_more_than_the_largest_delay_is_taken_off():
    for n in range(3):
        state.mlat_delays.learn("late", f"40000{n}", 40.0)
    assert state.mlat_delays.of("late") == state._MLAT_DELAY_RANGE_S[1]


def test_only_recent_aircraft_count():
    for n in range(60):
        state.mlat_delays.learn("late", f"{n:06X}", 5.0 if n < 30 else 8.0)
    assert state.mlat_delays.of("late") == 8.0


@pytest.mark.parametrize("mode", MODES)
def test_learning_during_a_flight_is_no_spike(monkeypatch, mode):
    monkeypatch.setattr(state.config, "MLAT_FUSION", mode)
    ac, _ = fly({"late": 5})
    learn()
    ac, shown = fly({"late": 5}, start=1040.0, ac=ac)
    assert sum(ac.mlat_spike_counts["late"].values()) == 0
    assert len(shown) >= 17 and max(error_s(shown[1:])) < 0.2
    # A fix that really arrives out of order still counts as one.
    assert not state._record_mlat_fix(ac, "late", 0.05, 1.0, 1060.0)
    assert ac.mlat_spike_counts["late"] == {"nonmonotonic": 1}


def test_a_late_network_is_compared_with_what_the_others_had_then():
    learn()
    ac, _ = fly({**QUICK, "late": 5}, "400009")
    # 5 s of flight is 0.6 nm. Between the networks' turns the aircraft moves up to 0.2 nm.
    assert sorted(ac.mlat_residuals["late"])[len(ac.mlat_residuals["late"]) // 2] < 0.2


def test_with_two_quick_networks_their_scores_do_not_change_once_it_is_corrected():
    fleet = {"a": 0, "b": 0, "late": 5}
    before = {k: list(v) for k, v in fly(fleet)[0].mlat_peer_offsets.items()}
    learn()
    after = {k: list(v) for k, v in fly(fleet)[0].mlat_peer_offsets.items()}
    assert before.keys() == after.keys() == fleet.keys()
    for name in fleet:
        assert len(before[name]) == len(after[name])
        assert all(x == pytest.approx(y, abs=1e-6) for x, y in zip(before[name], after[name]))


def test_fresh_adsb_is_not_moved_by_a_late_fix():
    learn()
    ac = state.Aircraft("400009")
    ac.lat, ac.lon, ac.last_pos_ts = 52.0, 1.0, 1000.0
    ac.has_adsb = ac.pos_global = True
    ac.pos_reliable_odd = ac.pos_reliable_even = 4.0
    for arrived in (1002.0, 1008.0):
        state._record_mlat_fix(ac, "late", 52.01, 1.0, arrived)
        assert (ac.lat, ac.last_pos_ts, ac.mlat) == (52.0, 1000.0, False)


def test_a_delay_near_the_limit_does_not_come_and_go():
    def report(delay):
        for n in range(3):
            state.mlat_delays.learn("late", f"40000{n}", delay)
        return state.mlat_delays.of("late")

    assert [report(d) for d in (1.9, 2.1, 1.9, 1.2, 0.8, 1.9)] == [0, 2.1, 1.9, 1.2, 0, 0]


def test_a_repeat_at_the_same_moment_is_no_spike_after_the_delay_moved():
    for n in range(3):
        state.mlat_delays.learn("late", f"40000{n}", 5.41)
    ac = state.Aircraft("400009")
    state._record_mlat_fix(ac, "late", 52.0, 1.0, 1766505600.123)
    for delay in (5.43, 5.37, 5.52):
        for n in range(3):
            state.mlat_delays.learn("late", f"40000{n}", delay)
        assert not state._record_mlat_fix(ac, "late", 52.0, 1.0, 1766505600.123)
    assert ac.mlat_spike_counts["late"] == {}


@pytest.fixture
def conn():
    conn = sqlite3.connect(":memory:")
    record.ensure_schema(conn)
    return conn


def restart(conn):
    state.mlat_delays.save(lambda delays: record.save(conn, delays))
    state.mlat_delays.clear()
    state.mlat_delays.restore(record.load(conn))


def test_a_restart_keeps_what_was_learned(conn, monkeypatch):
    monkeypatch.setattr(state.config, "MLAT_FUSION", "kalman")
    learn()
    restart(conn)
    assert state.mlat_delays.of("late") == pytest.approx(5, abs=0.1) and state.mlat_delays.of("a") == 0
    _, shown = fly({"late": 5}, "400009")  # the first aircraft after it, and no other network to compare with
    assert max(error_s(shown)) < 0.2


def test_newer_aircraft_replace_what_was_kept(conn):
    learn()
    restart(conn)
    learn(late=0, aircraft=2)
    assert state.mlat_delays.of("late") == pytest.approx(5, abs=0.1)
    learn(late=0)
    assert state.mlat_delays.of("late") == 0
    restart(conn)
    assert state.mlat_delays.of("late") == 0  # that it is in time again is kept as well


def test_an_old_delay_is_not_used(conn):
    record.save(conn, {"late": (5.0, time.time() - (record.KEPT_DAYS + 1) * 86400), "new": (4.0, time.time() - 86400)})
    assert record.load(conn).keys() == {"new"}


def test_delays_are_written_only_when_they_change_or_age(monkeypatch):
    clock, written = [1e9], []
    monkeypatch.setattr(state.time, "time", lambda: clock[0])
    def step(delay, later=60):
        clock[0] += later
        for n in range(30):
            state.mlat_delays.learn("late", f"{n:06X}", delay)
        state.mlat_delays.save(lambda delays: written.append(delays["late"][0]))
    step(5.0), step(5.05), step(5.2), step(5.2, 3600)
    assert written == [5.0, 5.2, 5.2]
    clock[0] += 9999
    state.mlat_delays.save(written.append)  # nothing learned since: its age must show
    assert len(written) == 3


def test_a_failed_write_is_tried_again():
    learn()
    def fail(_):
        raise sqlite3.OperationalError("locked")
    with pytest.raises(sqlite3.OperationalError):
        state.mlat_delays.save(fail)
    written = []
    state.mlat_delays.save(written.append)
    assert written[0]["late"][0] == pytest.approx(5, abs=0.1)

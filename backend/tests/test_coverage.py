"""Coverage budgets, comparison boundaries and replay source attribution."""

import asyncio
import json
import sys
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config


@pytest.fixture
def database(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "coverage.sqlite")
    from db import StatsDB
    return StatsDB()


def whole(answer, name='tracks'):
    """The answer with the part that comes as an iterator read."""
    return {**answer, name: list(answer[name])}


def points_of(database, **asked):
    return whole(database.query_coverage_points(**asked), 'points')


def test_budget_applies_after_filtering(database):
    with database._connect() as conn:
        conn.execute("""
            INSERT INTO aircraft_registry (icao, first_seen, last_seen, military, type_code, operator)
            VALUES ('AB0001', 100, 500, 1, 'A320', 'Fleet')
        """)
    database.write_coverage_tuples([
        (ts, icao, ts, ts / 10, ts * 10, None, ts % 2)
        for ts in range(100, 200)
        for icao in ('AB0001', 'AB0002')
    ])
    result = points_of(database, 
        max_points=7, military=True, operator='Fleet', type_codes=['A320'],
        icao='ab0001', direct=True, min_alt=1200, max_alt=1600,
        min_range=13, max_range=15, anchor_ts=200,
    )
    assert result['total'] == 11
    assert result['count'] == len(result['points']) == 7
    assert all(13 <= p[1] <= 15 and p[8] == 0 for p in result['points'])
    assert result['operators'] == ['Fleet']
    assert result['type_codes'] == ['A320']
    unfiltered = points_of(database, max_points=20, anchor_ts=200)
    assert (unfiltered['total'], unfiltered['count']) == (200, 20)


def test_adjacent_windows_and_replay_source(database):
    end = 300000
    database.write_coverage_tuples([
        (end - age, 'AB0001', 120, 10, 3000, None, mlat)
        for age, mlat in [(172800, 0), (86400, 1), (1, 0), (0, 1)]
    ])
    current = points_of(database, days=1, anchor_ts=end)
    previous = points_of(database, days=1, offset_days=1, anchor_ts=current['anchor_ts'])
    assert current['total'] == 2
    assert previous['total'] == 1
    assert previous['points'][0][8] == 1
    assert points_of(database, days=1, anchor_ts=end, mlat=True)['total'] == 1
    track, = database.query_timelapse_tracks(end - 60, end)['tracks']
    assert [p[4] for p in track['points']] == [0, 1]


@pytest.fixture
def buffer(monkeypatch):
    import hires_buffer as buf
    for attr in ('_tracks', '_meta', '_last_ts'):
        monkeypatch.setattr(buf, attr, {})
    monkeypatch.setattr(buf, '_total_points', 0)
    monkeypatch.setattr(buf, 'HIRES_MAX_AGE_S', 120)
    monkeypatch.setattr(buf, 'HIRES_MAX_POINTS', None)
    monkeypatch.setattr(buf, 'HIRES_INTERVAL_S', 10)
    monkeypatch.setattr(buf, 'time', SimpleNamespace(time=lambda: 1000))
    return buf


def sample(ts, icao='ABC001', mlat=False):
    return (ts, icao, 90, 10, 12000, False, False, None, None, None, mlat)


def test_replay_source_is_stable_when_track_changes(buffer):
    buffer.record([sample(960), sample(970)])
    before = whole(buffer.query_tracks(950, 975))
    buffer.record([sample(980, mlat=True)])
    assert whole(buffer.query_tracks(950, 975)) == before
    result = whole(buffer.query_tracks(950, 1000))
    assert result['interval_s'] == 10
    assert [p[4] for p in result['tracks'][0]['points']] == [0, 0, 1]


def test_packed_points_come_back_as_they_were_shown(buffer):
    given = [(0.05, 0.04, 1), (0.15, 0.25, 25), (359.96, 249.95, 45000), (89.95, 1234.5, 12025.0), (12, 7, 60000), (360, 9173.1, 2**31)]
    for n, (bearing, range_nm, alt) in enumerate(given):
        buffer.record([(900 + 10 * n, 'ABC001', bearing, range_nm, alt, True, False, 'A320', None, 'Op', n % 2)])
    for n, (range_nm, alt) in enumerate([(5.0, None), (5.0, 0), (5.0, -100), (0.0, 5000)]):   # never shown
        buffer.record([(960 + 10 * n, 'ABC001', 90.0, range_nm, alt, True, False, 'A320', None, 'Op', False)])
    assert buffer.stats()['total_points'] == 10
    track, = buffer.query_tracks(900, 1000)['tracks']
    assert track['points'] == [[10 * n, round(b, 1), round(r, 1), min(int(a), 2**31 - 1), n % 2] for n, (b, r, a) in enumerate(given)]
    assert [type(v) for v in track['points'][0]] == [int, float, float, int, int]
    assert track['military'] is True and track['type_code'] == 'A320'


def test_replay_answer_is_made_off_the_event_loop(buffer, monkeypatch):
    import coverage
    asked = []
    read, encode = buffer.query_tracks, coverage.orjson.dumps
    monkeypatch.setattr(coverage, 'orjson', SimpleNamespace(
        dumps=lambda answer: asked.append(threading.current_thread()) or encode(answer)))
    buffer.record([sample(960), sample(970)])
    answer = asyncio.run(coverage.coverage_timelapse_hires(700, 1000))
    body = json.loads(answer.body)
    assert body.pop('max_range_nm') == coverage.config.MAX_RANGE_NM
    assert body == whole(read(700, 1000)) and asked[0] is not threading.main_thread()


def test_inactive_aircraft_expire_even_without_cap_or_traffic(buffer):
    buffer.record([sample(950), sample(960)])
    buffer.time.time = lambda: 1100
    buffer.record([sample(1100, 'OTHER')])
    assert buffer.stats()['total_points'] == buffer.stats()['icao_count'] == 1
    buffer.time.time = lambda: 1230
    buffer.record([])
    assert buffer.stats()['total_points'] == buffer.stats()['icao_count'] == 0
    assert not buffer._meta and not buffer._last_ts


def test_sampling_does_not_always_pick_same_aircraft_in_repeated_batches(database):
    database.write_coverage_tuples([
        (ts, icao, bearing, 10, 3000, None, 0)
        for ts in range(1000, 1100)
        for icao, bearing in [('A', 90), ('B', 180)]
    ])
    for budget in (10, 33, 100, 199):
        result = points_of(database, max_points=budget, anchor_ts=1100)
        assert result['count'] == budget
        assert {p[0] for p in result['points']} == {90, 180}


@pytest.mark.parametrize(("lower", "upper", "expected"), [
    (350, 10, {350, 0, 10}),
    (10, 90, {10, 90}),
    (None, 0, {0}),
    (350, None, {350}),
    (0, 360, {0, 10, 90, 350}),
])
def test_bearing_filters(database, lower, upper, expected):
    database.write_coverage_tuples([
        (1000 + bearing, 'A', bearing, 10, 3000, None, 0)
        for bearing in (0, 10, 90, 350)
    ])
    params = dict(bearing_from=lower, bearing_to=upper, anchor_ts=1500)
    assert {p[0] for p in points_of(database, **params)['points']} == expected
    bounded = points_of(database, max_points=1, **params)
    assert bounded['total'] == len(expected)
    assert bounded['count'] == 1
    assert bounded['points'][0][0] in expected


def test_coverage_writers_use_fix_source():
    from main import _coverage_is_mlat

    assert _coverage_is_mlat({"pos_source": "mlat", "mlat": False})
    assert not _coverage_is_mlat({"pos_source": "global_cpr", "mlat": True})
    assert not _coverage_is_mlat({"pos_source": "local_cpr", "mlat": True})
    assert _coverage_is_mlat({"mlat": True})


def test_timelapse_response_keeps_track_order_metadata_and_shape(database, monkeypatch):
    import coverage
    with database._connect() as conn:
        conn.execute("DELETE FROM aircraft_registry")
        conn.execute("INSERT INTO aircraft_registry (icao, first_seen, last_seen, military, operator, type_code) "
                     "VALUES ('AB0001', 1, 1, 1, 'Fleet', 'A320')")
    database.write_coverage_tuples([
        (1000, 'AB0002', 10.04, 20.06, 3000, None, 0), (1060, 'AB0002', 11, 21, 3100, None, 1),
        (1000, 'AB0001', 30, 40, 5000, None, 1), (1060, 'AB0001', 31, 41, 5100, None, 0),
        (1000, 'AB0003', 30, 40, 5000, None, 0),
    ])
    monkeypatch.setattr(coverage, 'stats_db', database)
    response = asyncio.run(coverage.coverage_timelapse(900, 1300))
    data = json.loads(response.body)
    assert response.media_type == 'application/json'
    assert data['max_range_nm'] == coverage.config.MAX_RANGE_NM
    first, second = data['tracks']   # one position is not a track
    assert (first['icao'], first['military'], first['operator'], first['type_code'], first['mlat']) == \
        ('AB0001', True, 'Fleet', 'A320', True)
    assert (second['icao'], second['military'], second['operator'], second['tg_idx']) == ('AB0002', False, None, 8)
    assert second['points'] == [[100, 10.0, 20.1, 3000, 0], [160, 11.0, 21.0, 3100, 1]]


def test_sector_extremes_cover_every_match_not_only_the_sample(database):
    database.write_coverage_tuples([
        (1000 + i, 'A', 93, 10, 2000, None, 0) for i in range(100)
    ] + [(1200, 'B', 95, 180, 35000, None, 0), (1201, 'B', 359.9, 50, 5000, None, 1)])
    result = points_of(database, max_points=5, anchor_ts=1300, sectors=True)
    assert result['total'] == 102 and result['count'] == 5
    assert sorted(result['sectors']) == [[9, 0, 0, 100, 10], [9, 0, 2, 1, 180], [35, 1, 1, 1, 50]]
    assert points_of(database, anchor_ts=1300)['sectors'] is None


def test_points_name_their_aircraft(database):
    database.write_coverage_tuples([(1000, 'A', 1, 10, 3000, None, 0), (1001, 'B', 2, 10, 3000, None, 0)])
    result = points_of(database, anchor_ts=1300)
    assert {p[0]: result['aircraft'][p[9]] for p in result['points']} == {1: 'A', 2: 'B'}


def test_tracks_carry_the_callsign_of_each_visit(database):
    database.write_coverage_tuples([(ts, 'A', 1, 10, 3000, None, 0) for ts in (100_000, 100_060, 105_000)])
    with database._connect() as conn:
        conn.executemany("INSERT INTO visits (icao, start_ts, end_ts, callsign) VALUES (?, ?, ?, ?)", [
            ('A', 99_000, 100_500, 'ONE1'), ('A', 104_000, 105_500, 'TWO2'),
            ('A', 90_000, 99_500, 'OLD'), ('A', 105_000, 105_500, None),
        ])
    track, = database.query_timelapse_tracks(99_900, 106_000)['tracks']
    assert track['callsigns'] == [[-900, 'ONE1'], [4100, 'TWO2']]


def test_points_are_encoded_in_parts_without_a_seam(database, monkeypatch):
    import coverage
    with database._connect() as conn:
        conn.executemany("INSERT INTO aircraft_registry (icao, first_seen, last_seen, military, interesting, operator, type_code) "
                         "VALUES (?, 1, 1, ?, ?, ?, ?)", [('A', 1, 0, 'Few', 'A320'), ('B', 0, 1, 'Many', 'H60')])
    database.write_coverage_tuples([(1000 + i, 'ABBC'[i % 4], i / 10, 10.04, 3000 + i, None, i % 2) for i in range(2500)])
    monkeypatch.setattr(coverage, 'stats_db', database)
    data = json.loads(coverage._points_body(1, 10_000, anchor_ts=4000))
    assert (data['count'], data['total'], data['receiver_alt_ft']) == (2500, 2500, coverage.config.RECEIVER_ALT_FT)
    assert [p[2] for p in data['points']] == list(range(3000, 5500))
    assert (data['operators'], data['type_codes'], data['aircraft']) == (['Many', 'Few'], ['H60', 'A320'], ['A', 'B', 'C'])
    group = database._get_type_group_idx
    assert data['points'][1000:1004] == [
        [100.0, 10.0, 4000, 1, 0, 1, group('A320', None), 1, 0, 0], [100.1, 10.0, 4001, 0, 1, 0, group('H60', None), 0, 1, 1],
        [100.2, 10.0, 4002, 0, 1, 0, group('H60', None), 0, 0, 1], [100.3, 10.0, 4003, 0, 0, 10, group(None, None), 10, 1, 2]]
    assert json.loads(coverage._points_body(1, 10_000, anchor_ts=10))['points'] == []

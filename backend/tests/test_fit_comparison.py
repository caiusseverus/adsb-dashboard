import asyncio
import json
import time

import pytest
from fastapi import HTTPException

from radar import api, fit_comparison
from radar.tracks import Fit, Pin, RadarTracks
from tests.test_db import db  # noqa: F401


def sample(i, model=1):
    return Fit(1000 + i, 4., 50 + i * .0001, 1., 100, model=model)


def stored(db):
    return [tuple(r) for r in db._connect().execute(
        "SELECT seq, n, base_lat, result FROM radar_fit_comparison ORDER BY seq")]


def test_restart_and_same_timestamp_preserve_all_prefixes(db):
    tracks = RadarTracks()
    for i in range(110):
        tracks.add(1, sample(i))
        if i == 70:
            tracks.save(db.save_radar_tracks)
            tracks = RadarTracks()
            tracks.load(db.load_radar_tracks())
    tracks.add(1, sample(109))
    tracks.save(db.save_radar_tracks)
    rows = stored(db)
    assert len(rows) == 111
    for i, (seq, n, lat, result) in enumerate(rows[:110]):
        assert seq == n == i + 1
        assert lat == pytest.approx(50 + .0001 * (i + max(0, i - 19)) / 2)
        data = json.loads(result)
        assert data['roll100'][0] == pytest.approx(50 + .0001 * (i + max(0, i - 99)) / 2)
        assert data['geomed'][0] == pytest.approx(50 + .0001 * i / 2)
    assert tracks.detail(1)['lat'] == rows[-1][2]
    assert len(tracks.detail(1)['recent']) == 20
    assert 'comparison' not in tracks.snapshot()[0]


def test_pin_only_rescores_and_unpinned_uses_moving_baseline(db, monkeypatch):
    import db as module

    tracks = RadarTracks()
    monkeypatch.setattr(api, '_tracks', tracks)
    monkeypatch.setattr(module, 'stats_db', db)
    for i in range(25):
        tracks.add(1, sample(i))
    tracks.save(db.save_radar_tracks)
    before = stored(db)
    unpinned = asyncio.run(api.get_track_comparison(1, 0))
    assert not unpinned['pinned'] and unpinned['reference'] is None
    assert all(p['roll20'] == 0 for p in unpinned['points'])
    assert unpinned['points'][-1]['roll100'] > 0
    assert asyncio.run(api.get_track_comparison(1, 24))['points'] == []
    for lat in (50., 51.):
        tracks.set_pin(1, Pin(lat, 1.))
        tracks.save(db.save_radar_tracks)
        scores = asyncio.run(api.get_track_comparison(1, 0))
        assert scores['reference'] == (lat, 1.) and scores['pinned']
        assert scores['points'][0]['kalman'] == pytest.approx((lat - 50) * 111195, abs=1)
        assert before == stored(db)
    with pytest.raises(HTTPException) as exc:
        asyncio.run(api.get_track_comparison(99, 0))
    assert exc.value.status_code == 404


def test_failure_and_new_fit_during_save(db, monkeypatch):
    tracks = RadarTracks()
    tracks.add(1, sample(0))

    def fail(rows, dropped):
        raise OSError

    with pytest.raises(OSError):
        tracks.save(fail)

    def slow(rows, dropped):
        tracks.add(1, sample(1))
        return db.save_radar_tracks(rows, dropped)

    with monkeypatch.context() as patch:
        patch.setattr(fit_comparison, 'estimate', fail)
        tracks.save(slow)
        assert stored(db)[0][3] is None
        assert db.load_radar_tracks()[0]['fits'] == 1
    tracks.save(db.save_radar_tracks)
    assert [(seq, n) for seq, n, *_ in stored(db)] == [(1, 1), (2, 2)]


def test_model_isolation_set_aside_and_drop(db):
    tracks = RadarTracks()
    tracks.add(1, sample(0))
    for i in range(1, 11):
        tracks.add(1, sample(i, 2))
    tracks.add(1, sample(11))
    tracks.add(2, sample(12))
    tracks.save(db.save_radar_tracks)
    data = db.radar_fit_comparison(1, 0, None)
    assert data['model'] == 2 and data['total'] == 10
    assert len(stored(db)) == 12
    assert db.radar_fit_comparison(2, 0, None)['total'] == 1
    db.save_radar_tracks([], [2])
    assert db.radar_fit_comparison(2, 0, None)['total'] == 0


def test_range_sampling_includes_both_ends(db, monkeypatch):
    monkeypatch.setattr(fit_comparison, '_MAX_POINTS', 3)
    tracks = RadarTracks()
    for i in range(10):
        tracks.add(1, sample(i)._replace(ts=time.time() - 9 + i))
    tracks.save(db.save_radar_tracks)
    data = db.radar_fit_comparison(1, 24, None)
    assert data['sampled'] and data['total'] == 10
    assert [p['n'] for p in data['points']] == [1, 5, 9, 10]

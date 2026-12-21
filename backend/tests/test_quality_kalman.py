"""Stage 6 local conditions, stored shadow estimates and historical replay."""

import json
import sqlite3

import pytest

from radar import fit_comparison
from radar.quality_kalman import QualityHistory, quality_estimate


def diagnostics(n=10):
    return dict(v=1, aircraft=n, occurrences=n*10, sweeps=10, median_arc_deg=n,
                weak_us_m=n/100, strong_us_m=2., halves_km=1/n, p90_residual_s=1/n)


def test_ranks_use_completed_occupied_blocks_with_equal_weight():
    history = QualityHistory()
    for i in range(6):
        for _ in range(40 if i == 0 else 1):
            q = history.score(i*1800, diagnostics(10 + i))
            assert q['score'] is None and q['status'] == 'warming'
            assert q['blocks'] == i
    # Three prior blocks below, three above, and a repeated timestamp.
    assert history.score(10800, diagnostics(100))['score'] == 100
    q = history.score(10800, diagnostics(12))
    assert q['status'] == 'ready'
    for key in ('support', 'geometry', 'consistency', 'score'):
        assert q[key] == pytest.approx(100 * 2.5 / 6)
    assert history.score(10801, diagnostics(1))['score'] == 0
    assert history.score(48*1800, diagnostics())['blocks'] == 7
    assert history.score(49*1800, diagnostics())['blocks'] == 7
    assert history.score(100*1800, diagnostics())['status'] == 'warming'
    # A backwards step must not include observations from later time bins.
    assert history.score(3600, diagnostics())['blocks'] == 2


@pytest.mark.parametrize('bad', [None, {}, {'v': 1}, dict(diagnostics(), sweeps=0),
                                 dict(diagnostics(), halves_km=None),
                                 dict(diagnostics(), p90_residual_s=float('nan'))])
def test_incomplete_evidence_is_unavailable_and_does_not_fill_warmup(bad):
    history = QualityHistory()
    assert history.score(0, bad)['status'] == 'unavailable'
    assert history.score(1800, diagnostics())['blocks'] == 0


def test_recovery_requires_current_and_recent_quality():
    points = [(51., 1.)] + [(51.01, 1.)] * 39
    for score, recent, boosted, blocked, factor in [
        (100, [90]*19, True, False, 1.),
        (90, [10]*19, False, True, 1.),
        (25, [90]*19, False, True, .325),
        (None, [10]*19, True, False, 1.),
    ]:
        prior = dict(quality_state=dict(site=[0., 0.], variance=1., scores=recent))
        result = quality_estimate(points, dict(score=score), prior)
        q = result['quality']
        assert q['boosted'] is boosted and q['boostBlocked'] is blocked
        assert q['factor'] == pytest.approx(factor)
        assert 0 < q['gain'] <= 1
        if score is None:
            assert result['quality_state']['scores'] == []


def test_quality_checkpoint_replay_is_causal_and_pin_independent(tmp_path):
    conn = sqlite3.connect(tmp_path / 'history.db')
    fit_comparison.ensure_schema(conn)
    # Multiple partial batches, a clock step, a missing fit diagnostic and a new day.
    samples = [(i+1, 2, (i if i != 98 else 94)*900, 50 + (i % 7)*.001, 1.,
                50., 1., diagnostics(5 + (i % 21)) if i != 104 else {}) for i in range(142)]
    fit_comparison.record(conn, 1, samples)
    fit_comparison.advance(conn)
    for a, b in [(0, 39), (39, 97), (97, 103), (103, 121), (121, 142)]:
        fit_comparison.record(conn, 2, samples[a:b])
        fit_comparison.advance(conn)
        conn.commit()
        conn.close()
        conn = sqlite3.connect(tmp_path / 'history.db')
        fit_comparison.ensure_schema(conn)
    whole = fit_comparison.history(conn, 1, 0, None)['points']
    assert len(whole) == len(samples)
    assert whole == fit_comparison.history(conn, 2, 0, None)['points']
    assert whole[-1]['quality']['status'] == 'ready'
    assert whole[-1]['quality']['factor'] < 1 or whole[-1]['quality']['score'] >= 50
    assert any(r['quality']['factor'] < 1 for r in whole)
    assert any(r['quality']['status'] == 'unavailable' for r in whole)
    assert all('quality_state' not in str(r) for r in whole)
    conn.execute("""UPDATE radar_fit_comparison SET result=json_remove(
        result,'$.quality', '$.quality_state', '$.qualityKalman') WHERE track_id=2""")
    fit_comparison.record(conn, 2, [(143, 2, 142*900, 50., 1., 50., 1., diagnostics())])
    fit_comparison.ensure_schema(conn)
    assert whole == fit_comparison.history(conn, 2, 0, None)['points']
    changes = conn.total_changes
    fit_comparison.ensure_schema(conn)
    assert changes == conn.total_changes
    rescored = fit_comparison.history(conn, 2, 0, (51., 3.))['points']
    for a, b in zip(whole, rescored, strict=True):
        assert a['positions'] == b['positions'] and a['quality'] == b['quality']
        assert a['qualityKalman'] != b['qualityKalman']
    fit_comparison.advance(conn)
    assert fit_comparison.history(conn, 2, 0, None)['total'] == 143
    conn.close()


def test_longitude_wrap():
    points = [(0., 179.99), (0., -179.99)]
    first = quality_estimate(points[:1], dict(score=None), None)
    assert abs(quality_estimate(points, dict(score=None), first)['qualityKalman'][1]) == pytest.approx(180)

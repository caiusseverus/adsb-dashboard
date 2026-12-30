"""Independent local DF17 evidence and bounded, on-request candidate replay."""
from types import SimpleNamespace
import json

from fastapi import FastAPI
import pytest

import commb_api
import commb_examples as examples
import decode_cffi
from tests.test_commb_native import _overlap
from tests.test_commb_store import get
from tests.test_flight_details import height_difference, target_state, track_and_turn
from tests.test_live_values_expire import Receiver, TICKS, ICAO


def test_clock_and_comparable_fields():
    velocity = dict(gs=400, heading=359, heading_type=1, geom_rate=500, baro_rate=0)
    intent = dict(nav_altitude_fms=24000, nav_qnh=1010.4, nav_heading=130)
    timing = (3, 0, 5 * TICKS)
    for old in [None, (2, 0, 5*TICKS), (3, 0, 5*TICKS+1), (3, 0, 2*TICKS-1)]:
        assert examples._references(timing, (old, velocity), (old, intent)) == {}
    refs = examples._references(timing, ((3, 0, 2*TICKS), velocity), (timing, intent))
    assert set(refs) == {'track', 'gs', 'baro_rate', 'nav_altitude_fms', 'nav_qnh'}
    assert refs['gs'] == dict(tc=19, value=400, age_s=3)
    assert refs['nav_qnh']['age_s'] == 0
    sample = examples.Sample(1, 20, 192, 64, bytes(7), refs)
    def inspect(payload):
        return [dict(id=6, score=40, fields=dict(track=1, gs=402)),
                dict(id=7, score=35, fields=dict(magnetic_heading=1, baro_rate=64, inertial_rate=500))]
    a, b = examples._describe(sample, inspect)['candidates']
    assert a['differences'] == dict(track=2, gs=2) and a['top']
    assert b['differences'] == dict(baro_rate=64) and not b['top']
    assert not examples._references(timing, (timing, dict(heading_type=4, heading=90)), None)


def test_bounded_sample_and_request_limits(monkeypatch):
    samples = examples.Examples()
    ac = SimpleNamespace(_commb_velocity=None, _commb_intent=None)
    for ts in range(100, 11100):
        samples.capture(ts, 20, ((6, 7),), 192 | (64 << 9) | (8 << 18), bytes(14), None, ac)
    assert len(samples._samples) == 1024
    assert samples._samples[-1].ts - samples._samples[-2].ts == 10
    calls = []
    def inspect(payload):
        calls.append(payload)
        return [dict(id=i, fields={}) for i in (6, 7)]
    monkeypatch.setattr(examples.time, 'time', lambda: 11100)
    assert not samples.read(0, 10000, None, 192, inspect)
    assert not samples.read(0, 11100, 21, 192, inspect)
    assert not samples.read(0, 11100, None, 160, inspect)
    assert not calls
    assert len(samples.read(0, 11100, None, 192, inspect)) == len(calls) == 12


def test_local_only_and_request(monkeypatch):
    r = Receiver(monkeypatch, 'beast')
    collector = r.state.receiver.commb
    app = FastAPI()
    app.include_router(commb_api.make_router(None, collector))
    url = f'/api/commb/examples?start={int(r.wall)-1}&end={int(r.wall)+60}&pair='
    get(app, url+'7-6', 422)
    get(app, url+'6-6', 422)
    get(app, url+'6-9', 422)
    get(app, url+'6-7&df=17', 422)
    if collector.examples is None:
        assert not get(app, url+'6-7')['available']
        pytest.skip('native inspection unavailable')
    r.hear(height_difference(25))  # TC19, gs=400, track=90
    r.hear(target_state())
    r.wait(1)
    r.hear(track_and_turn())  # must not be used as independent evidence
    tie = _overlap(63, 125)
    r.state.process_messages_batch([(dict(raw=tie, signal=60, timestamp=int(r.mono*TICKS)), 'other')])
    assert not collector.examples._samples
    r.hear(tie)
    r.hear(tie)
    r.hear(_overlap(0, 100))  # another decision in the same time bucket
    r.wait(1)
    r.hear(target_state(feet=12000))
    assert not get(app, url+'6-7&df=21')['examples']
    winner, tied = get(app, url+'6-7&df=20')['examples']
    assert not winner['tied'] and tied['tied']
    assert tied['adsb']['gs'] == dict(tc=19, age_s=1, value=400)
    assert tied['adsb']['nav_altitude_mcp']['value'] == 38016
    assert tied['candidates'][0]['differences']['gs'] == 0
    assert all(c['top'] for c in tied['candidates'])
    assert str(ICAO) not in json.dumps(tied) and 'payload' not in tied
    assert sum(collector.current.by_df[20].outcomes) == 4


def test_quiet_feed_expires_old_samples():
    samples = examples.Examples()
    ac = SimpleNamespace(_commb_velocity=None, _commb_intent=None)
    samples.capture(100, 20, ((6, 7),), 192 | (64 << 9), bytes(14), None, ac)
    samples.expire(701)
    assert not samples._samples

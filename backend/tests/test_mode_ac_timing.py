"""The diagnostic clock is separate from the discovery history and public status."""
import json
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import numpy as np
import pytest

from mode_ac import api, timing
from mode_ac.decoder import _associate, _BURST, _MATCH, _POSITION, _REPORT

SITE = dict(lat=0, lon=0, period_s=5)


def test_only_use_earlier_reports():
    replies = np.array([(t, 123, 1) for t in (44.98, 45, 45.02)], _BURST)
    pos = np.array([(44, 7, 51, 2), (45.1, 7, 52, 2)], _POSITION)
    refs = np.array([(42, 123, 7), (46, 123, 8)], _REPORT)
    assert not len(_associate(replies, refs, pos, 40))
    now = _associate(replies, refs, pos, 40, past_only=True)
    assert now["a"].tolist() == [7] and now["ilat"].tolist() == [51]
    assert not len(_associate(replies, refs[1:], pos, 40, past_only=True))
    assert not len(_associate(replies, refs, pos[1:], 40, past_only=True))
    refs["t"] = [42, 44]
    assert not len(_associate(replies, refs, pos, 40, past_only=True))


def observations(end, offset=0, narrow=False):
    rows = []
    for plane in range(8):
        angle = plane * (1 if narrow else 45)
        rad = np.deg2rad(angle)
        for turn in range(2):
            t = end - 10 + turn * 5 + (angle + offset) % 360 / 72
            rows.append((t, plane+1, np.cos(rad), np.sin(rad), 0, 0))
    return np.array(rows, _MATCH)


def test_gate_and_timing_wrap():
    data = np.concatenate([observations(i, 1) for i in range(10, 91, 10)])
    fit = timing._estimate(data, 90, SITE)
    assert fit["dominant"] and fit["aircraft"] == 8
    assert fit["azimuth_deg"] == pytest.approx(359, abs=.02)
    assert fit["rate_deg_s"] == pytest.approx(72, abs=.001)
    assert timing._estimate(data[data['a']<=2], 90, SITE) is None
    narrow = np.concatenate([observations(i, narrow=True) for i in range(10, 91, 10)])
    assert not timing._estimate(narrow, 90, SITE)["dominant"]
    conflict = data.copy()
    conflict["t"] += 1
    conflict["a"] += 10
    assert not timing._estimate(np.concatenate([data, conflict]), 92, SITE)["dominant"]


def test_worker_buffer_and_generation(tmp_path, monkeypatch):
    path = tmp_path / 'mode-ac-timing.json'
    path.write_text(json.dumps(dict(receiver=[0, 0], sites={"one": SITE})))
    with pytest.raises(ValueError):
        timing.ShadowTiming(tmp_path, (1, 0))
    tracker = timing.ShadowTiming(tmp_path, (0, 0))
    decoder = SimpleNamespace(_next=30, resets=0, _origin=42, _nr=0, _np=0, _ns=0,
                              _replies=[], _reports=[], _positions=[])
    monkeypatch.setattr(timing, '_associate', lambda *args, **kw: observations(args[3]+10))
    for end in range(40, 300, 10):
        decoder.duration_s = end + 1
        report = tracker.update(decoder)
        if end < 80:
            assert not report["beams"]
    assert len(tracker.slices) == 12 and len(tracker.fits) == 3
    assert report["beams"]["one"]["aircraft"] == 8
    decoder.duration_s += 20
    assert not tracker.update(decoder)["beams"]
    decoder.resets += 1
    decoder.duration_s = 41
    assert not tracker.update(decoder)["beams"] and len(tracker.slices) == 1
    monkeypatch.setattr(timing, '_associate', lambda *args, **kw: np.empty(2049, _MATCH))
    decoder.duration_s += 10
    assert tracker.update(decoder) is None and not tracker.slices


@pytest.mark.asyncio
async def test_expiry_and_pause(monkeypatch):
    monkeypatch.setattr(api.config, 'MODE_AC_RADAR_ENABLED', True)
    monkeypatch.setattr(api, '_worker', object())
    monkeypatch.setattr(api, '_status', dict(duration_s=110, resets=1))
    monkeypatch.setattr(api, '_timing_progress', time.monotonic())
    monkeypatch.setattr(api, '_timing', dict(receiver_s=100, measured_mono=time.monotonic(),
                                             age_s=1, resets=1, beams={'a':dict(last_hit_s=99),
                                                                     'b':dict(last_hit_s=80)}))
    assert list((await api.timing_shadow())['beams']) == ['a']
    api._status['resets'] = 2
    assert not (await api.timing_shadow())['beams']
    api._status['resets'] = 1
    monkeypatch.setattr(api, '_collection_only', True)
    assert not (await api.timing_shadow())['beams']
    monkeypatch.setattr(api, '_collection_only', False)
    api._timing_progress -= 11
    assert not (await api.timing_shadow())['beams']


@pytest.mark.asyncio
@pytest.mark.parametrize('enabled', [True, False])
async def test_supervisor_permissions(monkeypatch, enabled):
    target = ('localhost', 40005, 51, 0)
    policy = dict(memory_level="normal", queue_level="normal", mem_total_mb=1845, mem_available_mb=900)
    monkeypatch.setenv("MODE_AC_TIMING_SHADOW", str(int(enabled)))
    monkeypatch.setattr(api.config, 'MODE_AC_RADAR_ENABLED', True)
    monkeypatch.setattr(api, '_target', lambda: (target, ''))
    monkeypatch.setattr(api.memory_policy, 'get_status', lambda: policy)
    monkeypatch.setattr(api, '_collection_only', False)
    monkeypatch.setattr(api, '_status', {})
    proc = SimpleNamespace(pid=1, stdin=Mock(), wait=AsyncMock())
    commands = []
    proc.stdin.write.side_effect = commands.append

    async def events():
        for sec, state in [(41,'normal'),(44,'normal'),(51,'pressure'),(61,'collection'),
                           (71,'fit'),(81,'busy'),(91,'normal')]:
            assert 'timing_shadow' not in api._status
            policy['queue_level'] = 'elevated' if state=='pressure' else 'normal'
            api._collection_only = state=='collection'
            yield json.dumps(dict(duration_s=sec, resets=0, solving=state=='busy',
                                  fit_due=state=='fit', timing_shadow={'beams':{}})).encode()
        yield b''

    gen = events()
    proc.stdout = SimpleNamespace(readline=lambda: anext(gen))
    monkeypatch.setattr(api.asyncio, "to_thread", AsyncMock(side_effect=lambda fn: fn()))
    monkeypatch.setattr(api.asyncio, 'create_subprocess_exec', AsyncMock(return_value=proc))
    monkeypatch.setattr(api.os, 'killpg', Mock())
    with pytest.raises(RuntimeError, match='worker exited'):
        await api._run(target)
    assert commands == ([b'P',b'F',b'N',b'P'] if enabled else [b'F',b'N'])
    assert api._timing is None

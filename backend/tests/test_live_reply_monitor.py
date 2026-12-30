from types import SimpleNamespace

from fastapi import Response
import pytest

from beast_clock import TICKS_PER_S as S
from live_reply_monitor import LiveReplyMonitor
from receiver_insights import reply_conflicts
from reply_conflicts import ReplyConflicts


def feed(monitor, ticks, address=1, altitude=1000):
    monitor.observe(ticks, (1, ticks // 12, ticks), bytes.fromhex('20000420f9b020'),
                    dict(df=4, correctedbits=0, addr=address, baro_alt=altitude))


@pytest.mark.asyncio
async def test_counts_only_and_shutdown_flush():
    state = SimpleNamespace(reply_monitor=None)
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(aircraft_state=state)))
    response = Response()
    assert not (await reply_conflicts(request, response))['enabled']
    monitor = state.reply_monitor = LiveReplyMonitor()
    monitor.start()
    try:
        assert monitor.snapshot()['running']
        for t in (S, 2*S, 3*S):
            feed(monitor, t, altitude=2500 if t == 2*S else 1000)
            feed(monitor, t + (3 if t == 2*S else 20), 2, 2500)
    finally:
        monitor.stop()
    result = await reply_conflicts(request, response)
    assert response.headers['Cache-Control'] == 'no-store'
    assert not result['automatic_rejection'] and not result['running']
    assert result['counts'] == dict(scored=6, suspect=1, supported=1, consistent=1, unknown=4, contradiction=1)
    assert result['queued'] == result['dropped'] == result['errors'] == 0


def test_full_queue_and_bad_inputs():
    monitor = LiveReplyMonitor(capacity=1)
    monitor.observe(1, None, b'', {})
    feed(monitor, S)
    feed(monitor, 2*S)
    monitor.start()
    monitor.stop()
    result = monitor.snapshot()
    assert result['dropped'] == result['errors'] == result['counts']['scored'] == 1


def test_worker_failure_isolated(monkeypatch):
    def fail(self, reply):
        raise ValueError('bad sample')

    monkeypatch.setattr(ReplyConflicts, 'add', fail)
    monitor = LiveReplyMonitor()
    feed(monitor, S)
    monitor.start()
    monitor.stop()
    assert monitor.snapshot()['errors'] == 1


def test_only_accepted_local_clean_replies_reach_monitor(monkeypatch):
    import aircraft_state
    import config
    import time

    if not aircraft_state._NATIVE_DECODE:
        pytest.skip('native decoder not built')
    monkeypatch.setattr(config, 'INGEST_MODE', 'beast')
    state = aircraft_state.AircraftState()
    assert state.reply_monitor is None
    state.reply_monitor = monitor = LiveReplyMonitor()
    raw = bytes.fromhex('20000420f9b020')
    decoded = dict(df=4, addr=0x402AC3, correctedbits=0, baro_alt=1000)
    now = time.time()
    state._decode(raw, 0, now, 12, native_decoded=decoded)
    assert state._beast_accepted[4] == 0
    state.process_message(dict(raw=bytes.fromhex('5e402ac33b460e'), timestamp=24))
    now = time.time()
    state._decode(raw, 0, now, 36, native_decoded=decoded, stream_name='aux')
    state._decode(raw, 0, now, 48, native_decoded=decoded | dict(correctedbits=1))
    state._decode(raw, 0, now, 60, native_decoded=decoded)
    assert state._beast_accepted[4] == 3
    assert monitor.snapshot()['queued'] == 1


def test_gap_prevents_outlier_using_old_references():
    monitor = LiveReplyMonitor()
    feed(monitor, S)
    monitor.observe(2, None, b'', {})
    feed(monitor, 2*S, altitude=3000)
    feed(monitor, 3*S)
    monitor.start()
    monitor.stop()
    assert monitor.snapshot()['counts'] == dict(scored=3, unknown=3)

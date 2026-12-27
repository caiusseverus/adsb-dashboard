"""Event-time samples and wire compatibility for Receiver → Message plot."""
import asyncio
import json

import pytest

import aircraft_state as state
import timing


@pytest.fixture
def receiver(monkeypatch):
    monkeypatch.setattr(state, '_NATIVE_DECODE', True)
    monkeypatch.setattr(state.config, 'RECEIVER_ALT_FT', 500)
    receiver = state.AircraftState()
    monkeypatch.setattr(timing.router, '_state', receiver, raising=False)
    for address in ('ABC123', 'ABC124'):
        receiver._aircraft[address] = state.Aircraft(
            icao=address, lat=51.5, lon=-0.1, range_nm=1, bearing_deg=182,
            last_pos_ts=99, pos_reliable_odd=2, pos_reliable_even=2, pos_global=True,
            altitude=1000, last_alt_ts=99, alt_reliable=2, gs=230.5, track=0, vertical_rate_fpm=-640,
        )
    return receiver


def hear(receiver, ticks, address='ABC123', now=100):
    receiver._decode(bytes(7), 50, now, ticks, native_decoded={'df': 11, 'addr': int(address, 16), 'iid': 2})


def packet(since=0):
    response = asyncio.run(timing.timing_events(since, message_field=True, motion=True))
    return json.loads(json.dumps(response, allow_nan=False))


def test_plot_snapshots_and_legacy_packets(receiver, monkeypatch):
    assert packet()['events'] == []
    hear(receiver, 12000000)
    ac = receiver._aircraft['ABC123']
    ac.altitude, ac.gs, ac.track, ac.vertical_rate_fpm = 12000, 0, 359.5, 0
    monkeypatch.setattr(state.config, 'RECEIVER_ALT_FT', 12000)
    ac.range_nm = 0
    hear(receiver, 12000012)
    receiver._aircraft.clear()
    a, b = packet()['events']
    assert len(a) == len(b) == 18
    assert a[10:16] == [1, 1000, 230.5, 0, -640, None]
    assert a[16] == pytest.approx(4.695, abs=0.002)
    assert a[17] == pytest.approx(1.003, abs=0.001)
    assert b[11:] == [12000, 0, 359.5, 0, 1, None, 0]
    assert asyncio.run(timing.timing_events(0, message_field=True))['events'] == [a[:11], b[:11]]
    assert asyncio.run(timing.timing_events(0, motion=True))['events'] == [a[:10], b[:10]]


def test_interval_obeys_receiver_epoch_and_per_aircraft_high_water_mark(receiver):
    start = 480000000
    hear(receiver, start)
    hear(receiver, start + 6, 'ABC124')
    hear(receiver, start + 18)
    hear(receiver, start + 12)
    hear(receiver, start + 30)
    assert [row[15] for row in packet(1)['events']] == [None, 1.5, None, 1]
    hear(receiver, 12000000)
    assert [row[15] for row in packet()['events']] == [None]


def test_missing_expired_and_future_measurements(receiver):
    ac = receiver._aircraft['ABC123']
    ac.alt_reliable = 1
    ac._field_times.update(gs=(101, None), track=(39, None), vertical_rate_fpm=(30, None))
    ac.geom_rate = 320
    hear(receiver, 12000000)
    assert packet()['events'][0][11:] == [None, None, None, 320, None, None, None]
    ac.alt_reliable = 2
    ac._position_ref = ac._alt_ref = (0, 100, 1200)
    ac._field_times['gs'] = (99, ac._position_ref)
    hear(receiver, 12000012)
    row = packet(1)['events'][0]
    assert row[7:9] == [None, None]
    assert row[10:13] == [None, None, None]
    ac._alt_ref = ac._position_ref = None
    ac.last_alt_ts = 35
    hear(receiver, 12000024)
    assert packet(2)['events'][0][11] is None


def test_overhead_below_horizon_and_stale_positions(receiver):
    ac = receiver._aircraft['ABC123']
    ac.range_nm = 0
    hear(receiver, 12000000)
    ac.range_nm = 100
    hear(receiver, 12000012)
    ac.last_pos_ts = 1
    hear(receiver, 12000024)
    a, b, c = packet()['events']
    assert a[16:] == [90, 0.082]
    assert b[16] < 0
    assert c[16:] == [None, None]


def test_motion_websocket_matches_http_before_sampling(receiver, monkeypatch):
    import main

    monkeypatch.setattr(main, 'state', receiver)
    monkeypatch.setattr(timing.router, '_state', receiver)
    monkeypatch.setattr(main, '_TIMING_WS_MAX_SENT_EVENTS', 2)
    for n in range(4):
        hear(receiver, 12000000 + n * 12)

    class Socket:
        query_params = {'message_field': '1', 'motion': '1'}

        async def accept(self):
            pass

        async def send_text(self, data):
            self.sent = json.loads(data)
            raise main.WebSocketDisconnect()

    socket = Socket()
    asyncio.run(main.timing_websocket_endpoint(socket))
    assert socket.sent['events'] == packet()['events'][::2]
    assert socket.sent['events'][1][15] == 1
    assert socket.sent['sampled_out'] == 2


@pytest.mark.parametrize('native', [False, True])
def test_velocity_frames_keep_their_own_measurements(monkeypatch, native):
    if native and not state._NATIVE_DECODE:
        pytest.skip('libdecode.so unavailable')
    monkeypatch.setattr(state, '_NATIVE_DECODE', native)
    monkeypatch.setattr(state.config, 'INGEST_MODE', 'beast')
    receiver = state.AircraftState()
    monkeypatch.setattr(timing.router, '_state', receiver, raising=False)
    for i, frame in enumerate(['8D485020994409940838175B284F', '8D485020990001002004008C860A']):
        receiver.process_message({'raw': bytes.fromhex(frame), 'signal': 64, 'timestamp': 12000 + i * 12001})
    moving, stopped = packet()['events']
    assert moving[12] == pytest.approx(159, abs=0.5)
    assert moving[13] == pytest.approx(182.88, abs=0.05)
    assert moving[14:16] == [-832, None]
    assert stopped[12:16] == [0, None, 0, 1000.083]

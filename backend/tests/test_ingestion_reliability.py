"""Regression tests for altitude ordering, MLAT histories and queue capacity."""
import copy
import io

import pytest

import aircraft_state as state
from beast_clock import MLAT_TS_MARKER, TICKS_PER_S
from radar_core import client as radar
from radar_core import protocol


@pytest.fixture
def receiver(monkeypatch):
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    monkeypatch.setattr(state.config, "RECEIVER_LAT", 52)
    monkeypatch.setattr(state.config, "RECEIVER_LON", 1)
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 300)
    return state.AircraftState()


def frame(hex_message, second, stream=None):
    return (dict(raw=bytes.fromhex(hex_message), signal=50, timestamp=(
        MLAT_TS_MARKER if stream else second * TICKS_PER_S
    ), received_wall=1000 + second, received_mono=second), stream)


def altitude_frame(feet):
    # TC11 Q-bit barometric altitude, same ICAO and CPR data throughout.
    encoded = (feet + 1000) // 25
    code = ((encoded & ~15) << 1) | 16 | (encoded & 15)
    body = "8D40621D58" + f"{code:03X}" + "2D690C8AC"
    return body + f"{state.pms.crc(body + '000000'):06X}"


@pytest.mark.parametrize("native", [True, False])
def test_one_second_late_altitude_does_not_abort_decoder_batch(receiver, monkeypatch, native):
    if native and not state._NATIVE_DECODE:
        pytest.skip("libdecode unavailable")
    monkeypatch.setattr(state, "_NATIVE_DECODE", native)
    receiver.process_messages_batch([
        frame(altitude_frame(35000), 1),
        frame(altitude_frame(35000), 3),
        frame(altitude_frame(33000), 2),
        frame("8D4840D6202CC371C32CE0576098", 4),
    ])
    ac = receiver._aircraft["40621D"]
    assert (ac.altitude, ac._alt_ts, ac.last_alt_ts) == (35000, 1003, 1003)
    assert receiver._aircraft["4840D6"].msg_count == 1


@pytest.mark.parametrize("feet", [35025, 36000, 51000])
def test_late_altitude_cannot_change_reliability_or_source(feet):
    ac = state.Aircraft("40621D")
    assert state._accept_altitude(ac, 35000, state.MsgSource.ADSB, True, 100)
    before = copy.deepcopy(ac)
    assert not state._accept_altitude(ac, feet, state.MsgSource.MODE_S, False, 99)
    assert ac == before
    # Separate legitimate observations may share a host read timestamp.
    assert state._accept_altitude(ac, 35025, state.MsgSource.ADSB, True, 100)
    assert ac.altitude == 35025


@pytest.mark.parametrize("mode", ["none", "kalman", "spike_filter", "weighted"])
def test_delayed_network_owns_its_history_but_not_the_display(receiver, monkeypatch, mode):
    monkeypatch.setattr(state.config, "MLAT_FUSION", mode)
    ac = state.Aircraft("4D228B")
    assert state._record_mlat_fix(ac, "A", 52, 1, 100)
    previous = copy.deepcopy(ac.kalman_state)
    for ts in (95, 99, 100):
        assert state._record_mlat_fix(ac, "B", 52.001, 1, ts)
    assert ac.mlat_fix_counts == {"A": 1, "B": 3}
    assert len(ac.mlat_residuals["A"]) == len(ac.mlat_residuals["B"]) == 2
    assert ac.kalman_state == previous
    assert (ac.mlat_source, ac.lat, ac.last_pos_ts, ac._position_sequence) == ("A", 52, 100, 1)
    assert not state._record_mlat_fix(ac, "B", 52.001, 1, 99)
    assert ac.mlat_last_fix_ts["B"] == 100
    assert ac.mlat_spike_counts["B"] == {"nonmonotonic": 1}


@pytest.mark.parametrize("second", [8, 10])
def test_delayed_network_acquires_cpr_pair_through_beast(receiver, second):
    pair = ["924D228B907172A6745765775CAF", "924D228B907176129C54F84BC6DD"]
    receiver.process_messages_batch([frame(raw, ts, name)
                                     for ts, name in [(10, "A"), (second, "B")]
                                     for raw in pair])
    ac = receiver._aircraft["4D228B"]
    assert ac.mlat_fix_counts == {"A": 1, "B": 1}
    assert ac._cpr_pairs["B", 18, 2, False].anchor[-1] == 1000 + second
    assert ac.mlat_source == "A" and ac.last_pos_ts == 1010
    assert ac._position_sequence == 1


def test_pending_position_hard_bound_and_accounting(monkeypatch):
    monkeypatch.setattr(radar, "_PENDING_POSITIONS_MAX", 3)
    client = radar.RadarCoreClient("/unused")
    for icao in range(500):
        client.send_position_update(icao, 51, 0, None, 100)
        assert len(client._pending_positions) <= 3
    client.send_position_update(497, 52, 1, 12000, 101)
    assert list(client._pending_positions) == [497, 498, 499]
    assert client._pending_positions[497][:4] == (52, 1, 12000, 101)
    stats = client.stats()
    assert stats["position_updates_pending_max"] == stats["position_updates_pending"] == 3
    assert stats["position_updates_seen"] == 501
    assert stats["position_updates_dropped"] == 497
    assert stats["position_updates_coalesced"] == 1
    # Verify queue order and the coalesced coordinates on the wire.
    wire = io.BytesIO()
    assert client._drain_pending_positions(wire, 1) == 3
    wire.seek(0)
    fixes = [protocol.dispatch(protocol.read_frame(wire)) for _ in range(3)]
    assert [fix["c"] for fix in fixes] == [497, 498, 499]
    assert (fixes[0]["la"], fixes[0]["lo"], fixes[0]["al"], fixes[0]["ts"]) == (52, 1, 12000, 101)
    stats = client.stats()
    assert stats["position_updates_pending"] == 0
    assert stats["position_updates_sent"] == 3
    assert stats["position_updates_seen"] == (
        stats["position_updates_sent"] + stats["position_updates_coalesced"] + stats["position_updates_dropped"]
    )


def test_late_network_cannot_rewind_hidden_kalman_state(receiver, monkeypatch):
    monkeypatch.setattr(state.config, "MLAT_FUSION", "kalman")
    ac = state.Aircraft("40621D", lat=52, lon=1, last_pos_ts=100, pos_global=True,
                        pos_reliable_odd=3, pos_reliable_even=3)
    assert state._record_mlat_fix(ac, "A", 52, 1, 110)
    previous = copy.deepcopy(ac.kalman_state)
    assert state._record_mlat_fix(ac, "B", 52, 1, 105)
    assert ac.mlat_fix_counts == {"A": 1, "B": 1}
    assert ac.kalman_state == previous
    assert ac.last_pos_ts == 100


@pytest.mark.parametrize("chunk_size,batch_size", [(4096, 128), (7, 1)])
@pytest.mark.asyncio
async def test_tcp_beast_decoder_survives_out_of_order_altitude(receiver, monkeypatch, chunk_size, batch_size):
    import asyncio
    import main
    from beast_client import BeastClient
    from frame_queue import FrameQueue

    monkeypatch.setattr(main, "state", receiver)
    monkeypatch.setattr(main, "_msg_queue", FrameQueue(maxsize=100))
    monkeypatch.setattr(state.config, "DECODE_BATCH_SIZE", batch_size)
    monkeypatch.setattr(state.config, "DECODE_BATCH_SIZE_MAX", batch_size)
    wire = bytearray()
    for ts, raw in [(1, altitude_frame(35000)), (3, altitude_frame(35000)),
                    (2, altitude_frame(33000)), (4, "8D4840D6202CC371C32CE0576098")]:
        body = (ts * TICKS_PER_S).to_bytes(6, "big") + b"\x3c" + bytes.fromhex(raw)
        wire.extend(b"\x1a3" + body.replace(b"\x1a", b"\x1a\x1a"))

    async def serve(reader, writer):
        try:
            for start in range(0, len(wire), chunk_size):
                writer.write(wire[start:start + chunk_size])
                await writer.drain()
                await asyncio.sleep(0)
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    async with server:
        client = BeastClient("127.0.0.1", server.sockets[0].getsockname()[1], on_batch=main._enqueue_frames)
        client._running = True
        worker = main._start_msg_processor()
        try:
            with pytest.raises(ConnectionError, match="Remote closed"):
                await asyncio.wait_for(client._connect_and_read(), timeout=3)
        finally:
            main._stop_queue_worker(worker, main._msg_queue, main._DECODE_SENTINEL)
    assert not worker.is_alive()
    assert receiver.get_beast_decode_stats()["accepted"] == 4
    assert receiver._aircraft["40621D"].altitude == 35000
    assert receiver._aircraft["4840D6"].msg_count == 1

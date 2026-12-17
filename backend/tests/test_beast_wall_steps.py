"""Receiver intervals, subscriber wall time and process uptime are separate."""
import pytest

import aircraft_state as state
from beast_clock import TICKS_PER_S

IDENT = bytes.fromhex("8D4840D6202CC371C32CE0576098")


@pytest.mark.parametrize("native", [False, True], ids=["python", "native"])
@pytest.mark.parametrize("wall_step", [120, -120], ids=["forward", "backward"])
def test_live_beast_survives_wall_step_without_reordering_chart(monkeypatch, native, wall_step):
    if native and not state._NATIVE_DECODE:
        pytest.skip("native decoder unavailable")
    monkeypatch.setattr(state, "_NATIVE_DECODE", native)
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    clocks = [1000.0, 100.0]
    monkeypatch.setattr(state.time, "time", lambda: clocks[0])
    monkeypatch.setattr(state.time, "monotonic", lambda: clocks[1])
    receiver = state.AircraftState(aircraft_timeout=60)

    def ingest(second):
        ticks = (second + 1) * TICKS_PER_S
        frame = dict(timestamp=ticks, signal=50, raw=IDENT, read_end_ticks=ticks,
                     received_mono=clocks[1], received_wall=clocks[0])
        receiver.process_messages_batch([(frame, None)])

    for second in range(80):
        clocks[:] = [1000.0 + second, 100.0 + second]
        ingest(second)
    assert receiver.get_snapshot()["msg_per_sec"] == 1
    completed_minutes = {r["ts"]: r for r in receiver.receiver_minutes(0)}

    for second in range(80, 100):
        clocks[:] = [1000.0 + second + wall_step, 100.0 + second]
        ingest(second)
    current = receiver.get_snapshot()
    assert receiver.get_beast_decode_stats()["accepted"] == 100
    assert receiver.radar_clock_generation()[1] == 0
    assert current["msg_per_sec"] == 1
    assert current["receiver"]["last_message_age_s"] <= 1
    assert abs(current["aircraft"][0]["age"]) <= 1
    assert current["rate_history"][-1]["minute"] == int(clocks[0] // 60)
    minute_labels = [r["minute"] for r in current["rate_history"]]
    assert minute_labels == sorted(set(minute_labels))
    assert all(row in receiver.receiver_minutes(0) for row in completed_minutes.values())
    assert not receiver.expire_aircraft()

    # A quiet receiver really does go stale, independent of another wall step.
    clocks[:] = [clocks[0] - 120, clocks[1] + 61]
    assert receiver.get_snapshot()["receiver"]["last_message_age_s"] >= 61
    assert [a.icao for a in receiver.expire_aircraft()] == ["4840D6"]


@pytest.mark.parametrize("wall_step", [120, -120])
def test_receipt_silence_expires_aircraft_and_icao_on_process_clock(monkeypatch, wall_step):
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    clocks = [1000.0, 100.0]
    monkeypatch.setattr(state.time, "time", lambda: clocks[0])
    monkeypatch.setattr(state.time, "monotonic", lambda: clocks[1])
    receiver = state.AircraftState(aircraft_timeout=60)
    receiver.process_message(dict(timestamp=TICKS_PER_S, signal=50, raw=IDENT,
                                  received_mono=clocks[1], received_wall=clocks[0]))

    clocks[:] = [1059 + wall_step, 159]
    assert not receiver.expire_aircraft()
    assert receiver.get_aircraft_live("4840D6")["age"] == 59
    assert receiver.get_snapshot()["receiver"]["last_message_age_s"] == 59
    assert "4840D6" in receiver._confirmed_icaos
    clocks[:] = [1061 + wall_step, 161]
    assert [a.icao for a in receiver.expire_aircraft()] == ["4840D6"]
    assert "4840D6" not in receiver._confirmed_icaos


@pytest.mark.parametrize("wall_step", [120, -120])
def test_radar_reprojects_current_native_fix_without_refreshing_its_measured_age(monkeypatch, wall_step):
    import io
    import main
    from radar_core import protocol
    from radar_core.client import RadarCoreClient

    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    monkeypatch.setattr(state.config, "RECEIVER_LAT", 52.0)
    monkeypatch.setattr(state.config, "RECEIVER_LON", 4.0)
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 300)
    monkeypatch.setattr(state.config, "POS_FRESH_S", 15)
    monkeypatch.setattr(state.config, "ALT_FRESH_S", 5)
    monkeypatch.setattr(main, "_radar_core_position_last_sent", {})
    monkeypatch.setattr(main, "_radar_core_position_seed_generation", 0)
    clocks = [1000.0, 100.0]
    monkeypatch.setattr(state.time, "time", lambda: clocks[0])
    monkeypatch.setattr(state.time, "monotonic", lambda: clocks[1])
    receiver = state.AircraftState()
    even = bytes.fromhex("8D40621D58C382D690C8AC2863A7")
    odd = bytes.fromhex("8D40621D58C386435CC412692AD6")
    for i in range(4):
        clocks[:] = [1000.0 + i, 100.0 + i]
        receiver.process_message(dict(timestamp=(i + 1)*TICKS_PER_S, signal=50, raw=(even, odd)[i % 2],
                                      received_mono=clocks[1], received_wall=clocks[0]))

    # CPR itself is exercised above; establish publish confidence without
    # implying these two recorded parity samples are a stationary high-rate
    # track (their independently quantised fixes need not match).
    ac = receiver._aircraft["40621D"]
    ac.pos_reliable_even = ac.pos_reliable_odd = 3.0
    client = RadarCoreClient("/unused")

    def publish_only():
        positions = receiver.get_positions_snapshot(for_radar=True)
        main._publish_radar_positions(client, positions, clocks[0])
        wire = io.BytesIO()
        assert client._drain_pending_positions(wire, 1) == 1
        return protocol.dispatch(protocol.read_frame(io.BytesIO(wire.getvalue())))

    first = publish_only()
    assert first["t"] == protocol.MSG_POSITION_UPDATE and first["al"] is not None
    original_ts = receiver.get_positions_snapshot()[0]["last_pos_ts"]
    clocks[:] = [1004 + wall_step, 104]
    rebased = publish_only()
    assert rebased["t"] == protocol.MSG_POSITION_UPDATE
    assert rebased["al"] == first["al"]
    assert rebased["ts"] == first["ts"] + wall_step
    assert rebased["pos"]["expires_at"] == first["pos"]["expires_at"] + wall_step
    assert rebased["pos"]["alt_baro_ts"] == first["pos"]["alt_baro_ts"] + wall_step
    for label in ("ticks", "epoch", "clock", "alt_ticks", "receipt_ts", "family_wall_ts"):
        assert rebased["pos"][label] == first["pos"][label]
    assert receiver.get_positions_snapshot()[0]["last_pos_ts"] == original_ts
    assert rebased["pos"]["family_wall_ts"] == original_ts
    assert receiver.get_aircraft_live("40621D")["last_pos_age"] == 3
    assert receiver.get_snapshot()["receiver"]["fresh_adsb"] == 1

    # Baro can expire independently, and wall reprojection does not give
    # the coordinate a new measurement age or prolong its expiry.
    clocks[:] = [1009 + wall_step, 109]
    assert receiver.get_positions_snapshot(for_radar=True)[0]["altitude"] is None
    clocks[:] = [1019 + wall_step, 119]
    assert publish_only()["k"] == "POSITION_WITHDRAW_V1"


@pytest.mark.asyncio
@pytest.mark.parametrize("native", [False, True], ids=["python", "native"])
async def test_wall_step_through_tcp_beast_parser_and_decoder_worker(monkeypatch, native):
    import asyncio
    from types import SimpleNamespace
    import beast_client
    import main
    from frame_queue import FrameQueue

    if native and (not state._NATIVE_DECODE or beast_client._decode_cffi is None):
        pytest.skip("native Beast parser/decoder unavailable")
    monkeypatch.setattr(state, "_NATIVE_DECODE", native)
    if not native:
        monkeypatch.setattr(beast_client, "_decode_cffi", None)
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    clock = [1000.0, 100.0]
    real_time = state.time
    # Override just the aircraft pipeline's clock; asyncio's scheduling clock
    # must continue to advance normally while touching real localhost TCP.
    monkeypatch.setattr(state, "time", SimpleNamespace(
        time=lambda: clock[0], monotonic=lambda: clock[1],
        perf_counter=real_time.perf_counter, thread_time=real_time.thread_time,
    ))
    receiver = state.AircraftState()
    monkeypatch.setattr(main, "state", receiver)
    monkeypatch.setattr(main, "_msg_queue", FrameQueue(maxsize=128))
    monkeypatch.setattr(main, "_msg_drops", 0)

    async def send(_reader, writer):
        try:
            for i in range(30):
                # Long forward step, then a backwards step to an earlier wall
                # minute, without a gap in receiver ticks or elapsed time.
                offset = 120 if 10 <= i < 17 else (-120 if i >= 17 else 0)
                clock[:] = [1000.0 + i + offset, 100.0 + i]
                tick = (i+1)*TICKS_PER_S
                packet = tick.to_bytes(6, "big") + b"\x50" + IDENT
                writer.write(b"\x1a\x33" + packet.replace(b"\x1a", b"\x1a\x1a"))
                await writer.drain()
                async with asyncio.timeout(1):
                    while receiver.get_beast_decode_stats()["accepted"] != i+1:
                        await asyncio.sleep(.001)
        finally:
            writer.close()
            await writer.wait_closed()

    def ingest(frames):
        # Demonstrate real parsing and actual worker admission while stamping
        # the simulated read clock pair instead of changing the OS clock.
        for frame in frames:
            frame["received_wall"], frame["received_mono"] = clock
        main._enqueue_frames(frames)

    listener = await asyncio.start_server(send, "127.0.0.1", 0)
    worker = main._start_msg_processor()
    async with listener:
        feed = beast_client.BeastClient("127.0.0.1", listener.sockets[0].getsockname()[1],
                                       name="clock-step-test", on_batch=ingest)
        feed._running = True
        try:
            with pytest.raises(ConnectionError, match="Remote closed"):
                await asyncio.wait_for(feed._connect_and_read(), 5)
        finally:
            main._stop_queue_worker(worker, main._msg_queue, main._DECODE_SENTINEL)
    assert not worker.is_alive()
    assert (feed._native_parser is not None) == native
    assert receiver.get_beast_decode_stats()["accepted"] == 30
    assert main._msg_drops == 0 and receiver.radar_clock_generation()[1] == 0
    snap = receiver.get_snapshot()
    assert snap["msg_per_sec"] == 1 and snap["receiver"]["last_message_age_s"] == 0
    assert not receiver.expire_aircraft()

import json
import socket
import threading
import time
import queue
import io
from unittest.mock import patch

import msgpack
import pytest

from radar_core import protocol as P
from radar_core.client import RadarCoreClient
from aircraft_state import Aircraft, AircraftState


def test_radar_core_client_uses_one_bidirectional_socket(tmp_path):
    sock_path = str(tmp_path / "radar-core.sock")
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(sock_path)
    listener.listen(4)
    listener.settimeout(0.1)

    stop = threading.Event()
    got_callback = threading.Event()
    accepted: list[socket.socket] = []
    received: list[dict] = []

    def serve() -> None:
        while not stop.is_set():
            try:
                conn, _ = listener.accept()
            except TimeoutError:
                continue
            except OSError:
                if stop.is_set():
                    return
                raise
            accepted.append(conn)
            if len(accepted) > 1:
                continue
            rfile = conn.makefile("rb", buffering=0)
            wfile = conn.makefile("wb", buffering=0)
            while True:
                payload = P.read_frame(rfile)
                message = P.dispatch(payload)
                if message["t"] == P.MSG_SNAPSHOT_REQ:
                    P.write_frame(wfile, P.encode({
                        "t": P.MSG_SNAPSHOT_RESP,
                        "r": message["r"],
                        "pl": {},
                    }))
                    continue
                received.append(message)
                break
            P.write_frame(wfile, P.encode({
                "t": P.MSG_BURST_FIRED,
                "i": 7,
                "c": 0xABCDEF,
                "cu": 123.0,
                "n": 2,
                "s": None,
            }))
            got_callback.wait(1.0)

    server_thread = threading.Thread(target=serve, daemon=True)
    server_thread.start()

    callbacks: list[dict] = []
    client = RadarCoreClient(
        sock_path,
        on_burst_fired=lambda msg: (callbacks.append(msg), got_callback.set()),
        reconnect_delay_s=0.05,
    )
    client.start()
    try:
        client.send_radar_event(123.0, 7, 0xABCDEF, None)
        assert got_callback.wait(2.0)
        time.sleep(0.2)
        assert len(accepted) == 1
        assert received[0]["t"] == P.MSG_RADAR_EVENT
        assert callbacks[0]["t"] == P.MSG_BURST_FIRED
        assert client.stats()["bursts_received"] == 1
    finally:
        client.stop()
        stop.set()
        for conn in accepted:
            conn.close()
        listener.close()
        server_thread.join(timeout=1.0)


def test_reset_iid_is_queued_and_encoded():
    client = RadarCoreClient("/tmp/nonexistent-radar-core.sock")

    assert client.send_reset_iid(23) is True
    item = client._send_queue.get_nowait()
    decoded = P.decode(RadarCoreClient._encode_item(item))

    assert item[0] == "reset_iid"
    assert decoded == {"t": P.MSG_RESET_IID, "i": 23}


def test_radar_core_client_handles_burst_fired_batch_in_order():
    callbacks: list[dict] = []
    client = RadarCoreClient("/tmp/unused-radar-core.sock", on_burst_fired=callbacks.append, raw_shadow_enabled=False)

    batch = {
        "t": P.MSG_BURST_FIRED_BATCH,
        "n": 3,
        "e": [
            {"t": P.MSG_BURST_FIRED, "i": 7, "c": 0x100001, "cu": 10.0, "n": 2, "s": None},
            {"t": P.MSG_BURST_FIRED, "i": 7, "c": 0x100002, "cu": 20.0, "n": 3, "s": -20.5},
            {"t": P.MSG_BURST_FIRED, "i": 8, "c": 0x100003, "cu": 30.0, "n": 4, "s": None},
        ],
    }
    payload = P.encode(batch)
    decoded = P.dispatch(payload)

    client._handle_outbound(decoded)
    stats = client.stats()

    assert [event["c"] for event in callbacks] == [0x100001, 0x100002, 0x100003]
    assert all(event["t"] == P.MSG_BURST_FIRED for event in callbacks)
    assert stats["bursts_received"] == 3
    assert stats["burst_fired_batches_received"] == 1
    assert stats["burst_fired_batch_events_received"] == 3
    assert stats["burst_fired_single_received"] == 0
    assert stats["burst_fired_batch_handler_ms"]["max"] >= 0.0
    assert stats["burst_fired_event_effective_handler_ms"]["max"] >= 0.0


def test_radar_core_client_batch_matches_equivalent_single_burst_callbacks():
    batch_callbacks: list[tuple[int, float]] = []
    single_callbacks: list[tuple[int, float]] = []
    batch_client = RadarCoreClient(
        "/tmp/unused-radar-core.sock",
        on_burst_fired=lambda event: batch_callbacks.append((event["c"], event["cu"])),
        raw_shadow_enabled=False,
    )
    single_client = RadarCoreClient(
        "/tmp/unused-radar-core.sock",
        on_burst_fired=lambda event: single_callbacks.append((event["c"], event["cu"])),
        raw_shadow_enabled=False,
    )
    events = [
        {"t": P.MSG_BURST_FIRED, "i": 7, "c": 1, "cu": 10.0, "n": 1, "s": None},
        {"t": P.MSG_BURST_FIRED, "i": 7, "c": 2, "cu": 20.0, "n": 1, "s": None},
    ]

    batch_client._handle_outbound({"t": P.MSG_BURST_FIRED_BATCH, "n": 2, "e": [dict(event) for event in events]})
    for event in events:
        single_client._handle_outbound(dict(event))

    assert batch_callbacks == single_callbacks
    assert batch_client.stats()["bursts_received"] == single_client.stats()["bursts_received"] == 2
    assert single_client.stats()["burst_fired_single_received"] == 2


def test_replay_capture_records_protocol_batch(tmp_path):
    capture_path = tmp_path / "replay.ndjson"
    client = RadarCoreClient("/tmp/unused-radar-core.sock", replay_capture_path=str(capture_path), raw_shadow_enabled=False)
    assert client._replay_capture is not None
    client._replay_capture.record((
        "radar_event_batch",
        [
            ("radar_event", 100.0, 7, 0xAAAAAA, -18.5, 1.0, "df11"),
            ("radar_event", 104.0, 7, 0xBBBBBB, None, 1.1, "df11"),
        ],
        3.5,
    ))
    client.stop()

    lines = capture_path.read_text(encoding="utf-8").strip().splitlines()
    header = json.loads(lines[0])
    record = json.loads(lines[1])
    assert header["version"] == 1
    assert record["kind"] == "radar_event_batch"
    assert record["events"][0]["iid"] == 7
    assert record["events"][0]["icao"] == 0xAAAAAA
    assert record["events"][1]["signal_dbfs"] is None


def test_radar_core_client_encodes_position_update_with_nullable_altitude():
    payload = RadarCoreClient._encode_item((
        "position_update",
        0x123456,
        51.5,
        -0.12,
        None,
        1_700_000_000.5,
    ))
    msg = P.dispatch(payload)
    assert msg == {
        "t": P.MSG_POSITION_UPDATE,
        "c": 0x123456,
        "la": 51.5,
        "lo": -0.12,
        "al": None,
        "ts": 1_700_000_000.5,
    }


def test_radar_core_client_encodes_raw_beast_frame_batch():
    payload = RadarCoreClient._encode_item((
        "raw_beast_frame_batch",
        [
            (bytes.fromhex("5DAB1213B2B6C2"), 0x15, 0x00000000000C),
            (bytes.fromhex("8D400F0620226469C5A3B1"), 0x3A, 0x000000000001),
        ],
        1.25,
    ))
    msg = P.dispatch(payload)
    assert msg["t"] == P.MSG_RAW_BEAST_FRAME_BATCH
    assert msg["n"] == 2
    assert msg["f"][0]["p"] == bytes.fromhex("5DAB1213B2B6C2")
    assert msg["f"][1]["sg"] == 0x3A
    assert msg["f"][1]["ts"] == 0x000000000001


def test_raw_shadow_disabled_has_zero_overhead():
    client = RadarCoreClient("/tmp/unused-radar-core.sock", raw_shadow_enabled=False)
    client.send_raw_beast_frame_batch([(b"1234567", 0x11, 1)])
    stats = client.stats()
    assert stats["raw_shadow_enabled"] is False
    assert stats["raw_beast_frames_seen_total"] == 0
    assert stats["raw_beast_frames_queued_total"] == 0
    assert stats["raw_beast_frames_dropped_total"] == 0


def test_radar_core_client_frame_ready_callback_and_stats():
    frames: list[dict] = []
    client = RadarCoreClient("/tmp/unused-radar-core.sock", on_frame_ready=frames.append)

    msg = {
        "t": P.MSG_FRAME_READY,
        "i": 2,
        "fi": 9,
        "p": 4.0,
        "rc": 0xAAAAAA,
        "rla": 51.0,
        "rlo": -1.0,
        "ra": 123.0,
        "obs": [],
        "q": "marginal",
    }
    client._handle_outbound(msg)

    assert frames == [msg]
    assert client.stats()["frames_received"] == 1


@pytest.mark.parametrize("op_only", [False, True])
def test_radar_core_client_iid_state_callback_and_stats(op_only):
    states: list[dict] = []
    client = RadarCoreClient("/tmp/unused-radar-core.sock", on_iid_state=states.append)

    legacy_msg = {
        "t": P.MSG_IID_STATE,
        "i": 2,
        "st": "SINGLE_RADAR",
        "p": 4.0,
        "sq": 0.9,
        "sp": True,
        "su": True,
        "sps": 4.0,
        "sep": 12345.0,
        "sod": 15.0,
        "sj": 2.5,
        "sre": 4.0,
        "slr": 1.5,
        "snf": 6,
        "snr": 1,
        "sh": False,
        "nb": 10,
        "lu": 1000.0,
        "rv": 3,
    }
    msg = (
        {
            "t": P.MSG_IID_STATE,
            "op": {
                "v": "radar_operational_iid_v1",
                "i": 2,
                "rv": 3,
                "st": "SINGLE_RADAR",
                "op": 4.0,
                "u": True,
            },
        }
        if op_only else legacy_msg
    )
    client._handle_outbound(msg)

    assert states == [msg]
    stats = client.stats()
    assert stats["iid_states_received"] == 1
    assert stats["callback_errors"] == 0


def test_radar_core_client_records_snapshot_response_in_stats():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    with client._stats_lock:
        client._snapshot_pending[9] = (time.monotonic() - 0.01, "status")
    client._handle_outbound({
        "t": P.MSG_SNAPSHOT_RESP,
        "r": 9,
        "pl": {
            "snapshot_scope": "status",
            "frames_emitted": 3,
            "iids": {"7": {"has_period": True}},
        },
    })
    stats = client.stats()
    assert stats["latest_snapshot"]["frames_emitted"] == 3
    assert stats["latest_snapshot"]["iids"]["7"]["has_period"] is True
    assert stats["snapshot_pending_count"] == 0
    assert stats["snapshot_responses_matched"] == 1
    assert stats["snapshot_responses_unmatched"] == 0
    assert stats["snapshot_last_req_id_received"] == 9
    assert stats["snapshot_rtt_ms"]["max"] > 0


def test_radar_core_client_supersedes_older_pending_status_requests():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    with client._stats_lock:
        client._snapshot_pending[10] = (time.monotonic() - 0.02, "status")
        client._snapshot_pending[11] = (time.monotonic() - 0.01, "status")
        client._snapshot_pending[12] = (time.monotonic() - 0.01, "all")
    client._handle_outbound({
        "t": P.MSG_SNAPSHOT_RESP,
        "r": 11,
        "pl": {"snapshot_scope": "status"},
    })
    stats = client.stats()
    assert stats["snapshot_pending_count"] == 1
    assert stats["snapshot_status_superseded"] == 1
    assert stats["snapshot_responses_matched"] == 1
    assert stats["snapshot_responses_unmatched"] == 0
    assert 12 in client._snapshot_pending


def test_radar_core_client_counts_unmatched_snapshot_response():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client._handle_outbound({
        "t": P.MSG_SNAPSHOT_RESP,
        "r": 99,
        "pl": {"snapshot_scope": "status"},
    })
    stats = client.stats()
    assert stats["snapshot_responses_matched"] == 0
    assert stats["snapshot_responses_unmatched"] == 1


def test_radar_core_client_preserves_handler_profile_in_snapshot_stats():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client._handle_outbound({
        "t": P.MSG_SNAPSHOT_RESP,
        "r": 9,
        "pl": {
            "handler_profile": {
                "uptime_s": 10.0,
                "timings": {
                    "radar_event_handler_total": {
                        "p50_ms": 0.1,
                        "p95_ms": 0.2,
                        "p99_ms": 0.3,
                        "max_ms": 0.4,
                    }
                },
                "rates_per_s": {"radar_event_handler_calls": 12.0},
            }
        },
    })
    stats = client.stats()
    assert stats["latest_snapshot"]["handler_profile"]["uptime_s"] == 10.0
    assert stats["latest_snapshot"]["handler_profile"]["timings"]["radar_event_handler_total"]["p99_ms"] == 0.3
    assert stats["latest_snapshot"]["handler_profile"]["rates_per_s"]["radar_event_handler_calls"] == 12.0


def test_radar_core_client_preserves_writer_profile_in_snapshot_stats():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client._handle_outbound({
        "t": P.MSG_SNAPSHOT_RESP,
        "r": 9,
        "pl": {
            "writer_profile": {
                "queues": {
                    "normal": {"current": 2, "depth": {"p50": 1, "p95": 3, "p99": 3, "max": 4}},
                },
                "messages": {
                    "IID_STATE": {
                        "sent_total": 20,
                        "write_duration_ms": {"p50": 0.1, "p95": 0.2, "p99": 0.3, "max": 0.4},
                    }
                },
            }
        },
    })
    stats = client.stats()
    assert stats["latest_snapshot"]["writer_profile"]["queues"]["normal"]["current"] == 2
    assert stats["latest_snapshot"]["writer_profile"]["messages"]["IID_STATE"]["sent_total"] == 20


def test_radar_core_client_exposes_snapshot_observation_helpers():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client._handle_outbound({
        "t": P.MSG_SNAPSHOT_RESP,
        "r": 2,
        "pl": {
            "track_observations": [
                {"iid": 7, "icao": 0xABCDEF, "arrival_us": 12.0},
                {"iid": 8, "icao": 0x123456, "arrival_us": 13.0},
            ],
            "evidence_events": [
                {"iid": 7, "icao": 0xABCDEF, "arrival_us": 12.0, "kind": "burst_fired"},
            ],
        },
    })
    assert len(client.latest_track_observations()) == 2
    assert client.latest_track_observations(iid=7) == [{"iid": 7, "icao": 0xABCDEF, "arrival_us": 12.0}]
    assert client.latest_evidence_events(iid=7)[0]["kind"] == "burst_fired"


def test_radar_core_client_keeps_latest_full_snapshot_for_deep_helpers():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client._handle_outbound({
        "t": P.MSG_SNAPSHOT_RESP,
        "r": 2,
        "pl": {
            "snapshot_scope": "all",
            "snapshot_mode": "full",
            "track_observations": [
                {"iid": 7, "icao": 0xABCDEF, "arrival_us": 12.0},
            ],
            "evidence_events": [
                {"iid": 7, "icao": 0xABCDEF, "arrival_us": 12.0, "kind": "burst_fired"},
            ],
        },
    })
    client._handle_outbound({
        "t": P.MSG_SNAPSHOT_RESP,
        "r": 3,
        "pl": {
            "snapshot_scope": "status",
            "snapshot_mode": "status",
            "iids": {"7": {"status": "TRACKING"}},
        },
    })

    stats = client.stats()
    assert stats["latest_snapshot_scope"] == "status"
    assert stats["latest_snapshot_mode"] == "status"
    assert stats["latest_full_snapshot_age_s"] is not None
    assert stats["snapshots_received"] == 2
    assert stats["snapshots_received_by_scope"] == {"all": 1, "status": 1}
    assert client.latest_track_observations(iid=7) == [{"iid": 7, "icao": 0xABCDEF, "arrival_us": 12.0}]
    assert client.latest_evidence_events(iid=7)[0]["kind"] == "burst_fired"


def test_radar_core_client_tracks_snapshot_request_scope_stats():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    with client._stats_lock:
        client._snapshots_requested = 3
        client._snapshots_requested_by_scope["all"] = 1
        client._snapshots_requested_by_scope["status"] = 2

    stats = client.stats()
    assert stats["snapshots_requested"] == 3
    assert stats["snapshots_requested_by_scope"] == {"all": 1, "status": 2}


def test_radar_core_client_handles_snapshot_write_after_shutdown():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    wfile = io.BytesIO()
    wfile.close()

    assert client._send_snapshot_request(wfile, 0, "all") is False
    assert client._snapshot_pending == {}


def test_radar_core_client_drops_bad_decode_frame_and_recovers_on_reconnect(tmp_path):
    sock_path = str(tmp_path / "radar-core.sock")
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(sock_path)
    listener.listen(4)
    listener.settimeout(0.1)

    got_burst = threading.Event()

    def serve() -> None:
        conn1, _ = listener.accept()
        wfile1 = conn1.makefile("wb", buffering=0)
        bad_payload = (
            msgpack.packb({"t": P.MSG_HEALTH, "up": 1.0}, use_bin_type=True)
            + msgpack.packb({"t": P.MSG_HEALTH, "up": 2.0}, use_bin_type=True)
        )
        P.write_frame(wfile1, bad_payload)
        conn1.close()

        conn2, _ = listener.accept()
        wfile2 = conn2.makefile("wb", buffering=0)
        P.write_frame(wfile2, P.encode({
            "t": P.MSG_BURST_FIRED,
            "i": 3,
            "c": 0xABCDEF,
            "cu": 44.0,
            "n": 2,
            "s": None,
        }))
        got_burst.wait(1.0)
        conn2.close()

    server_thread = threading.Thread(target=serve, daemon=True)
    server_thread.start()

    callbacks: list[dict] = []
    client = RadarCoreClient(
        sock_path,
        on_burst_fired=lambda msg: (callbacks.append(msg), got_burst.set()),
        reconnect_delay_s=0.05,
    )
    client.start()
    try:
        assert got_burst.wait(2.0)
        stats = client.stats()
        assert stats["bursts_received"] == 1
        assert stats["connect_attempts"] >= 2
        assert callbacks[0]["t"] == P.MSG_BURST_FIRED
    finally:
        client.stop()
        listener.close()
        server_thread.join(timeout=1.0)


def test_positions_snapshot_exposes_live_radar_core_forwarding_fields():
    state = AircraftState()
    now = time.time()
    ac = Aircraft("ABCDEF")
    ac.lat = 51.5
    ac.lon = -0.12
    ac.altitude = 12000
    ac.alt_reliable = 2
    ac.pos_global = True
    ac.pos_reliable_odd = 2.0
    ac.pos_reliable_even = 2.0
    ac.last_pos_ts = now
    ac.last_alt_ts = now

    with state._lock:
        state._aircraft[ac.icao] = ac

    positions = state.get_positions_snapshot()

    assert len(positions) == 1
    pos = positions[0]
    assert pos["icao"] == "ABCDEF"
    assert pos["lat"] == 51.5
    assert pos["lon"] == -0.12
    assert pos["altitude"] == 12000
    assert pos["last_pos_ts"] == ac.last_pos_ts
    assert pos["last_pos_age"] <= 0.1
    assert pos["pos_confident"] is True


def test_radar_state_prefers_go_track_observations_for_live_detections():
    from radar.sweep import RadarState

    radar_state = RadarState(receiver_lat=51.5, receiver_lon=-0.12)
    radar_state.record_live_radar_detection(
        iid=1,
        icao="AAAAAA",
        arrival_us=10.0,
        df=11,
        signal_dbfs=-20.0,
        truth_lat=51.0,
        truth_lon=-1.0,
        position_age_seconds=0.5,
        association_confidence=1.0,
    )
    radar_state.update_go_burst_fired({
        "i": 2,
        "c": 0xABCDEF,
        "cu": 22.0,
        "n": 3,
        "s": -18.0,
        "la": 52.0,
        "lo": -0.5,
        "pa": 0.4,
        "df": True,
        "se": True,
    })

    detections = radar_state.get_recent_live_detections()
    assert len(detections) == 1
    assert detections[0].iid == 2
    assert detections[0].icao == "ABCDEF"
    assert detections[0].truth_lat == 52.0


def test_stage3_detection_snapshot_is_latest_fresh_immutable_and_go_authoritative():
    from radar.sweep import RadarState

    radar_state = RadarState(receiver_lat=51.5, receiver_lon=-0.12)
    now = time.time()
    radar_state.record_live_radar_detection(
        iid=1,
        icao="PYTHON",
        arrival_us=10.0,
        df=11,
        signal_dbfs=-20.0,
    )
    for arrival_us, wall_offset_s in ((30.0, -0.5), (20.0, -2.0)):
        radar_state.update_go_burst_fired({
            "i": 2,
            "c": 0xABCDEF,
            "cu": arrival_us,
            "n": 3,
            "s": -18.0,
            "df": True,
            "se": True,
        })
        radar_state._go_track_observations[-1]["wall_ts"] = now + wall_offset_s
    radar_state.update_go_burst_fired({
        "i": 3,
        "c": 0x123456,
        "cu": 40.0,
        "n": 3,
        "s": -19.0,
        "df": True,
        "se": True,
    })
    radar_state._go_track_observations[-1]["wall_ts"] = now - 60.0

    snapshot = radar_state.get_stage3_detection_snapshot(max_age_s=30.0, now_ts=now)

    assert snapshot.active_icaos == ("ABCDEF",)
    assert snapshot.get("ABCDEF", 2).arrival_us == 30.0
    assert snapshot.get("PYTHON", 1) is None
    assert snapshot.get("123456", 3) is None
    with pytest.raises(TypeError):
        snapshot.latest_by_target[("OTHER", 9)] = snapshot.get("ABCDEF", 2)


def test_radar_state_prefers_go_frame_ready_for_sweep_frame_reads():
    from radar.sweep import RadarState
    from radar.models import LiveFrameState, SweepFrameObservation

    state = RadarState()
    state._live_completed_frames[7] = []
    state._live_frame_counters[7] = 1
    state._live_frames[7] = LiveFrameState(
        ref_icao="AAAAAA",
        ref_lat=51.0,
        ref_lon=-1.0,
        ref_arrival_us=1000.0,
        observations=[
            SweepFrameObservation(
                icao="BBBBBB",
                lat=51.1,
                lon=-1.1,
                arrival_us=1100.0,
            )
        ],
        seen_icaos={"AAAAAA", "BBBBBB"},
    )

    state.update_go_frame_ready({
        "i": 7,
        "fi": 3,
        "p": 4.0,
        "rc": 0xCCCCCC,
        "rla": 52.0,
        "rlo": -0.5,
        "ra": 2000.0,
        "obs": [
            {"c": 0xDDDDDD, "la": 52.1, "lo": -0.6, "a": 2200.0, "n": 3, "pa": 0.4},
        ],
        "q": "marginal",
    })

    frames = state.get_sweep_frames(7)
    assert len(frames) == 1
    assert frames[0].frame_index == 3
    assert frames[0].ref_icao == "CCCCCC"
    assert frames[0].observations[0].icao == "DDDDDD"


def test_radar_state_go_snapshot_drives_reference_and_frame_summary_reads():
    from radar.sweep import RadarState

    state = RadarState()
    state.update_go_snapshot({
        "iids": {
            "12": {
                "iid": 12,
                "has_reference_icao": True,
                "reference_icao": 0xABCDEF,
            }
        },
        "sweep_frames": [
            {
                "iid": 12,
                "frame_index": 9,
                "period_s": 4.0,
                "ref_icao": 0xABCDEF,
                "ref_lat": 51.5,
                "ref_lon": -0.2,
                "ref_arrival_us": 12345.0,
                "quality": "good",
                "observations": [
                    {
                        "icao": 0x010203,
                        "lat": 51.6,
                        "lon": -0.25,
                        "arrival_us": 12400.0,
                        "n_replies": 2,
                        "position_age_s": 0.3,
                    }
                ],
            }
        ],
    })

    reference = state.get_reference_aircraft(12)
    assert reference["status"] == "SELECTED"
    assert reference["ref_icao"] == "ABCDEF"
    assert reference["source"] == "go_snapshot"

    summary = state.get_sweep_frame_summary_payload(12)
    assert summary["n_frames"] == 1
    assert summary["frames"][0]["frame_index"] == 9
    assert summary["frames"][0]["ref_icao"] == "ABCDEF"
    assert summary["frames"][0]["observations"][0]["icao"] == "010203"


def test_position_coalescing_latest_wins():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client.send_position_update(0xAAAAAA, 51.0, -0.1, 10000, 1000.0)
    client.send_position_update(0xAAAAAA, 51.1, -0.2, 11000, 1001.0)
    client.send_position_update(0xAAAAAA, 51.2, -0.3, 12000, 1002.0)

    stats = client.stats()
    assert stats["position_updates_seen"] == 3
    assert stats["position_updates_coalesced"] == 2
    assert stats["position_updates_pending"] == 1
    assert stats["position_updates_sent"] == 0
    assert stats["position_updates_dropped"] == 0

    with client._pending_positions_lock:
        entry = client._pending_positions[0xAAAAAA]
    assert entry[0] == 51.2
    assert entry[1] == -0.3
    assert entry[2] == 12000
    assert entry[3] == 1002.0


def test_position_coalescing_different_icaos():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client.send_position_update(0xAAAAAA, 51.0, -0.1, None, 1000.0)
    client.send_position_update(0xBBBBBB, 52.0, -1.0, 5000, 1000.0)
    client.send_position_update(0xAAAAAA, 51.5, -0.15, None, 1001.0)

    stats = client.stats()
    assert stats["position_updates_seen"] == 3
    assert stats["position_updates_coalesced"] == 1
    assert stats["position_updates_pending"] == 2

    with client._pending_positions_lock:
        assert client._pending_positions[0xAAAAAA][0] == 51.5
        assert client._pending_positions[0xBBBBBB][0] == 52.0


def test_position_independent_of_event_queue():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    for _ in range(3000):
        client.send_radar_event(123.0, 7, 0xABCDEF, None)

    stats_before = client.stats()
    drops_before = stats_before["events_dropped"]

    client.send_position_update(0xAAAAAA, 51.0, -0.1, 10000, 1000.0)
    client.send_position_update(0xBBBBBB, 52.0, -1.0, 5000, 1000.0)

    assert client.stats()["position_updates_pending"] == 2
    assert client.stats()["position_updates_seen"] == 2
    assert client.stats()["position_updates_dropped"] == 0


def test_radar_event_enqueue_counters_increment():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client.send_radar_event(123.0, 7, 0xABCDEF, None)

    stats = client.stats()
    assert stats["radar_events_seen_total"] == 1
    assert stats["radar_events_queued_total"] == 1
    assert stats["radar_events_sent_total"] == 0
    assert stats["radar_events_dropped_total"] == 0
    assert stats["event_queue_depth_current"] == 1


def test_radar_event_drop_increments_drop_counters_and_attribution():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client._send_queue = queue.Queue(maxsize=1)
    client.send_radar_event(100.0, 4, 0xAAAAAA, None)
    client.send_radar_event(101.0, 9, 0xBBBBBB, None)

    stats = client.stats()
    assert stats["radar_events_seen_total"] == 2
    assert stats["radar_events_queued_total"] == 1
    assert stats["radar_events_dropped_total"] == 1
    assert stats["events_dropped"] == 1
    assert stats["dropped_by_iid"][9] == 1
    assert stats["dropped_by_df_type"]["df11"] == 1
    assert stats["dropped_sample_count"] == 1


def test_config_update_counters_are_separate():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client.send_config_update("RADAR_DIAGNOSTICS", True)

    stats = client.stats()
    assert stats["config_updates_seen_total"] == 1
    assert stats["config_updates_queued_total"] == 1
    assert stats["config_updates_sent_total"] == 0
    assert stats["config_updates_dropped_total"] == 0
    assert stats["radar_events_seen_total"] == 0


def test_radar_event_batch_encode_item_uses_batch_frame():
    payload = RadarCoreClient._encode_item((
        "radar_event_batch",
        [
            ("radar_event", 100.0, 7, 0xABCDEF, None, 1.0, "df11"),
            ("radar_event", 101.0, 7, 0xABCDE0, -22.5, 1.1, "df11"),
        ],
        0.75,
    ))
    msg = P.dispatch(payload)
    assert msg["t"] == P.MSG_RADAR_EVENT_BATCH
    assert msg["n"] == 2
    assert [event["i"] for event in msg["e"]] == [7, 7]
    assert [event["a"] for event in msg["e"]] == [100.0, 101.0]


def test_collect_radar_event_batch_stops_before_config_update():
    client = RadarCoreClient("/tmp/unused-radar-core.sock", radar_event_batch_max=8, radar_event_batch_wait_s=0.01)
    first = ("radar_event", 100.0, 7, 0xAAAAAA, None, 1.0, "df11")
    client._send_queue.put_nowait(("radar_event", 101.0, 7, 0xAAAAAB, None, 1.1, "df11"))
    client._send_queue.put_nowait(("config_update", "RADAR_DIAGNOSTICS", True, 1.2))

    batch_items, pending_item, _wait_ms = client._collect_radar_event_batch(first)

    assert [item[2] for item in batch_items] == [7, 7]
    assert len(batch_items) == 2
    assert pending_item[0] == "config_update"


def test_collect_radar_event_batch_honors_batch_size_cap():
    client = RadarCoreClient("/tmp/unused-radar-core.sock", radar_event_batch_max=2, radar_event_batch_wait_s=0.01)
    first = ("radar_event", 100.0, 7, 0xAAAAAA, None, 1.0, "df11")
    client._send_queue.put_nowait(("radar_event", 101.0, 8, 0xAAAAAB, None, 1.1, "df11"))
    client._send_queue.put_nowait(("radar_event", 102.0, 9, 0xAAAAAC, None, 1.2, "df11"))

    batch_items, pending_item, _wait_ms = client._collect_radar_event_batch(first)

    assert len(batch_items) == 2
    assert pending_item is None
    assert client._send_queue.qsize() == 1


def test_collect_radar_event_batch_honors_time_budget():
    client = RadarCoreClient("/tmp/unused-radar-core.sock", radar_event_batch_max=8, radar_event_batch_wait_s=0.001)
    first = ("radar_event", 100.0, 7, 0xAAAAAA, None, 1.0, "df11")
    client._send_queue.put_nowait(("radar_event", 101.0, 8, 0xAAAAAB, None, 1.1, "df11"))
    client._send_queue.put_nowait(("radar_event", 102.0, 9, 0xAAAAAC, None, 1.2, "df11"))
    monotonic_values = iter([10.0, 10.0, 10.0015, 10.0020])

    with patch("radar_core.client.time.monotonic", side_effect=lambda: next(monotonic_values)):
        batch_items, pending_item, wait_ms = client._collect_radar_event_batch(first)

    assert len(batch_items) == 2
    assert pending_item is None
    assert wait_ms >= 1.0
    assert client._send_queue.qsize() == 1


def test_collect_raw_beast_batch_coalesces_multiple_input_batches_preserving_order():
    client = RadarCoreClient(
        "/tmp/unused-radar-core.sock",
        raw_shadow_batch_max_frames=5,
        raw_shadow_batch_wait_s=0.01,
    )
    first = ("raw_beast_frame_batch", [(b"a", 1, 1), (b"b", 2, 2)], 1.0)
    client._raw_shadow_queue.put_nowait(("raw_beast_frame_batch", [(b"c", 3, 3), (b"d", 4, 4)], 1.1))
    client._raw_shadow_queue.put_nowait(("raw_beast_frame_batch", [(b"e", 5, 5), (b"f", 6, 6)], 1.2))
    with client._stats_lock:
        client._raw_shadow_frames_pending = 6

    frames, _wait_ms, oldest_enqueue = client._collect_raw_beast_batch(first)

    assert oldest_enqueue == 1.0
    assert frames == [(b"a", 1, 1), (b"b", 2, 2), (b"c", 3, 3), (b"d", 4, 4), (b"e", 5, 5)]
    assert client._raw_shadow_queue.qsize() == 1
    remainder = client._raw_shadow_queue.get_nowait()
    assert remainder[1] == [(b"f", 6, 6)]


def test_record_send_metrics_tracks_raw_shadow_batch_stats():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    with client._stats_lock:
        client._raw_shadow_frames_pending = 2
        old_enqueue = time.monotonic() - 0.250
        client._record_send_metrics_locked((
            "raw_beast_frame_batch",
            [(b"a", 1, 1), (b"b", 2, 2)],
            old_enqueue,
            1.5,
        ))

    stats = client.stats()
    assert stats["raw_beast_frames_sent_total"] == 2
    assert stats["raw_beast_batch_size_p50"] == 2
    assert stats["raw_beast_enqueue_to_send_age_ms_p50"] >= 200.0
    assert stats["raw_beast_queue_depth_frames_current"] == 0


def test_record_send_metrics_tracks_batch_stats_and_order():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    old_enqueue = time.monotonic() - 0.250
    batch_item = (
        "radar_event_batch",
        [
            ("radar_event", 100.0, 7, 0xAAAAAA, None, old_enqueue, "df11"),
            ("radar_event", 101.0, 7, 0xAAAAAB, None, old_enqueue + 0.010, "df11"),
        ],
        0.75,
    )

    with client._stats_lock:
        client._record_send_metrics_locked(batch_item)

    stats = client.stats()
    assert stats["radar_events_sent_total"] == 2
    assert stats["radar_event_batch_size_p50"] == 2
    assert stats["radar_event_batch_wait_ms_p50"] == 0.75
    assert stats["event_enqueue_to_send_age_ms_p95"] >= 200.0


def test_sender_batches_radar_events_into_framed_batch_payload():
    batch_payload = RadarCoreClient._encode_item((
        "radar_event_batch",
        [
            ("radar_event", 100.0, 7, 0xAAAAAA, None, 1.0, "df11"),
            ("radar_event", 101.0, 8, 0xAAAAAB, None, 1.1, "df11"),
        ],
        0.5,
    ))
    wire = io.BytesIO()
    P.write_frame(wire, batch_payload)
    wire.seek(0)
    msg = P.dispatch(P.read_frame(wire))
    assert msg["t"] == P.MSG_RADAR_EVENT_BATCH
    assert [event["a"] for event in msg["e"]] == [100.0, 101.0]


def test_sender_prioritises_positions_before_event_batch():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client.send_position_update(0xBBBBBB, 51.5, -0.12, 35000, 1_700_000_000.0)

    wire = io.BytesIO()
    sent = client._drain_pending_positions(wire, generation=1)
    assert sent == 1

    batch_payload = RadarCoreClient._encode_item((
        "radar_event_batch",
        [
            ("radar_event", 100.0, 7, 0xAAAAAA, None, 1.0, "df11"),
            ("radar_event", 101.0, 7, 0xAAAAAB, None, 1.1, "df11"),
        ],
        0.5,
    ))
    P.write_frame(wire, batch_payload)
    wire.seek(0)

    first = P.dispatch(P.read_frame(wire))
    second = P.dispatch(P.read_frame(wire))
    assert first["t"] == P.MSG_POSITION_UPDATE
    assert second["t"] == P.MSG_RADAR_EVENT_BATCH


def test_next_send_item_prefers_primary_over_raw_shadow():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client._raw_shadow_queue.put_nowait(("raw_beast_frame_batch", [(b"a", 1, 1)], 1.0))
    client._send_queue.put_nowait(("config_update", "RADAR_DIAGNOSTICS", True, 1.2))

    item = client._next_send_item()

    assert item[0] == "config_update"
    assert client._raw_shadow_queue.qsize() == 1


def test_raw_shadow_is_suppressed_before_primary_when_primary_queue_under_pressure():
    client = RadarCoreClient(
        "/tmp/unused-radar-core.sock",
        raw_shadow_primary_queue_suppress_depth=1,
    )
    client.send_radar_event(100.0, 7, 0xAAAAAA, None)
    client.send_raw_beast_frame_batch([(b"a", 1, 1), (b"b", 2, 2)])

    stats = client.stats()
    assert stats["radar_events_queued_total"] == 1
    assert stats["raw_beast_frames_queued_total"] == 0
    assert stats["raw_beast_frames_dropped_total"] == 2
    assert stats["raw_beast_throttled_total"] == 2
    assert stats["raw_beast_primary_backpressure_suppression_total"] == 2
    assert stats["raw_beast_drop_reasons"]["primary_backpressure"] == 2


def test_raw_shadow_rate_limit_increments_throttle_counters():
    client = RadarCoreClient(
        "/tmp/unused-radar-core.sock",
        raw_shadow_max_frames_per_s=2,
    )
    client.send_raw_beast_frame_batch([(b"a", 1, 1), (b"b", 2, 2)])
    client.send_raw_beast_frame_batch([(b"c", 3, 3)])

    stats = client.stats()
    assert stats["raw_beast_frames_queued_total"] == 2
    assert stats["raw_beast_frames_dropped_total"] == 1
    assert stats["raw_beast_throttled_total"] == 1
    assert stats["raw_beast_drop_reasons"]["rate_limited"] == 1


def test_sender_does_not_batch_config_update_with_radar_events():
    client = RadarCoreClient("/tmp/unused-radar-core.sock", radar_event_batch_max=8, radar_event_batch_wait_s=0.01)
    first = ("radar_event", 100.0, 7, 0xAAAAAA, None, 1.0, "df11")
    client._send_queue.put_nowait(("radar_event", 101.0, 7, 0xAAAAAB, None, 1.1, "df11"))
    client._send_queue.put_nowait(("config_update", "RADAR_DIAGNOSTICS", True, 1.2))

    batch_items, pending_item, batch_wait_ms = client._collect_radar_event_batch(first)
    batch_payload = RadarCoreClient._encode_item(("radar_event_batch", batch_items, batch_wait_ms))
    config_payload = RadarCoreClient._encode_item(pending_item)

    wire = io.BytesIO()
    P.write_frame(wire, batch_payload)
    P.write_frame(wire, config_payload)
    wire.seek(0)

    first_msg = P.dispatch(P.read_frame(wire))
    second_msg = P.dispatch(P.read_frame(wire))
    assert first_msg["t"] == P.MSG_RADAR_EVENT_BATCH
    assert second_msg["t"] == P.MSG_CONFIG_UPDATE
    assert len(first_msg["e"]) == 2


def test_enqueue_to_send_age_uses_enqueue_timestamp():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    with client._stats_lock:
        old_enqueue = time.monotonic() - 0.250
        client._record_send_metrics_locked(("radar_event", 100.0, 7, 0xABCDEF, None, old_enqueue, "df11"))

    stats = client.stats()
    assert stats["radar_events_sent_total"] == 1
    assert stats["event_enqueue_to_send_age_ms_p50"] >= 200.0
    assert stats["event_enqueue_to_send_age_ms_max"] >= stats["event_enqueue_to_send_age_ms_p50"]


def test_queue_depth_samples_are_bounded():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client._send_queue = queue.Queue(maxsize=1)
    with client._stats_lock:
        for _ in range(5000):
            client._sample_event_queue_depth_locked()

    assert len(client._event_queue_depth_samples) <= 4096


def test_drop_attribution_recent_top_n_is_bounded():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client._send_queue = queue.Queue(maxsize=1)
    client.send_radar_event(0.0, 1, 0xAAAAAA, None)
    for iid in range(2, 20):
        client.send_radar_event(float(iid), iid, 0xAAAAAA + iid, None)

    stats = client.stats()
    assert stats["dropped_sample_count"] == 18
    assert len(stats["dropped_recent_iids_top_n"]) <= 8
    assert stats["dropped_unknown_iid_count"] == 0


def test_stats_include_drop_policy():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    assert client.stats()["event_drop_policy"] == "drop_newest_on_full"


def test_event_queue_drops_do_not_affect_pending_positions():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    for _ in range(3000):
        client.send_radar_event(123.0, 7, 0xABCDEF, None)

    for i in range(10):
        client.send_position_update(0x100000 + i, 51.0 + i * 0.01, -0.1, 1000 + i * 100, 1000.0)

    stats = client.stats()
    assert stats["position_updates_seen"] == 10
    assert stats["position_updates_pending"] == 10
    assert stats["position_updates_dropped"] == 0
    assert stats["events_dropped"] > 0


def test_pending_position_map_is_bounded():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")

    for i in range(150):
        client.send_position_update(0x100000 + i, 51.0, -0.1, 10000, 1000.0 + i * 0.001)

    assert client.stats()["position_updates_seen"] == 150
    assert client.stats()["position_updates_pending"] == 150
    assert client.stats()["position_updates_coalesced"] == 0

    for i in range(150):
        client.send_position_update(0x100000 + i, 51.5, -0.15, 11000, 1001.0)

    stats2 = client.stats()
    assert stats2["position_updates_seen"] == 300
    assert stats2["position_updates_coalesced"] == 150
    assert stats2["position_updates_pending"] == 150


def test_stats_reports_coalesced_and_pending():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client.send_position_update(0xAAAAAA, 51.0, -0.1, None, 1000.0)
    client.send_position_update(0xAAAAAA, 51.1, -0.2, None, 1001.0)
    client.send_position_update(0xBBBBBB, 52.0, -1.0, 5000, 1000.0)

    stats = client.stats()
    assert "position_updates_seen" in stats
    assert "position_updates_coalesced" in stats
    assert "position_updates_sent" in stats
    assert "position_updates_dropped" in stats
    assert "position_updates_pending" in stats
    assert "position_updates_pending_max" in stats
    assert "sender_loop_errors" in stats

    assert stats["position_updates_seen"] == 3
    assert stats["position_updates_coalesced"] == 1
    assert stats["position_updates_sent"] == 0
    assert stats["position_updates_pending"] == 2


def test_frame_ready_output_config_is_sent_for_each_connection_generation():
    client = RadarCoreClient(
        "/tmp/unused-radar-core.sock",
        frame_ready_output_enabled=False,
    )
    wire = io.BytesIO()

    assert client._send_frame_ready_output_config(wire, generation=1) is True
    assert client._send_frame_ready_output_config(wire, generation=2) is True

    wire.seek(0)
    messages = [
        P.dispatch(P.read_frame(wire)),
        P.dispatch(P.read_frame(wire)),
    ]
    assert messages == [
        {
            "t": P.MSG_CONFIG_UPDATE,
            "k": "FRAME_READY_OUTPUT_ENABLED",
            "v": False,
        },
        {
            "t": P.MSG_CONFIG_UPDATE,
            "k": "FRAME_READY_OUTPUT_ENABLED",
            "v": False,
        },
    ]
    assert client.stats()["frame_ready_output_configs_sent_total"] == 2


def test_connection_configs_include_operational_owner_for_each_generation():
    client = RadarCoreClient(
        "/tmp/unused-radar-core.sock",
        frame_ready_output_enabled=False,
        operational_refiner_enabled=True,
    )
    wire = io.BytesIO()

    assert client._send_connection_configs(wire, generation=1) is True
    assert client._send_connection_configs(wire, generation=2) is True

    wire.seek(0)
    messages = [
        P.dispatch(P.read_frame(wire))
        for _ in range(4)
    ]
    assert messages == [
        {"t": P.MSG_CONFIG_UPDATE, "k": "FRAME_READY_OUTPUT_ENABLED", "v": False},
        {"t": P.MSG_CONFIG_UPDATE, "k": "OPERATIONAL_REFINER_ENABLED", "v": True},
        {"t": P.MSG_CONFIG_UPDATE, "k": "FRAME_READY_OUTPUT_ENABLED", "v": False},
        {"t": P.MSG_CONFIG_UPDATE, "k": "OPERATIONAL_REFINER_ENABLED", "v": True},
    ]
    stats = client.stats()
    assert stats["frame_ready_output_configs_sent_total"] == 2
    assert stats["operational_refiner_configs_sent_total"] == 2


def test_drain_pending_positions_sends_to_wire(tmp_path):
    sock_path = str(tmp_path / "radar-core.sock")
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(sock_path)
    listener.listen(4)
    listener.settimeout(2.0)

    received_payloads: list[dict] = []
    stop = threading.Event()

    def serve() -> None:
        try:
            conn, _ = listener.accept()
        except OSError:
            return
        rfile = conn.makefile("rb", buffering=0)
        wfile = conn.makefile("wb", buffering=0)
        while not stop.is_set():
            try:
                payload = P.read_frame(rfile)
                msg = P.dispatch(payload)
                if msg.get("t") == P.MSG_SNAPSHOT_REQ:
                    P.write_frame(wfile, P.encode({
                        "t": P.MSG_SNAPSHOT_RESP,
                        "r": msg.get("r", 0),
                        "pl": {},
                    }))
                else:
                    received_payloads.append(msg)
            except (OSError, EOFError):
                break
        conn.close()

    server_thread = threading.Thread(target=serve, daemon=True)
    server_thread.start()

    client = RadarCoreClient(sock_path, reconnect_delay_s=0.05)
    client.start()
    try:
        assert client.wait_until_connected(timeout_s=2.0)
        client.send_position_update(0xAAAAAA, 51.5, -0.12, 35000, 1_700_000_000.0)
        client.send_position_update(0xAAAAAA, 51.6, -0.13, 35100, 1_700_000_001.0)

        deadline = time.time() + 3.0
        while time.time() < deadline:
            if client.stats()["position_updates_sent"] >= 1:
                break
            time.sleep(0.05)

        stats = client.stats()
        assert stats["position_updates_seen"] == 2
        assert stats["position_updates_coalesced"] == 1
        assert stats["position_updates_sent"] >= 1
        assert stats["position_updates_dropped"] == 0
        assert stats["position_updates_pending"] == 0
    finally:
        client.stop()
        stop.set()
        listener.close()
        server_thread.join(timeout=1.0)


def test_drain_sends_latest_position_only(tmp_path):
    sock_path = str(tmp_path / "radar-core.sock")
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(sock_path)
    listener.listen(4)
    listener.settimeout(2.0)

    position_msgs: list[dict] = []
    stop = threading.Event()

    def serve() -> None:
        try:
            conn, _ = listener.accept()
        except OSError:
            return
        rfile = conn.makefile("rb", buffering=0)
        wfile = conn.makefile("wb", buffering=0)
        while not stop.is_set():
            try:
                payload = P.read_frame(rfile)
                msg = P.dispatch(payload)
                if msg.get("t") == P.MSG_SNAPSHOT_REQ:
                    P.write_frame(wfile, P.encode({
                        "t": P.MSG_SNAPSHOT_RESP,
                        "r": msg.get("r", 0),
                        "pl": {},
                    }))
                elif msg.get("t") == P.MSG_POSITION_UPDATE:
                    position_msgs.append(msg)
            except (OSError, EOFError):
                break
        conn.close()

    server_thread = threading.Thread(target=serve, daemon=True)
    server_thread.start()

    client = RadarCoreClient(sock_path, reconnect_delay_s=0.05)
    client.start()
    try:
        assert client.wait_until_connected(timeout_s=2.0)
        client.send_position_update(0xAAAAAA, 51.0, -0.1, 10000, 1000.0)
        client.send_position_update(0xAAAAAA, 51.5, -0.2, 11000, 1001.0)
        client.send_position_update(0xAAAAAA, 52.0, -0.3, 12000, 1002.0)
        client.send_position_update(0xBBBBBB, 53.0, -1.0, 5000, 1000.0)

        deadline = time.time() + 5.0
        while time.time() < deadline:
            if position_msgs:
                break
            time.sleep(0.05)

        assert len(position_msgs) <= 2
        assert len(position_msgs) >= 1

        aaaa_msgs = [m for m in position_msgs if m["c"] == 0xAAAAAA]
        assert len(aaaa_msgs) <= 1
        if aaaa_msgs:
            assert aaaa_msgs[0]["la"] == 52.0
            assert aaaa_msgs[0]["lo"] == -0.3

        assert client.stats()["position_updates_sent"] >= 1
        assert client.stats()["position_updates_coalesced"] >= 2
    finally:
        client.stop()
        stop.set()
        listener.close()
        server_thread.join(timeout=1.0)

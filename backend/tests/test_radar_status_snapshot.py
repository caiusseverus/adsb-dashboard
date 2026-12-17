"""Status aggregates a snapshot, never live diagnostic buffers."""
from collections import deque
import threading
from types import SimpleNamespace

from radar_core import client as radar_client


def test_status_keeps_counter_labels_and_frozen_samples_while_ingress_can_write(monkeypatch):
    client = radar_client.RadarCoreClient("/unused")
    client.send_position_update(1, 52, 1, 31000, 995)
    wall = [1000.0]
    monkeypatch.setattr(radar_client, "time", SimpleNamespace(time=lambda: wall[0]))

    def outbound(label, frames, byte_count, received_at, decode, handle):
        client._outbound_frames_received[label] = frames
        client._outbound_bytes_received[label] = byte_count
        client._outbound_last_received_ts[label] = received_at
        client._outbound_decode_ms_samples[label] = deque(decode)
        client._outbound_handler_ms_samples[label] = deque(handle)

    with client._stats_lock:
        outbound("TYPE_123", 3, 30, 996.1234, [0.5, 0.1], [0.8, 0.2])
        outbound("HEALTH", 4, 40, 995.2, [0.3, 0.1], [1.8, 0.2])
        client._snapshot_rtt_ms_samples.extend([1.2, 5.4, 0.8])
        client._latest_health = {"loaded": True}
        client._latest_health_ts = 991.2
        client._latest_snapshot = {"request_id": 3}
        client._latest_snapshot_ts = 993.0
        client._latest_snapshot_scope = "status"
        client._latest_snapshot_mode = "base"
        client._latest_full_snapshot_ts = 990.0
        client._snapshots_received_by_scope["status"] = 4
        for iid in (8, 7, 7, 8, 4, None):
            client._record_drop_attribution_locked(iid, "df11")

    reducing = threading.Event()
    release = threading.Event()
    received = []
    errors = []
    original = radar_client._int_percentile_summary

    def pause(samples):
        if threading.current_thread() is reader:
            reducing.set()
            assert release.wait(3)
        return original(samples)

    def read():
        try:
            received.append(client.stats())
        except Exception as e:
            errors.append(e)

    reader = threading.Thread(target=read, daemon=True)
    monkeypatch.setattr(radar_client, "_int_percentile_summary", pause)
    reader.start()
    try:
        assert reducing.wait(1)
        assert client._stats_lock.acquire(timeout=1)
        try:
            wall[0] += 12
            client._outbound_frames_received["HEALTH"] += 1
            client._outbound_bytes_received["HEALTH"] += 10
            client._outbound_last_received_ts["HEALTH"] = wall[0]
            client._outbound_decode_ms_samples["HEALTH"].append(80.0)
            client._outbound_handler_ms_samples["HEALTH"].append(90.0)
            outbound("BURST_FIRED", 1, 15, wall[0], [0.6], [0.7])
            client._snapshot_rtt_ms_samples.append(1000)
            client._latest_health = {"loaded": False}
            client._latest_health_ts = wall[0]
            client._snapshots_received_by_scope["status"] += 1
            client._record_drop_attribution_locked(4, "df11")
        finally:
            client._stats_lock.release()
        assert reader.is_alive()
    finally:
        release.set()
        reader.join(1)

    assert not reader.is_alive() and not errors
    before, = received
    assert before["position_updates_pending"] == 1
    assert before["position_updates_pending_limit"] == 10000
    assert before["position_upserts_refused_capacity"] == 0
    assert before["send_queue_depth"] == before["event_queue_depth_current"] == 0
    assert before["snapshot_rtt_ms"] == {"p50": 1.2, "p95": 5.4, "max": 5.4}
    assert before["snapshots_received_by_scope"] == {"status": 4}
    assert before["latest_health"] == {"loaded": True} and before["latest_health_age_s"] == 8.8
    assert before["latest_snapshot"] == {"request_id": 3} and before["latest_snapshot_age_s"] == 7.0
    assert before["latest_snapshot_scope"] == "status" and before["latest_snapshot_mode"] == "base"
    assert before["latest_full_snapshot_age_s"] == 10.0
    assert list(before["outbound_receive"]) == ["HEALTH", "TYPE_123"]
    assert before["outbound_receive"]["HEALTH"] == {
        "frames_total": 4, "bytes_total": 40,
        "decode_ms": {"p50": 0.3, "p95": 0.3, "max": 0.3},
        "handler_ms": {"p50": 1.8, "p95": 1.8, "max": 1.8},
        "last_received_age_s": 4.8,
    }
    assert before["outbound_receive"]["TYPE_123"]["last_received_age_s"] == 3.877
    assert list(before["dropped_by_iid"]) == [4, 7, 8]
    assert before["dropped_by_df_type"] == {"df11": 6}
    assert before["dropped_recent_iids_top_n"] == [
        {"iid": 8, "drops": 2}, {"iid": 7, "drops": 2}, {"iid": 4, "drops": 1},
    ]
    assert before["dropped_sample_count"] == 6 and before["dropped_unknown_iid_count"] == 1

    after = client.stats()
    assert list(after["outbound_receive"]) == ["BURST_FIRED", "HEALTH", "TYPE_123"]
    health = after["outbound_receive"]["HEALTH"]
    assert health["frames_total"] == 5 and health["bytes_total"] == 50
    assert health["decode_ms"]["max"] == 80.0 and health["handler_ms"]["max"] == 90.0
    assert after["snapshot_rtt_ms"]["max"] == 1000
    assert after["snapshots_received_by_scope"] == {"status": 5}
    assert after["dropped_by_df_type"] == {"df11": 7}

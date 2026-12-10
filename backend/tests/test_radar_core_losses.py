import io
from unittest.mock import patch

from radar_core.client import RadarCoreClient
from radar_core.losses import event_losses, worker_load


def test_event_losses_total_counts_radar_events_only():
    losses = event_losses(
        decoder_queue_drops=5,
        radar_queue_drops=14_275,
        client_stats={
            "radar_events_dropped_total": 7,
            "radar_events_write_failed_total": 3,
            "latest_health": {"sbs": 10.0, "dc": 2},
        },
    )
    assert losses == {
        "radar_events_total": 14_285,
        "decoder_queue_messages": 5,
        "radar_queue_events": 14_275,
        "client_queue_events": 7,
        "client_write_events": 3,
        "solver_queue_frames": 2,
    }


def test_worker_load_reports_busy_share():
    load = worker_load({
        "latest_health": {"up": 100.0, "sbs": 71.0, "qd": 4, "dc": 1},
        "latest_health_age_s": 3.0,
    })
    assert load == {
        "solver_busy_s": 71.0,
        "solver_busy_share": 0.71,
        "solver_queue_depth": 4,
        "solver_frames_dropped": 1,
        "uptime_s": 100.0,
        "health_age_s": 3.0,
    }


def test_old_worker_or_no_health_is_unknown_not_zero():
    # Workers without the busy counter always sent qd=0 and dc=0.
    for stats in ({}, {"latest_health": None}, {"latest_health": {"up": 50.0, "qd": 0, "dc": 0}}):
        load = worker_load(stats)
        assert load["solver_busy_share"] is None
        assert load["solver_queue_depth"] is None
        assert load["solver_frames_dropped"] is None
        assert event_losses(0, 0, stats)["solver_queue_frames"] is None


def _run_one_failed_send(client):
    """Run the sender loop until its first write fails."""
    def fail(_wfile, _payload):
        client._stop_event.set()
        raise OSError("broken pipe")

    with (
        patch.object(client, "_ensure_connection", return_value=(1, None, io.BytesIO())),
        patch.object(client, "_send_connection_configs", return_value=True),
        patch.object(client, "_send_snapshot_request", return_value=True),
        patch("radar_core.client.P.write_frame", side_effect=fail),
    ):
        client._sender_loop()


def test_failed_batch_write_is_counted():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    for i in range(4):
        client.send_radar_event(1000.0 + i, 7, 0xABCDEF, None)
    _run_one_failed_send(client)
    stats = client.stats()
    assert stats["radar_events_write_failed_total"] == 4
    assert stats["radar_events_sent_total"] == 0
    assert stats["radar_events_dropped_total"] == 0


def test_failed_config_write_is_counted_separately():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client.send_config_update("IID_BASE_PERIOD_S:7", 4.0)
    _run_one_failed_send(client)
    stats = client.stats()
    assert stats["config_updates_write_failed_total"] == 1
    assert stats["radar_events_write_failed_total"] == 0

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
            "latest_health": {"wlo": 9},
        },
    )
    assert losses == {
        "radar_events_total": 14_285,
        "decoder_queue_messages": 5,
        "radar_queue_events": 14_275,
        "client_queue_events": 7,
        "client_write_events": 3,
        "worker_output_messages": 9,
    }


def test_worker_output_losses_are_unknown_until_reported():
    assert event_losses(0, 0, {"latest_health": None})["worker_output_messages"] is None
    assert event_losses(0, 0, {"latest_health": {"up": 5.0}})["worker_output_messages"] is None


def test_worker_load_reports_uptime_and_health_age():
    assert worker_load({"latest_health": {"up": 100.0}, "latest_health_age_s": 3.0}) == {
        "uptime_s": 100.0,
        "health_age_s": 3.0,
    }
    assert worker_load({}) == {"uptime_s": None, "health_age_s": None}


def _run_one_failed_send(client):
    """Run the sender loop until its first write fails."""
    client._connected.set()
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

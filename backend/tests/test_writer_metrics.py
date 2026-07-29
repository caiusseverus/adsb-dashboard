from radar_core.writer_metrics import project_writer_profile


def test_writer_profile_projection_preserves_zero_alias_values():
    projected = project_writer_profile(
        {
            "queues": {
                "normal": {"current": 0},
                "high": {"current": 0},
                "low": {"current": 0},
            },
            "writer_low_priority_starved_count": 0,
            "writer_status_coalesced_count": 0,
            "writer_status_superseded_count": 0,
            "writer_status_age_p50": 0,
            "writer_status_age_p95": 0,
            "writer_status_age_max": 0,
            "writer_status_write_count": 0,
            "writer_full_snapshot_write_count": 0,
            "writer_full_snapshot_skipped_count": 0,
            "writer_full_snapshot_count": 0,
            "writer_full_snapshot_inflight": False,
            "writer_priority_service_counts": {"high": 0, "normal": 0, "low": 0},
            "writer_age_promotions": 0,
            "writer_quota_promotions": 0,
            "burst_fired_batches_written": 0,
            "burst_fired_batch_events_written": 0,
            "burst_fired_batch_size_p50": 0,
            "burst_fired_batch_size_p95": 0,
            "burst_fired_batch_size_max": 0,
            "burst_fired_batch_wait_ms_p50": 0,
            "burst_fired_batch_wait_ms_p95": 0,
            "burst_fired_single_written": 0,
            "normal_queue_depth": 0,
            "normal_queue_oldest_age_ms": 0,
        }
    )

    assert projected is not None
    assert projected["writer_low_priority_starved_count"] == 0
    assert projected["writer_status_coalesced_count"] == 0
    assert projected["writer_full_snapshot_inflight"] is False
    assert projected["writer_priority_service_counts"]["normal"] == 0
    assert projected["writer_age_promotions"] == 0
    assert projected["writer_quota_promotions"] == 0
    assert projected["burst_fired_batches_written"] == 0
    assert projected["burst_fired_batch_events_written"] == 0
    assert projected["burst_fired_single_written"] == 0
    assert projected["normal_queue_depth"] == 0


def test_writer_profile_projection_degrades_gracefully_when_aliases_missing():
    projected = project_writer_profile({"queues": {"normal": {"current": 2}}})

    assert projected == {"queues": {"normal": {"current": 2}}}
    assert project_writer_profile(None) is None
    assert project_writer_profile({}) is None


def test_writer_profile_projection_exposes_lightweight_message_counts():
    projected = project_writer_profile(
        {
            "queues": {"normal": {"current": 4}},
            "messages": {
                "BURST_FIRED": {
                    "enqueued_total": 100,
                    "started_total": 98,
                    "sent_total": 97,
                    "dropped_total": 1,
                    "skipped_total": 2,
                    "coalesced_total": 0,
                    "bytes_total": 18430,
                    "write_duration_ms": {"p95": 0.2},
                },
                "IID_STATE": {
                    "sent_total": 20,
                    "dropped_total": 0,
                    "size_bytes": {"p95": 900},
                },
            },
        }
    )

    assert projected is not None
    assert projected["messages"]["BURST_FIRED"] == {
        "enqueued_total": 100,
        "started_total": 98,
        "sent_total": 97,
        "dropped_total": 1,
        "skipped_total": 2,
        "coalesced_total": 0,
        "bytes_total": 18430,
    }
    assert projected["messages"]["IID_STATE"] == {
        "sent_total": 20,
        "dropped_total": 0,
    }
    assert "write_duration_ms" not in projected["messages"]["BURST_FIRED"]


def test_writer_profile_projection_preserves_deep_message_metrics_when_enabled():
    messages = {
        "SNAPSHOT_RESP:status": {
            "sent_total": 3,
            "write_duration_ms": {"p95": 1.5},
        }
    }

    projected = project_writer_profile(
        {"queues": {"low": {"current": 0}}, "messages": messages},
        include_deep_messages=True,
    )

    assert projected is not None
    assert projected["messages"] == messages

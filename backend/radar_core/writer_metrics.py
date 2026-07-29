"""Projection helpers for radar-core writer observability."""

from __future__ import annotations

from typing import Any


WRITER_PROFILE_ALIAS_KEYS = (
    "writer_low_priority_starved_count",
    "writer_status_coalesced_count",
    "writer_status_superseded_count",
    "writer_status_age_ms",
    "writer_status_age_p50",
    "writer_status_age_p95",
    "writer_status_age_max",
    "writer_status_write_count",
    "writer_full_snapshot_write_count",
    "writer_full_snapshot_skipped",
    "writer_full_snapshot_skipped_count",
    "writer_full_snapshot_count",
    "writer_full_snapshot_inflight",
    "writer_priority_service_counts",
    "writer_age_promotions",
    "writer_quota_promotions",
    "burst_fired_batches_written",
    "burst_fired_batch_events_written",
    "burst_fired_batch_size_p50",
    "burst_fired_batch_size_p95",
    "burst_fired_batch_size_max",
    "burst_fired_batch_wait_ms_p50",
    "burst_fired_batch_wait_ms_p95",
    "burst_fired_single_written",
    "normal_queue_depth",
    "normal_queue_oldest_age_ms",
    "backlog",
)

WRITER_MESSAGE_COUNT_KEYS = (
    "enqueued_total",
    "started_total",
    "sent_total",
    "dropped_total",
    "skipped_total",
    "coalesced_total",
    "superseded_total",
    "bytes_total",
)


def _project_writer_message_counts(messages: Any) -> dict[str, dict[str, Any]]:
    if not isinstance(messages, dict):
        return {}
    projected: dict[str, dict[str, Any]] = {}
    for label, metrics in messages.items():
        if not isinstance(metrics, dict):
            continue
        counts = {
            key: metrics[key]
            for key in WRITER_MESSAGE_COUNT_KEYS
            if key in metrics
        }
        if counts:
            projected[str(label)] = counts
    return projected


def project_writer_profile(
    latest_writer_profile: Any,
    *,
    include_deep_messages: bool = False,
) -> dict[str, Any] | None:
    if not isinstance(latest_writer_profile, dict) or not latest_writer_profile:
        return None

    writer_profile: dict[str, Any] = {
        "queues": dict(latest_writer_profile.get("queues") or {}),
    }
    for key in WRITER_PROFILE_ALIAS_KEYS:
        if key in latest_writer_profile:
            writer_profile[key] = latest_writer_profile[key]

    messages = latest_writer_profile.get("messages")
    if include_deep_messages:
        if isinstance(messages, dict):
            writer_profile["messages"] = dict(messages)
    else:
        message_counts = _project_writer_message_counts(messages)
        if message_counts:
            writer_profile["messages"] = message_counts

    return writer_profile

"""Where radar data can be lost between the receiver, the Go worker and back.

Kept free of process state so main.py can pass in its own queue counters.
"""


def event_losses(decoder_queue_drops: int, radar_queue_drops: int, client_stats: dict) -> dict:
    """Cumulative losses per stage, from the backend's start.

    The stages count different things, so only radar events are totalled.
    worker_output_messages counts from the worker's start, and is None until
    the worker reports it.
    """
    client_queue = int(client_stats.get("radar_events_dropped_total", 0))
    client_write = int(client_stats.get("radar_events_write_failed_total", 0))
    return {
        "radar_events_total": radar_queue_drops + client_queue + client_write,
        "decoder_queue_messages": decoder_queue_drops,
        "radar_queue_events": radar_queue_drops,
        "client_queue_events": client_queue,
        "client_write_events": client_write,
        "worker_output_messages": (client_stats.get("latest_health") or {}).get("wlo"),
    }


def worker_load(client_stats: dict) -> dict:
    """The worker's uptime and how old its last health report is."""
    return {
        "uptime_s": (client_stats.get("latest_health") or {}).get("up"),
        "health_age_s": client_stats.get("latest_health_age_s"),
    }

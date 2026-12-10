"""Where radar input can be lost between the receiver and the Go solver.

Kept free of process state so main.py can pass in its own queue counters.
"""


def _solver_health(client_stats: dict) -> dict | None:
    """Return worker health, or None when the worker cannot report its load.

    Workers older than the busy counter still send queue depth and drops, but
    always as 0, so those zeros mean "unknown".
    """
    health = client_stats.get("latest_health") or {}
    return health if health.get("sbs") is not None else None


def event_losses(decoder_queue_drops: int, radar_queue_drops: int, client_stats: dict) -> dict:
    """Cumulative losses per stage.

    The stages count different things, so only radar events are totalled.
    Solver frames count from the worker's start, the rest from the backend's.
    """
    health = _solver_health(client_stats)
    client_queue = int(client_stats.get("radar_events_dropped_total", 0))
    client_write = int(client_stats.get("radar_events_write_failed_total", 0))
    return {
        "radar_events_total": radar_queue_drops + client_queue + client_write,
        "decoder_queue_messages": decoder_queue_drops,
        "radar_queue_events": radar_queue_drops,
        "client_queue_events": client_queue,
        "client_write_events": client_write,
        "solver_queue_frames": int(health.get("dc", 0)) if health else None,
    }


def worker_load(client_stats: dict) -> dict:
    """Solver saturation. A busy share near 1.0 means frames are about to drop."""
    health = _solver_health(client_stats)
    uptime = (client_stats.get("latest_health") or {}).get("up")
    busy = float(health["sbs"]) if health else None
    return {
        "solver_busy_s": round(busy, 3) if busy is not None else None,
        "solver_busy_share": round(busy / uptime, 4) if busy is not None and uptime else None,
        "solver_queue_depth": int(health.get("qd", 0)) if health else None,
        "solver_frames_dropped": int(health.get("dc", 0)) if health else None,
        "uptime_s": uptime,
        "health_age_s": client_stats.get("latest_health_age_s"),
    }

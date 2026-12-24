import asyncio
import json

import pytest

import status


@pytest.fixture(autouse=True)
def debug_tools(monkeypatch):
    """Most of these tests are about the internals, which only developers get."""
    monkeypatch.setattr(status._config, "DEBUG_TOOLS", True)


def test_status_exposes_radar_flags(monkeypatch):
    monkeypatch.setattr(status._config, "RADAR_SYNC_DEEP_DIAGNOSTICS_ENABLED", False)
    monkeypatch.setattr(status._config, "RADAR_SYNC_RESIDUAL_REPLAY_ENABLED", False)
    monkeypatch.setattr(status._config, "RADAR_SYNC_EVENT_HISTORY_ENABLED", False)
    monkeypatch.setattr(status._config, "RADAR_CORE_ENABLED", True)
    monkeypatch.setattr(status._config, "RADAR_CORE_MANAGED", True)
    monkeypatch.setattr(status._config, "RADAR_CORE_TRANSPORT_DEEP_METRICS_ENABLED", False)
    monkeypatch.setattr(status._config, "RADAR_CORE_PROFILE_METRICS_ENABLED", False)

    status.register_runtime_stats(
        lambda: {
            "ws_clients": 0,
            "radar_core": {
                "radar_core_pid": 1234,
                "radar_core_running": False,
                "radar_core_defunct": False,
                "radar_core_exit_code": 2,
                "socket_path": "/tmp/radar-core.sock",
                "radar_core_connected": False,
                "radar_core_last_error": "exited",
            },
        }
    )

    payload = asyncio.run(status.get_status())
    cfg = payload["config"]

    assert cfg["runtime_git_sha"] == status.RUNTIME_GIT_SHA
    assert cfg["RADAR_SYNC_DEEP_DIAGNOSTICS_ENABLED"] is False
    assert cfg["RADAR_SYNC_RESIDUAL_REPLAY_ENABLED"] is False
    assert cfg["RADAR_SYNC_EVENT_HISTORY_ENABLED"] is False
    assert cfg["RADAR_CORE_ENABLED"] is True
    assert cfg["RADAR_CORE_MANAGED"] is True
    assert cfg["radar_core_frame_owner"] == "go"
    assert cfg["RADAR_CORE_TRANSPORT_DEEP_METRICS_ENABLED"] is False
    assert cfg["RADAR_CORE_PROFILE_METRICS_ENABLED"] is False


def test_status_reports_radar_core_runtime_health(monkeypatch):
    status.register_runtime_stats(
        lambda: {
            "ws_clients": 0,
            "radar_core": {
                "radar_core_pid": 7788,
                "radar_core_running": False,
                "radar_core_defunct": True,
                "radar_core_exit_code": 9,
                "socket_path": "/tmp/test.sock",
                "radar_core_connected": False,
                "radar_core_last_error": "radar-core exited (exit=9)",
            },
        }
    )

    payload = asyncio.run(status.get_status())
    runtime = payload["runtime"]

    assert runtime["radar_core_pid"] == 7788
    assert runtime["radar_core_running"] is False
    assert runtime["radar_core_defunct"] is True
    assert runtime["radar_core_exit_code"] == 9
    assert runtime["radar_core_socket_path"] == "/tmp/test.sock"
    assert runtime["radar_core_connected"] is False
    assert "exited" in runtime["radar_core_last_error"]


def test_status_payload_backward_compatible_keys_present():
    status.register_runtime_stats(lambda: {"ws_clients": 0, "radar_core": {}})
    payload = asyncio.run(status.get_status())

    assert "config" in payload
    assert "radar_core" in payload
    assert "in_memory_state" in payload
    assert "runtime_git_sha" in payload["config"]
    assert "radar_core_enabled" in payload["config"]


def test_status_exposes_handler_profile_block():
    status.register_runtime_stats(
        lambda: {
            "ws_clients": 0,
            "radar_core": {
                "handler_profile": {
                    "uptime_s": 12.5,
                    "timings": {
                        "radar_event_handler_total": {
                            "p50_ms": 0.1,
                            "p95_ms": 0.4,
                            "p99_ms": 0.8,
                            "max_ms": 1.2,
                        },
                        "iid_state_emission": {
                            "p50_ms": 0.03,
                            "p95_ms": 0.12,
                            "p99_ms": 0.2,
                            "max_ms": 0.4,
                        },
                    },
                    "counters": {
                        "burst_close_events": 40,
                        "non_burst_close_events": 120,
                    },
                    "rates_per_s": {
                        "radar_event_handler_calls": 14.0,
                        "burst_close_events": 3.0,
                        "non_burst_close_events": 11.0,
                    },
                    "handler_iids_top": [{"iid": 7.0, "total_ms": 10.5}],
                    "burst_iids_top": [{"iid": 7.0, "count": 4.0}],
                },
                "writer_profile": {
                    "queues": {
                        "high": {"current": 0, "depth": {"p50": 0, "p95": 0, "p99": 0, "max": 0}},
                        "normal": {"current": 1, "depth": {"p50": 0, "p95": 2, "p99": 2, "max": 4}},
                        "low": {"current": 0, "depth": {"p50": 0, "p95": 1, "p99": 1, "max": 1}},
                    },
                    "messages": {
                        "SNAPSHOT_RESP:status": {
                            "sent_total": 10,
                            "dropped_total": 0,
                            "skipped_total": 1,
                            "coalesced_total": 2,
                            "bytes_total": 4096,
                            "write_duration_ms": {"p50": 1.0, "p95": 2.0, "p99": 3.0, "max": 4.0},
                            "blocked_duration_ms": {"p50": 0.1, "p95": 0.2, "p99": 0.3, "max": 0.4},
                            "size_bytes": {"p50": 256, "p95": 512, "p99": 768, "max": 1024},
                        }
                    },
                },
            },
        }
    )

    payload = asyncio.run(status.get_status())
    handler_profile = payload["radar_core"]["handler_profile"]
    writer_profile = payload["radar_core"]["writer_profile"]

    assert handler_profile["uptime_s"] == 12.5
    assert handler_profile["timings"]["radar_event_handler_total"]["p95_ms"] == 0.4
    assert handler_profile["timings"]["iid_state_emission"]["max_ms"] == 0.4
    assert handler_profile["rates_per_s"]["radar_event_handler_calls"] == 14.0
    assert handler_profile["handler_iids_top"][0]["iid"] == 7.0
    assert writer_profile["queues"]["normal"]["depth"]["p95"] == 2
    assert writer_profile["messages"]["SNAPSHOT_RESP:status"]["coalesced_total"] == 2


def test_status_handler_profile_missing_gracefully():
    status.register_runtime_stats(
        lambda: {
            "ws_clients": 0,
            "radar_core": {},
        }
    )

    payload = asyncio.run(status.get_status())
    assert payload["radar_core"].get("handler_profile") is None


def test_status_handler_profile_zero_values_preserved():
    status.register_runtime_stats(
        lambda: {
            "ws_clients": 0,
            "radar_core": {
                "handler_profile": {
                    "uptime_s": 0.0,
                    "timings": {
                        "radar_event_handler_total": {
                            "p50_ms": 0.0,
                            "p95_ms": 0.0,
                            "p99_ms": 0.0,
                            "max_ms": 0.0,
                        }
                    },
                    "counters": {"burst_close_events": 0},
                    "rates_per_s": {"radar_event_handler_calls": 0.0},
                    "handler_iids_top": [],
                    "burst_iids_top": [],
                }
            },
        }
    )

    payload = asyncio.run(status.get_status())
    handler_profile = payload["radar_core"]["handler_profile"]

    assert handler_profile["uptime_s"] == 0.0
    assert handler_profile["timings"]["radar_event_handler_total"]["p99_ms"] == 0.0
    assert handler_profile["counters"]["burst_close_events"] == 0
    assert handler_profile["rates_per_s"]["radar_event_handler_calls"] == 0.0


def test_status_without_debug_tools_has_only_what_the_pages_need(monkeypatch):
    monkeypatch.setattr(status._config, "DEBUG_TOOLS", False)
    monkeypatch.setattr(status._config, "RADAR_CORE_SOCKET", "/private/radar.sock")
    status.register_runtime_stats(lambda: {"ws_clients": 3, "radar_core": {
        "available": False, "unavailable_reason": "stopped", "event_losses": {"radar_events_total": 2},
        "radar_core_pid": 1234, "socket_path": "/private/radar.sock"}})
    payload = asyncio.run(status.get_status())
    assert set(payload) == {"config", "notifications", "radar_core", "terrain_progress"}
    assert payload["config"]["debug"] is False
    assert {"receiver_lat", "receiver_lon", "terrain_enabled", "native_decoder"} <= set(payload["config"])
    assert payload["radar_core"] == {
        "available": False, "unavailable_reason": "stopped", "event_losses": {"radar_events_total": 2}}
    assert "/private" not in json.dumps(payload)


@pytest.mark.parametrize("tools", [False, True])
def test_status_never_shows_where_alerts_are_sent(monkeypatch, tools):
    monkeypatch.setattr(status._config, "DEBUG_TOOLS", tools)
    monkeypatch.setattr(status._config, "NTFY_URL", "https://ntfy.example/secret-topic")
    monkeypatch.setattr(status._config, "NOTIFY_EMAIL_TO", "owner@example.com")
    status.register_runtime_stats(lambda: {})
    payload = asyncio.run(status.get_status())
    assert payload["notifications"]["ntfy_enabled"] is True
    assert payload["notifications"]["email_enabled"] is True
    text = json.dumps(payload)
    assert "secret-topic" not in text and "owner@example.com" not in text

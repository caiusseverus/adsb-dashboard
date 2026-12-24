import asyncio
from pathlib import Path

import pytest

import health
import main
import status

NOW = 1_000_000.0


def writer(**changes):
    return {"running": True, "started_ts": NOW - 900, "last_cycle_ts": NOW - 20,
            "last_minute_write_ts": NOW - 20, "failing_steps": [], **changes}


@pytest.mark.parametrize("changes, state, reason", [
    ({}, "ok", None),
    ({"running": False}, "stopped", None),
    ({"last_cycle_ts": None, "last_minute_write_ts": None, "started_ts": NOW - 30}, "starting", None),
    ({"last_cycle_ts": NOW - 600}, "late", None),
    ({"last_cycle_ts": None, "started_ts": NOW - 600}, "late", None),
    ({"failing_steps": ["coverage", "minute"], "last_error_step": "coverage",
      "last_error": "OperationalError: database or disk is full"}, "failing", "the disk is full"),
    ({"failing_steps": ["minute"], "last_error_step": "minute",
      "last_error": "OperationalError: database is locked"}, "failing", "the database is busy"),
    ({"failing_steps": ["minute"], "last_error_step": "minute",
      "last_error": "ValueError: /secret/path"}, "failing", "the database gave an error"),
    ({"failing_steps": ["coverage"], "last_error_step": "coverage",
      "last_error": "OperationalError: disk I/O error"}, "partial", "the disk gave an error"),
    # The last error is of a step that works again: it is not why this one fails.
    ({"failing_steps": ["coverage"], "last_error_step": "minute",
      "last_error": "OperationalError: database or disk is full"}, "partial", None),
])
def test_recording_says_what_the_writer_does(changes, state, reason):
    result = status._recording(writer(**changes), NOW)
    assert (result["state"], result["reason"]) == (state, reason)


def test_health_reads_no_database(monkeypatch):
    class NoDatabase:
        def __getattr__(self, name):
            pytest.fail(f"/health used the database: {name}")

    monkeypatch.setattr(status, "stats_db", NoDatabase())
    monkeypatch.setattr(main, "stats_db", NoDatabase())
    monkeypatch.setattr(status, "_health_fn", main._health_payload)
    answer = asyncio.run(status.get_status_health())
    assert answer["receiver"]["connected"] is False
    assert answer["recording"]["state"] == "stopped"
    assert answer["radar"]["connected"] is False
    assert answer["host"]["disk_total_bytes"] > 0


def test_health_before_the_server_has_started(monkeypatch):
    monkeypatch.setattr(status, "_health_fn", None)
    answer = asyncio.run(status.get_status_health())
    assert answer["receiver"] is None and answer["recording"]["state"] == "stopped"


@pytest.mark.parametrize("text, on", [
    ("0", set()),
    ("1", {"under_voltage"}),
    ("4", {"currently_throttled"}),
    ("2", {"arm_freq_capped"}),
    ("50000", {"under_voltage_occurred", "throttling_occurred"}),
])
def test_the_throttle_bits_of_a_raspberry_pi(tmp_path, monkeypatch, text, on):
    folder = tmp_path / "soc" / "soc:firmware"
    folder.mkdir(parents=True)
    (folder / "get_throttled").write_text(text + "\n")
    real = Path
    monkeypatch.setattr(health, "Path", lambda path: tmp_path if path == "/sys/devices/platform" else real(path))
    flags = health.read_throttle_flags()
    assert {name for name, value in flags.items() if value is True} == on

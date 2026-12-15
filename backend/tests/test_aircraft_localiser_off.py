"""The aircraft localiser is switched off in code (15 Dec 2026) while the code-level sync it reads
is retired: whatever .env says, it does not run, and its status says why."""

import asyncio

import config
from radar import aircraft_api


def test_the_localiser_is_off_whatever_the_environment_asks(monkeypatch):
    assert config.STAGE3_ENABLED is False
    monkeypatch.setattr(aircraft_api, "_localiser", object())  # present, as main.py wires it
    status = asyncio.run(aircraft_api.get_status())
    assert status["enabled"] is False
    assert status["off_reason"] == config.STAGE3_OFF_REASON
    assert "rebuilt on each radar's own sync" in status["off_reason"]

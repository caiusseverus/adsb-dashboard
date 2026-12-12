"""The sweep frames route says whether frames reach it at all."""

import asyncio

import config
from radar import api


class _NoModel:
    def get_rotation_model(self, iid):
        return None


def test_sweep_frames_say_when_frame_output_is_off(monkeypatch):
    monkeypatch.setattr(api, "_state", _NoModel())
    monkeypatch.setattr(config, "RADAR_CORE_FRAME_READY_OUTPUT_ENABLED", False)
    assert asyncio.run(api.get_iid_sweep_frames(7)) == {"iid": 7, "frames": [], "frames_enabled": False}
    monkeypatch.setattr(config, "RADAR_CORE_FRAME_READY_OUTPUT_ENABLED", True)
    assert asyncio.run(api.get_iid_sweep_frames(7))["frames_enabled"] is True
    monkeypatch.setattr(api, "_state", None)
    assert asyncio.run(api.get_iid_sweep_frames(7))["frames_enabled"] is True

"""Run the ordinary position loop and legacy encoder across host wall steps."""

import asyncio
import io
from types import SimpleNamespace

import pytest

import main
from radar_core import protocol as wire
from radar_core.client import RadarCoreClient


@pytest.mark.asyncio
@pytest.mark.parametrize("wall_step", [-120, 120], ids=["backward", "forward"])
async def test_fresh_legacy_positions_refresh_by_elapsed_time(monkeypatch, wall_step):
    clock = [1000.0, 100.0]
    client = RadarCoreClient("/unused")
    writes = []
    instants = iter([(1000.0, 100.0), (1001.0 + wall_step, 101.0), (1005.0 + wall_step, 105.0),
                     (1006.0 + wall_step, 106.0)])
    calls = 0

    async def tick(_):
        nonlocal calls
        if calls:
            stream = io.BytesIO()
            client._drain_pending_positions(stream, 1)
            stream.seek(0)
            writes.append(wire.dispatch(wire.read_frame(stream)) if len(stream.getbuffer()) else None)
        calls += 1
        try:
            clock[:] = next(instants)
        except StopIteration:
            raise asyncio.CancelledError

    def snapshot(*, for_radar):
        assert for_radar
        return [dict(icao="ABCDEF", lat=52.0, lon=4.0, altitude=4000, position_origin="adsb",
                     pos_confident=True, last_pos_ts=clock[0] - 1,
                     radar_position={"source": "beast_adsb", "time_basis": "host_receipt"})]

    monkeypatch.setattr(main, "_radar_core_client", client)
    monkeypatch.setattr(main, "_radar_core_position_last_sent", {})
    monkeypatch.setattr(main, "_radar_core_position_sent", 0)
    monkeypatch.setattr(main, "_RADAR_CORE_POSITION_REFRESH_S", 5)
    monkeypatch.setattr(main, "state", SimpleNamespace(get_positions_snapshot=snapshot))
    monkeypatch.setattr(main, "time", SimpleNamespace(time=lambda: clock[0], monotonic=lambda: clock[1]))
    monkeypatch.setattr(main, "asyncio", SimpleNamespace(sleep=tick))
    with pytest.raises(asyncio.CancelledError):
        await main._radar_core_position_loop()
    assert len(writes) == 4 and writes[1] is None and writes[3] is None
    assert [p["ts"] for p in (writes[0], writes[2])] == [999, 1004 + wall_step]
    for p in (writes[0], writes[2]):
        assert p["t"] == wire.MSG_POSITION_UPDATE
        assert p["pos"]["time_basis"] == "host_receipt"
        assert p["pos"]["expires_at"] == p["ts"] + main.config.POS_FRESH_S
        # Legacy senders omit provenance. Exercise their encoding at both wall times.
        assert client.send_position_update(0xABCDEF, 52.0, 4.0, 4000, p["ts"])
        stream = io.BytesIO()
        client._drain_pending_positions(stream, 1)
        stream.seek(0)
        legacy = wire.dispatch(wire.read_frame(stream))
        assert "pos" not in legacy and legacy["t"] == wire.MSG_POSITION_UPDATE
        assert legacy["ts"] == p["ts"]
    assert main._radar_core_position_sent == 2


@pytest.mark.parametrize("fresh_limit", [15, 30])
def test_elapsed_refresh_does_not_extend_configured_position_freshness(monkeypatch, fresh_limit):
    monkeypatch.setattr(main.config, "POS_FRESH_S", fresh_limit)
    monkeypatch.setattr(main, "_radar_core_position_last_sent", {"ABCDEF": (52.0, 4.0, None, 10.0)})
    unchanged = dict(icao="ABCDEF", lat=52.0, lon=4.0, position_origin="adsb", pos_confident=True)
    assert main._should_forward_radar_core_position(unchanged | {"last_pos_ts": 1000 - fresh_limit},
                                                   1000, now_mono=500)
    assert not main._should_forward_radar_core_position(unchanged | {"last_pos_ts": 999 - fresh_limit},
                                                       1000, now_mono=500)

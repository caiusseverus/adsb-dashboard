"""Radar refresh/admission are elapsed-time operations; wire freshness is not."""
import asyncio
import io
from types import SimpleNamespace

import pytest

import main
from radar_core import client as clients
from radar_core import protocol as P


BASE = 1_800_000_000.0
TYPES = {
    "native": {"source": "beast_adsb", "time_basis": "native_beast", "clock": "fixture",
               "epoch": 0, "ticks": 100},
    "readsb": {"source": "readsb_adsb", "time_basis": "seen_pos_estimate"},
    "host": {"source": "beast_adsb", "time_basis": "host_receipt"},
}


@pytest.fixture
def rig(monkeypatch):
    clock = [BASE, 30.0]
    monkeypatch.setattr(main, "time", SimpleNamespace(
        time=lambda: clock[0], monotonic=lambda: clock[1],
    ))
    monkeypatch.setattr(main.config, "POS_FRESH_S", 30.0)
    monkeypatch.setattr(main, "_RADAR_CORE_POSITION_REFRESH_S", 5.0)
    monkeypatch.setattr(main, "_radar_core_position_seed_generation", 0)
    monkeypatch.setattr(main, "_radar_core_position_last_sent", {})
    return clients.RadarCoreClient("/unused"), clock


def position(kind, stamp, address=1, *, wall_revision=0):
    return {
        "icao": f"{address:06X}", "lat": 51.5, "lon": -.2,
        "altitude": 10000, "last_pos_ts": stamp, "pos_confident": True,
        "position_origin": "adsb", "radar_position": dict(TYPES[kind]),
        **({"radar_position_wall_revision": wall_revision} if kind == "native" else {}),
    }


def publish(client, clock, *positions):
    main._publish_radar_positions(client, list(positions), clock[0])
    wire = io.BytesIO()
    client._drain_pending_positions(wire, 1)
    wire.seek(0)
    out = []
    while wire.tell() < len(wire.getbuffer()):
        out.append(P.dispatch(P.read_frame(wire)))
    return out


@pytest.mark.parametrize("kind", TYPES)
@pytest.mark.parametrize("jump", [-120, 120], ids=["backward", "forward"])
def test_unchanged_fresh_observations_refresh_on_elapsed_time(rig, kind, jump):
    client, clock = rig
    assert len(publish(client, clock, position(kind, BASE - 2))) == 1

    # Wall has moved but not enough process time has elapsed for a refresh.
    # Native projection has its own separate forced-reseed trigger below.
    clock[:] = [BASE + jump + 1, 31]
    assert publish(client, clock, position(kind, clock[0] - 2)) == []

    # A fresh unchanged observation is still due five elapsed seconds after
    # admission. It never waits for the corrected wall to catch the old wall.
    clock[:] = [BASE + jump + 5, 35]
    stamp = clock[0] - 3
    message, = publish(client, clock, position(kind, stamp))
    assert message["t"] == P.MSG_POSITION_UPDATE
    assert message["ts"] == stamp
    assert message["pos"]["expires_at"] == stamp + 30
    assert message["pos"]["time_basis"] == TYPES[kind]["time_basis"]

    clock[:] = [BASE + jump + 6, 36]
    assert publish(client, clock, position(kind, clock[0] - 1)) == []


def test_native_wall_revision_always_reseeds_without_changing_measurement(rig):
    client, clock = rig
    first, = publish(client, clock, position("native", BASE - 2))
    clock[:] = [BASE - 119, 31]
    second, = publish(client, clock, position("native", clock[0] - 3, wall_revision=1))
    assert second["t"] == P.MSG_POSITION_UPDATE and second["pos"]["r"] > first["pos"]["r"]
    assert second["ts"] == first["ts"] - 120
    assert all(second["pos"][k] == first["pos"][k] for k in ("clock", "epoch", "ticks"))
    assert second["pos"]["expires_at"] == first["pos"]["expires_at"] - 120


def test_new_source_and_native_epoch_still_bypass_refresh_interval(rig):
    client, clock = rig
    first, = publish(client, clock, position("readsb", BASE - 2))
    clock[:] = [BASE - 119, 31]
    new_source = position("native", clock[0] - 1)
    second, = publish(client, clock, new_source)
    clock[:] = [BASE - 118, 32]
    new_epoch = position("native", clock[0] - 1)
    new_epoch["radar_position"]["epoch"] = 1
    third, = publish(client, clock, new_epoch)
    assert [msg["pos"]["r"] for msg in (first, second, third)] == [1, 2, 3]
    assert [msg["pos"].get("epoch") for msg in (first, second, third)] == [None, 0, 1]


def test_oldest_elapsed_admission_wins_saturation_after_wall_step(rig, monkeypatch):
    client, clock = rig
    monkeypatch.setattr(clients, "_PENDING_POSITIONS_MAX", 1)
    assert publish(client, clock, position("host", BASE - 1, 1))[0]["c"] == 1
    clock[:] = [BASE - 119, 31]
    assert publish(client, clock, position("host", clock[0] - 1, 1),
                   position("readsb", clock[0] - 1, 2))[0]["c"] == 2
    clock[:] = [BASE - 118, 32]
    assert publish(client, clock, position("host", clock[0] - 1, 1),
                   position("readsb", clock[0] - 1, 2), position("host", clock[0] - 1, 3))[0]["c"] == 3

    # Withdrawal takes the only slot. Neither denied upsert becomes newly
    # admitted; the oldest successful admission gets the next free slot.
    clock[:] = [BASE - 113, 37]
    current = [position("readsb", clock[0]-1, 2), position("host", clock[0]-1, 1)]
    withdrawal, = publish(client, clock, *current)
    assert withdrawal["k"] == "POSITION_WITHDRAW_V1" and withdrawal["v"]["c"] == 3
    refused_while_withdrawing = client.stats()["position_upserts_refused_capacity"]

    clock[:] = [BASE - 112, 38]
    next_fix, = publish(client, clock, *current)
    assert next_fix["c"] == 1
    clock[:] = [BASE - 111, 39]
    next_fix, = publish(client, clock, *current)
    assert next_fix["c"] == 2
    assert refused_while_withdrawing == 2
    assert client.position_seed_generation == 0


@pytest.mark.parametrize("offset", [-31, 1], ids=["expired", "future"])
def test_elapsed_refresh_never_overrides_wall_authority(rig, offset):
    client, clock = rig
    publish(client, clock, position("host", BASE - 1))
    clock[:] = [BASE - 114, 36]
    withdrawal, = publish(client, clock, position("host", clock[0] + offset))
    assert withdrawal["k"] == "POSITION_WITHDRAW_V1"
    assert withdrawal["v"]["c"] == 1
    client._reset_position_seed()
    fresh, = publish(client, clock, position("host", clock[0] - 2))
    assert fresh["t"] == P.MSG_POSITION_UPDATE and fresh["pos"]["expires_at"] == clock[0] + 28


@pytest.mark.asyncio
async def test_position_loop_uses_elapsed_refresh_with_real_sender(rig, monkeypatch):
    client, clock = rig
    monkeypatch.setattr(main, "_radar_core_client", client)
    monkeypatch.setattr(main, "state", SimpleNamespace(
        get_positions_snapshot=lambda *, for_radar: [position("readsb", clock[0] - 1)]
    ))
    cycles = iter(((BASE, 30), (BASE - 115, 35)))
    out = []
    async def advance(_interval):
        wire = io.BytesIO()
        client._drain_pending_positions(wire, 1)
        if wire.tell():
            wire.seek(0)
            out.append(P.dispatch(P.read_frame(wire)))
        pair = next(cycles, None)
        if pair is None:
            raise asyncio.CancelledError
        clock[:] = pair

    monkeypatch.setattr(main.asyncio, "sleep", advance)
    with pytest.raises(asyncio.CancelledError):
        await main._radar_core_position_loop()
    assert [message["ts"] for message in out] == [BASE - 1, BASE - 116]


@pytest.mark.parametrize("expiry", [15, 30])
@pytest.mark.parametrize("kind", TYPES)
def test_source_expiry_refresh_and_single_withdrawal(rig, monkeypatch, expiry, kind):
    """Repeated scans never give an unchanged coordinate a new measurement time."""
    client, clock = rig
    monkeypatch.setattr(main.config, "POS_FRESH_S", float(expiry))
    fix = position(kind, BASE)
    at_second = {}
    for age in (0, 5, 15, 16, 30, 31, 32):
        clock[:] = [BASE + age, 30.0 + age]
        at_second[age] = publish(client, clock, fix)

    # The boundary is inclusive. With 30 s, no ordinary refresh is due at 16.
    upserts = (0, 5, 15) if expiry == 15 else (0, 5, 15, 30)
    for age in upserts:
        msg, = at_second[age]
        assert (msg["t"], msg["c"], msg["ts"], msg["pos"]["expires_at"]) == (
            P.MSG_POSITION_UPDATE, 1, BASE, BASE + expiry
        )
    withdraw, = at_second[expiry + 1]
    assert withdraw["k"] == "POSITION_WITHDRAW_V1"
    assert withdraw["v"]["c"] == 1
    assert all(not rows for age, rows in at_second.items()
               if age not in (*upserts, expiry + 1))

    # An actual new measurement after withdrawal can be admitted immediately.
    clock[:] = [BASE + 33, 63.0]
    fresh = position(kind, BASE + 33)
    if kind == "native":
        fresh["radar_position"]["ticks"] += 33 * 12_000_000
    msg, = publish(client, clock, fresh)
    assert msg["t"] == P.MSG_POSITION_UPDATE
    assert msg["ts"] == BASE + 33
    assert msg["pos"]["expires_at"] == BASE + 33 + expiry

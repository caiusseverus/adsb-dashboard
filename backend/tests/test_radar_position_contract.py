import io
from pathlib import Path

import main
from aircraft_state import AircraftState
from radar_core import protocol as P
from radar_core.client import RadarCoreClient
import radar_core.client as client_module


NOW = 1_800_000_000.0
NATIVE = {
    "source": "beast_adsb", "time_basis": "native_beast", "clock": "receiver",
    "epoch": 0, "ticks": 121, "receipt_ts": NOW + 0.1, "expires_at": NOW + 10,
}
JSON_ADSB = {"source": "readsb_adsb", "time_basis": "seen_pos_estimate", "expires_at": NOW + 10}


def frames(wire):
    reader = io.BytesIO(wire.getvalue())
    while reader.tell() != len(wire.getvalue()):
        yield P.decode(P.read_frame(reader))


def send(client, icao, ts=NOW, meta=NATIVE):
    client.send_position_update(icao, 51.5, -0.2, None, ts, provenance=meta)


def test_position_fixture_uses_real_sender_and_monotonic_coalescing():
    client = RadarCoreClient("/unused")
    first = io.BytesIO()
    send(client, 0xABCDEF)
    assert client._drain_pending_positions(first, 1) == 1
    second = io.BytesIO()
    send(client, 2, NOW + 1, JSON_ADSB)
    client.withdraw_position(0xABCDEF)
    send(client, 2, NOW + 2, JSON_ADSB)  # replace earlier slot, move to tail
    assert client._drain_pending_positions(second, 1) == 2
    data = list(frames(first)) + list(frames(second))
    assert data[0]["pos"]["r"] == 1
    assert data[1]["v"] == {"c": 0xABCDEF, "r": 3}
    assert data[2]["pos"]["r"] == 4
    # Read by the Go engine test. Replay the deprecated direct revision after
    # the withdrawal and then a normal readsb wall-clock estimate.
    fixture = Path(__file__).resolve().parents[2] / "radar-core/protocol/testdata/position_stream.hex"
    assert first.getvalue() + second.getvalue() + first.getvalue() == bytes.fromhex(fixture.read_text())


def test_drained_old_position_is_superseded_before_its_write(monkeypatch):
    client = RadarCoreClient("/unused")
    wire = io.BytesIO()
    send(client, 1)
    send(client, 2)
    original = P.frame_bytes

    def frame(payload):
        # Withdraw even the first command while the last one is being framed.
        if P.decode(payload).get("c") == 2:
            client.withdraw_position(1)
        return original(payload)

    monkeypatch.setattr(P, "frame_bytes", frame)
    assert client._drain_pending_positions(wire, 1) == 1
    assert client._drain_pending_positions(wire, 1) == 1
    current, withdrawal = frames(wire)
    assert current["c"] == 2
    assert withdrawal["k"] == "POSITION_WITHDRAW_V1"
    assert withdrawal["v"]["c"] == 1


def test_overflow_retires_worker_cache_and_reconnect_discards_old_queue(monkeypatch):
    monkeypatch.setattr(client_module, "_PENDING_POSITIONS_MAX", 2)
    client = RadarCoreClient("/unused")
    wire = io.BytesIO()
    client.withdraw_position(1)
    client.withdraw_position(2)
    client.withdraw_position(3)
    assert client.position_seed_generation == 1
    assert client._drain_pending_positions(wire, 1) == 1
    assert [msg["k"] for msg in frames(wire)] == ["POSITION_RESET_V1", "POSITION_WITHDRAW_V1"]
    send(client, 4)
    client._reset_position_seed()
    assert client.position_seed_generation == 2
    assert client._drain_pending_positions(wire, 2) == 0


def test_selected_source_withdrawal_and_reseed(monkeypatch):
    monkeypatch.setattr(main, "_radar_core_position_last_sent", {})
    monkeypatch.setattr(main, "_radar_core_position_seed_generation", 0)
    client = RadarCoreClient("/unused")
    pos = {"icao": "ABCDEF", "lat": 51.5, "lon": -.2, "position_origin": "adsb",
           "last_pos_ts": NOW, "pos_confident": True, "radar_position": NATIVE}
    main._publish_radar_positions(client, [pos], NOW + 1)
    wire = io.BytesIO()
    assert client._drain_pending_positions(wire, 1) == 1
    mlat = {**pos, "position_origin": "mlat", "radar_position": None}
    main._publish_radar_positions(client, [mlat], NOW + 2)
    assert client._drain_pending_positions(wire, 1) == 1
    assert list(frames(wire))[-1]["k"] == "POSITION_WITHDRAW_V1"
    main._publish_radar_positions(client, [pos], NOW + 3)
    assert client._drain_pending_positions(wire, 1) == 1
    client._reset_position_seed()
    main._publish_radar_positions(client, [pos], NOW + 4)
    assert client._drain_pending_positions(wire, 2) == 1
    main._publish_radar_positions(client, [], NOW + 5)
    assert client._drain_pending_positions(wire, 2) == 1
    assert list(frames(wire))[-1]["k"] == "POSITION_WITHDRAW_V1"


def test_readsb_and_hybrid_coordinate_age_never_invents_native_time(monkeypatch):
    import config

    for mode in ("readsb", "hybrid"):
        monkeypatch.setattr(config, "INGEST_MODE", mode)
        receiver = AircraftState()
        row = {"hex": "ABCDEF", "type": "adsb_icao", "lat": 51.5, "lon": -.2, "alt_baro": 12000}
        receiver.update_from_json([row], NOW, 10)
        pos, = receiver.get_positions_snapshot(for_radar=True)
        assert pos["radar_position"] is None  # no field-specific seen_pos
        receiver.update_from_json([{**row, "seen_pos": 2}], NOW + 1, 11)
        pos, = receiver.get_positions_snapshot(for_radar=True)
        assert pos["radar_position"] == {"source": "readsb_adsb", "time_basis": "seen_pos_estimate"}
        assert (pos["last_pos_ts"], pos["altitude"]) == (NOW - 1, None)
        receiver.update_from_json([{**row, "seen_pos": 0, "mlat": ["lat"]}], NOW + 2, 12)
        pos, = receiver.get_positions_snapshot(for_radar=True)
        assert pos["radar_position"] is None


def test_json_poll_receipt_time_cannot_refresh_cached_position_authority(monkeypatch):
    import config

    monkeypatch.setattr(config, "INGEST_MODE", "hybrid")
    receiver = AircraftState()
    row = {"hex": "ABCDEF", "type": "adsb_icao", "lat": 51.5, "lon": -.2, "seen_pos": 1}
    receiver.update_from_json([row], NOW, 10, source_timestamp_known=False)
    pos, = receiver.get_positions_snapshot(for_radar=True)
    assert pos["last_pos_ts"] == NOW - 1  # unchanged UI fallback
    assert pos["radar_position"] is None


def test_oversubscribed_upserts_do_not_spin_reseed_or_skip_never_admitted_rows(monkeypatch):
    monkeypatch.setattr(client_module, "_PENDING_POSITIONS_MAX", 2)
    monkeypatch.setattr(main, "_radar_core_position_last_sent", {})
    monkeypatch.setattr(main, "_radar_core_position_seed_generation", 0)
    client = RadarCoreClient("/unused")
    entries = [
        {"icao": f"{icao:06X}", "lat": 51.5, "lon": -.2, "position_origin": "adsb",
         "last_pos_ts": NOW, "pos_confident": True, "radar_position": NATIVE}
        for icao in [1, 2, 3, 4, 5]
    ]
    wire = io.BytesIO()
    for tick in [1, 2, 3]:
        main._publish_radar_positions(client, entries, NOW + tick)
        client._drain_pending_positions(wire, 1)
        assert client.position_seed_generation == 0
    assert [msg["c"] for msg in frames(wire)] == [1, 2, 3, 4, 5]
    assert client.stats()["position_updates_dropped"] == 4


def test_sustained_overload_rotates_through_older_admissions_before_refreshing_fresh_ones(monkeypatch):
    monkeypatch.setattr(client_module, "_PENDING_POSITIONS_MAX", 2)
    monkeypatch.setattr(main, "_radar_core_position_last_sent", {})
    monkeypatch.setattr(main, "_radar_core_position_seed_generation", 0)
    client = RadarCoreClient("/unused")
    addresses = range(1, 9)
    rounds = []
    for seconds in range(0, 40, 2):
        now = NOW + seconds
        entries = [
            {"icao": f"{addr:06X}", "lat": 51.5, "lon": -.2, "position_origin": "adsb",
             "last_pos_ts": now, "pos_confident": True, "radar_position": NATIVE}
            for addr in addresses
        ]
        main._publish_radar_positions(client, entries, now, now_mono=seconds)
        wire = io.BytesIO()
        client._drain_pending_positions(wire, 1)
        rounds.append([msg["c"] for msg in frames(wire)])
        assert client.position_seed_generation == 0
    for first in range(0, len(rounds), 4):
        assert sorted(addr for batch in rounds[first:first+4] for addr in batch) == list(addresses)
    stats = client.stats()
    assert stats["position_updates_pending_limit"] == 2
    assert stats["position_upserts_refused_capacity"] > 0

    wire = io.BytesIO()
    entries = [row for row in entries if row["icao"] != "000008"]
    main._publish_radar_positions(client, entries, NOW + 40, now_mono=40)
    client._drain_pending_positions(wire, 1)
    assert list(frames(wire))[0]["k"] == "POSITION_WITHDRAW_V1"


def test_native_cpr_preserves_ingress_receipt_and_receiver_clock_separately(monkeypatch):
    import config
    from beast_clock import TICKS_PER_S

    monkeypatch.setattr(config, "INGEST_MODE", "beast")
    monkeypatch.setattr(config, "RECEIVER_LAT", 52.0)
    monkeypatch.setattr(config, "RECEIVER_LON", 4.0)
    monkeypatch.setattr(config, "MAX_RANGE_NM", 300)
    receiver = AircraftState()
    # Delivery took two milliseconds; receiver observations are one millisecond apart.
    for delta, raw in enumerate(("8D40621D58C386435CC412692AD6", "8D40621D58C382D690C8AC2863A7")):
        receiver.process_message({"raw": bytes.fromhex(raw), "timestamp": 300*TICKS_PER_S+12000*delta,
                                  "signal": 40, "received_wall": NOW + 0.002 * delta, "received_mono": 20.0 + 0.002 * delta})
    pos, = receiver.get_positions_snapshot(for_radar=True)
    meta = pos["radar_position"]
    assert meta["clock"] == receiver.radar_clock_generation()[0]
    assert (meta["source"], meta["receipt_ts"], meta["epoch"], meta["ticks"]) == ("beast_adsb", NOW + 0.002, 0, 12000)
    assert NOW < pos["last_pos_ts"] < meta["receipt_ts"]
    receiver._timing_arrival_ref(1, None, 21.0)
    pos, = receiver.get_positions_snapshot(for_radar=True)
    assert pos["radar_position"] is None  # pre-restart coordinates are still a display fact


def test_position_drain_combines_writes_and_preserves_frame_order():
    class Wire(io.BytesIO):
        writes = 0

        def write(self, data):
            self.writes += 1
            return super().write(data)

    client = RadarCoreClient("/unused")
    wire = Wire()
    for address in range(1, 128):
        send(client, address)
    client.withdraw_position(128)
    assert client._drain_pending_positions(wire, 1) == 128
    assert wire.writes == 1
    messages = list(frames(wire))
    assert [m["c"] for m in messages[:-1]] == list(range(1, 128))
    assert messages[-1]["v"] == {"c": 128, "r": 128}
    assert client.stats()["position_updates_sent"] == 128


def test_position_drain_completes_short_writes():
    class ShortWire(io.BytesIO):
        def write(self, data):
            return super().write(data[:19])

    client = RadarCoreClient("/unused")
    wire = ShortWire()
    send(client, 1)
    send(client, 2)
    assert client._drain_pending_positions(wire, 1) == 2
    assert [m["c"] for m in frames(wire)] == [1, 2]


def test_position_drain_failed_write_accounts_for_entire_batch(monkeypatch):
    class BrokenWire:
        def write(self, data):
            raise BrokenPipeError

    client = RadarCoreClient("/unused")
    disconnected = []
    monkeypatch.setattr(client, "_drop_connection", disconnected.append)
    send(client, 1)
    send(client, 2)
    assert client._drain_pending_positions(BrokenWire(), 9) is None
    assert disconnected == [9]
    stats = client.stats()
    assert stats["position_updates_sent"] == 0
    assert stats["position_updates_dropped"] == 2

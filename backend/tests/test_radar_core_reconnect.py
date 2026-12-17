"""Exercise the real sender/receiver reconnect loop over unnamed local sockets."""

import socket
import threading
import time

from radar_core import protocol as P
from radar_core.client import RadarCoreClient


def read_until(reader, predicate):
    while True:
        message = P.dispatch(P.read_frame(reader))
        if predicate(message):
            return message


def eventually(check, timeout=3.0):
    deadline = time.monotonic() + timeout
    while not check():
        assert time.monotonic() < deadline, "condition was not observed before timeout"
        time.sleep(0.002)


def native_reply(icao, epoch):
    return (float(icao), 7, icao, None,
            {"v": 1, "src": "test", "epoch": epoch, "ticks": 12 * icao, "raw": 12 * icao})


def test_automatic_reconnect_discards_backlog_but_keeps_ready_traffic(monkeypatch):
    # The production sender and reader share one stream each generation.
    # Only pathname dialing is replaced, so no filesystem listener is needed.
    client_sock1, peer1 = socket.socketpair()
    client_sock2, peer2 = socket.socketpair()
    allow_reconnect = threading.Event()
    peers = iter((client_sock1, client_sock2))
    connected_count = 0

    class ConnectedSocket:
        def __init__(self, real):
            self.real = real

        def connect(self, path):
            assert path == "/unused"

        def __getattr__(self, key):
            return getattr(self.real, key)

    def dial(_family, _kind):
        nonlocal connected_count
        if connected_count and not allow_reconnect.is_set():
            raise ConnectionRefusedError("test keeps the worker offline")
        connected_count += 1
        return ConnectedSocket(next(peers))

    monkeypatch.setattr(socket, "socket", dial)
    client = RadarCoreClient("/unused", reconnect_delay_s=0.01)
    set_connected = client._connected.set

    def on_connected():
        set_connected()
        if client._conn_generation == 2:
            # Deterministically admit while the socket has been published as
            # available but before the sender has sent startup controls.
            client.send_radar_events([native_reply(addr, 1) for addr in (11, 12)])
            now = time.time()
            client.send_position_update(11, 51, 0, None, now, provenance={
                "source": "readsb_adsb", "time_basis": "seen_pos_estimate", "expires_at": now + 10,
            })

    monkeypatch.setattr(client._connected, "set", on_connected)
    peer1.settimeout(3)
    peer2.settimeout(3)
    first = peer1.makefile("rb", buffering=0)
    next_reader = peer2.makefile("rb", buffering=0)
    try:
        client.start()
        read_until(first, lambda m: m["t"] == P.MSG_SNAPSHOT_REQ)
        peer1.shutdown(socket.SHUT_RDWR)
        eventually(lambda: not client.is_connected())
        client.send_radar_events([native_reply(addr, 0) for addr in (1, 2, 3)])
        now = time.time()
        client.send_position_update(1, 51, 0, None, now, provenance={
            "source": "readsb_adsb", "time_basis": "seen_pos_estimate", "expires_at": now + 10,
        })
        allow_reconnect.set()
        read_until(next_reader, lambda m: m["t"] == P.MSG_SNAPSHOT_REQ)
        position = read_until(next_reader, lambda m: m["t"] == P.MSG_POSITION_UPDATE)
        assert position["c"] == 11
        received = []
        while len(received) < 2:
            batch = read_until(next_reader, lambda m: m["t"] in (P.MSG_RADAR_EVENT, P.MSG_RADAR_EVENT_BATCH))
            received.extend(batch["e"] if batch["t"] == P.MSG_RADAR_EVENT_BATCH else [batch])
        assert [m["c"] for m in received] == [11, 12]
        assert all(m["clock"]["epoch"] == 1 for m in received)
        eventually(lambda: client._outstanding_events() == 0)
        stats = client.stats()
        assert stats["radar_events_sent_total"] == 2 and stats["radar_events_dropped_total"] == 3
        assert stats["radar_events_write_failed_total"] == 0 and stats["position_updates_dropped"] == 1
    finally:
        client.stop()
        first.close()
        next_reader.close()
        peer1.close()
        peer2.close()
        client_sock1.close()
        client_sock2.close()

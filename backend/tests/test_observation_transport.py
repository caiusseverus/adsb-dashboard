"""Exercise the isolated Unix datagram adapter and the same decoder offline."""
import json
import os
from pathlib import Path
import socket
import time
from types import SimpleNamespace

import pytest

from radar.localise_observations import ObservationStore
from radar.observation_transport import MAX_DATAGRAM, ObservationReceiver


def test_transport_errors_and_unavailable_socket(tmp_path):
    path = tmp_path / "occupied"
    path.write_text("unrelated")
    reader = ObservationReceiver(str(path), None)
    reader.start()
    assert not reader.stats()["running"]
    assert reader.accept(b"[") == 0
    assert reader.accept(b" " * (MAX_DATAGRAM + 1)) == 0
    assert reader.accept(b'{"version": 3}') == 0
    assert reader.stats()["transport_errors"] == 3
    assert reader.stats()["version_mismatch"] == 1
    reader.stop()
    assert path.read_text() == "unrelated"


def test_a_socket_left_by_a_killed_server_is_replaced_but_one_in_use_is_not(tmp_path):
    path = str(tmp_path / "input")
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as other:
        other.bind(path)
        reader = ObservationReceiver(path, None)
        reader.start()
        assert not reader.stats()["running"]
    assert Path(path).exists()
    reader.start()
    assert reader.stats()["running"]
    reader.stop()
    assert not Path(path).exists()


def test_transport_socket_matches_offline(tmp_path):
    aircraft = SimpleNamespace(get_aircraft_live=lambda code: dict(icao=code, age=1, msg_count=4))
    live = ObservationReceiver(str(tmp_path / "input"), aircraft)
    offline = ObservationReceiver("", aircraft)
    batch = dict(version=1, receiver="local", session="abc", epoch=1, generation=2,
                 dropped=0, events=[dict(icao=101, code=7, replies=1, seq=1, burst_id=1, reason="unlisted",
                                         centroid_us=123.0)])
    raw = json.dumps(batch).encode()
    live.start()
    try:
        assert live.stats()["running"]
        offline.store.reconnect()
        assert offline.accept(raw) == 1
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as writer:
            writer.sendto(raw, live.path)
        deadline = time.monotonic() + 2
        while not live.stats()["last_seq"] and time.monotonic() < deadline:
            time.sleep(.005)
        assert live.store.snapshot() == offline.store.snapshot()
        assert live.target(101).eligible
    finally:
        live.stop()
    assert not Path(live.path).exists()


@pytest.mark.skipif(not os.getenv("LOCALISE_TEST_NDJSON"), reason="requires Go replay datagrams")
def test_recorded_batches_over_socket(tmp_path):
    # Freeze elapsed wall time so both replicas evict at the same receiver watermark.
    def replica(path):
        return ObservationReceiver(str(path), None, store=ObservationStore(clock=lambda: 0.0))

    offline, live = replica("unused"), replica(tmp_path / "capture")
    offline.store.reconnect()
    live.start()
    try:
        assert live.stats()["running"]
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sender:
            sender.settimeout(2)
            with open(os.environ["LOCALISE_TEST_NDJSON"], "rb") as stream:
                total = 0
                for line in stream:
                    raw = line.rstrip()
                    events = json.loads(raw)["events"]
                    assert offline.accept(raw) == len(events)
                    total += len(events)
                    sender.sendto(raw, live.path)
        deadline = time.monotonic() + 3
        while live.stats().get("admitted", 0) < total and time.monotonic() < deadline:
            time.sleep(.005)
        assert total > 0 and total == live.stats()["admitted"]
        assert offline.store.stats() == live.store.stats()
        assert offline.store.snapshot() == live.store.snapshot()
        assert live.stats()["transport_errors"] == 0
    finally:
        live.stop()

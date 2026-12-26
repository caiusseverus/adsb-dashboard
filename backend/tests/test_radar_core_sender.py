"""What the worker connection may lose, and what it must not.

Radar events are worth sending only while fresh. Settings and resets must
arrive, in the right order, whatever the event queue or connection does.
"""

import io
import queue
import threading
import time
from unittest.mock import MagicMock

from radar_core import protocol as P
from radar_core.client import RadarCoreClient


class _Wire(io.BytesIO):
    """A connection that can break on the first frame whose message matches."""

    def __init__(self, breaks_on=None):
        super().__init__()
        self._breaks_on = breaks_on

    def write(self, data):
        if self._breaks_on is not None:
            wire = io.BytesIO(data)
            while wire.tell() < len(data):
                if self._breaks_on(P.dispatch(P.read_frame(wire))):
                    raise OSError("broken pipe")
        return super().write(data)

    def messages(self):
        reader = io.BytesIO(self.getvalue())
        out = []
        while True:
            try:
                out.append(P.dispatch(P.read_frame(reader)))
            except EOFError:
                return [m for m in out if m["t"] != P.MSG_SNAPSHOT_REQ]


class _Link:
    """Runs the real sender loop over fake connections."""

    def __init__(self, monkeypatch, *wires, **kwargs):
        self.wires = list(wires) or [_Wire()]
        self.client = RadarCoreClient("/tmp/unused-radar-core.sock", reconnect_delay_s=0.01, **kwargs)
        self.generation = 1
        self.observed_generation = 0
        monkeypatch.setattr(self.client, "_ensure_connection", self._ensure)
        monkeypatch.setattr(self.client, "_drop_connection", self._drop)

    def _ensure(self):
        if self.generation != self.observed_generation:
            if self.generation > 1:
                self.client._discard_reconnect_backlog()
            self.observed_generation = self.generation
            self.client._connected.set()
        return self.generation, None, self.wires[self.generation - 1]

    def _drop(self, generation=None):
        if generation is None or generation == self.generation:
            self.client._connected.clear()
            self.generation += 1
            if len(self.wires) < self.generation:
                self.wires.append(_Wire())

    def run_until(self, done, timeout_s=3.0):
        thread = threading.Thread(target=self.client._sender_loop, daemon=True)
        thread.start()
        deadline = time.monotonic() + timeout_s
        while not done() and time.monotonic() < deadline:
            time.sleep(0.005)
        time.sleep(0.02)
        alive = thread.is_alive()
        self.client._stop_event.set()
        thread.join(timeout=2.0)
        assert alive, "the sender thread ended"
        assert done(), "nothing arrived in time"


def _config(key, value):
    return {"t": P.MSG_CONFIG_UPDATE, "k": key, "v": value}


def _events(messages):
    out = []
    for m in messages:
        out += m["e"] if m["t"] == P.MSG_RADAR_EVENT_BATCH else [m] if m["t"] == P.MSG_RADAR_EVENT else []
    return [e["a"] for e in out]


# Until 15 Dec 2026 this also queued a RESET_IID, and the next test a reset
# with a setting; resets went with each code's own sync.
def test_full_event_queue_cannot_lose_a_setting(monkeypatch):
    link = _Link(monkeypatch)
    link.client._send_queue = queue.Queue(maxsize=1)
    link.client.send_radar_event(1.0, 7, 0xABCDEF, None)
    link.client.send_config_update("IID_RADARS:7", {"radars": []})
    link.client.send_config_update("IID_RADARS:8", {"radars": []})
    link.run_until(lambda: len(link.wires[0].messages()) == 3)
    assert link.wires[0].messages()[:2] == [
        _config("IID_RADARS:7", {"radars": []}), _config("IID_RADARS:8", {"radars": []}),
    ]
    assert link.client.stats()["config_updates_dropped_total"] == 0


def test_only_the_latest_value_of_a_setting_is_sent(monkeypatch):
    link = _Link(monkeypatch)
    for value in (4.0, 4.1, 4.2):
        link.client.send_config_update("IID_BASE_PERIOD_S:7", value)
    link.run_until(link.wires[0].messages)
    assert link.wires[0].messages() == [_config("IID_BASE_PERIOD_S:7", 4.2)]


# Until 15 Dec 2026 (stage 4b-4e) test_reset_stays_ahead_of_the_period_learned_after_it tested RESET_IID or IID_STATE, which went with each code's own sync.

def test_settings_are_sent_again_after_a_failed_write(monkeypatch):
    link = _Link(monkeypatch, _Wire(breaks_on=lambda m: m["t"] == P.MSG_CONFIG_UPDATE))
    link.client.send_config_update("IID_RADARS:7", {"radars": []})
    link.client.send_config_update("IID_RADARS:8", {"radars": []})
    link.run_until(lambda: len(link.wires) > 1 and len(link.wires[1].messages()) == 2)
    assert link.wires[1].messages() == [
        _config("IID_RADARS:7", {"radars": []}), _config("IID_RADARS:8", {"radars": []}),
    ]


# Until 15 Dec 2026 (stage 4b-4e) test_waiting_reset_cannot_wipe_the_settings_restored_on_connect tested RESET_IID or IID_STATE, which went with each code's own sync.

def test_events_held_through_a_disconnect_are_discarded_and_counted(monkeypatch):
    link = _Link(monkeypatch, _Wire(), _Wire())
    link.generation = 2
    for arrival in (1.0, 2.0, 3.0):
        link.client.send_radar_event(arrival, 7, 0xABCDEF, None)
    link.run_until(lambda: link.client._send_queue.empty() and link.client.stats()["snapshots_requested"])
    stats = link.client.stats()
    assert _events(link.wires[1].messages()) == []
    assert stats["radar_events_dropped_total"] == 3
    assert stats["dropped_by_iid"] == {7: 3}


def test_events_queued_before_the_first_connection_are_sent(monkeypatch):
    link = _Link(monkeypatch)
    link.client.send_radar_event(1.0, 7, 0xABCDEF, None)
    link.run_until(link.wires[0].messages)
    assert _events(link.wires[0].messages()) == [1.0]


def test_sender_survives_an_oversized_frame(monkeypatch):
    link = _Link(monkeypatch)
    real, failed = P.write_frame, []

    def write_frame(wfile, payload):
        if not failed and P.dispatch(payload)["t"] == P.MSG_RADAR_EVENT:
            failed.append(1)
            raise P.FrameTooLargeError("too big")
        real(wfile, payload)

    monkeypatch.setattr(P, "write_frame", write_frame)
    link.client.send_radar_event(1.0, 7, 0xABCDEF, None)

    def done():
        if failed and link.client._send_queue.empty() and link.generation > 1:
            link.client.send_radar_event(2.0, 7, 0xABCDEF, None)
            time.sleep(0.02)
        return len(link.wires) > 1 and 2.0 in _events(link.wires[1].messages())

    link.run_until(done)
    stats = link.client.stats()
    assert stats["radar_events_write_failed_total"] == 1
    assert stats["sender_loop_errors"] == 1


def test_sender_survives_a_fault_while_building_the_settings(monkeypatch):
    link = _Link(monkeypatch)
    calls = []

    def configs():
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("bad model")
        return {"IID_VERIFIED_MODEL:7": {"base_period_s": 5.0}}

    link.client.verified_model_configs = configs
    link.run_until(lambda: len(link.wires) > 1 and link.wires[1].messages())
    assert link.wires[1].messages() == [_config("IID_VERIFIED_MODEL:7", {"base_period_s": 5.0})]
    assert link.client.stats()["sender_loop_errors"] == 1


def test_setting_that_cannot_be_encoded_does_not_block_the_rest(monkeypatch):
    link = _Link(monkeypatch)
    link.client.send_config_update("BAD", object())
    link.client.send_config_update("GOOD", 1)
    link.run_until(link.wires[0].messages)
    assert link.wires[0].messages() == [_config("GOOD", 1)]
    assert link.generation == 1
    assert link.client.stats()["config_updates_dropped_total"] == 1


def test_stats_and_position_updates_cannot_deadlock():
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    stop = time.monotonic() + 1.0

    def positions():
        while time.monotonic() < stop:
            client.send_position_update(0xABCDEF, 51.0, 0.0, None, 1.0)

    def stats():
        while time.monotonic() < stop:
            client.stats()

    threads = [threading.Thread(target=f, daemon=True) for f in (positions, positions, stats, stats)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=4.0)
    assert not any(t.is_alive() for t in threads), "deadlock"


def test_stalled_batch_write_does_not_block_bounded_admission(monkeypatch):
    entered = threading.Event()
    release = threading.Event()
    admitted = threading.Event()

    def stall(message):
        if message["t"] == P.MSG_RADAR_EVENT_BATCH:
            entered.set()
            release.wait(3)
        return False

    wire = _Wire(stall)
    link = _Link(monkeypatch, wire, radar_event_batch_wait_s=1)
    client = link.client
    client._send_queue = queue.Queue(2)
    replies = [(float(i), 7, 0xABCDEF, None) for i in range(5)]
    client.send_radar_events(replies[:2])

    def produce():
        client.send_radar_events(replies[2:])
        admitted.set()

    sender = threading.Thread(target=client._sender_loop, daemon=True)
    producer = threading.Thread(target=produce, daemon=True)
    sender.start()
    try:
        assert entered.wait(1)
        producer.start()
        assert admitted.wait(1)
        assert client._send_queue.full()
        assert client.stats()["dropped_by_iid"] == {7: 1}
    finally:
        release.set()
        client._stop_event.set()
        sender.join(2)
    assert not sender.is_alive()
    assert _events(wire.messages())[:2] == [0.0, 1.0]


def test_position_write_failure_does_not_send_radar_batch_on_dead_connection(monkeypatch):
    dead = _Wire(breaks_on=lambda msg: msg["t"] == P.MSG_POSITION_UPDATE)
    link = _Link(monkeypatch, dead, _Wire())
    link.client.send_position_update(0xABCDEF, 51.0, 0, None, 1000.0)
    link.client.send_radar_event(1.0, 7, 0xABCDEF, None)
    link.run_until(lambda: link.client.stats()["snapshots_requested"] == 2)
    assert _events(dead.messages()) == [] and _events(link.wires[1].messages()) == []
    stats = link.client.stats()
    assert stats["position_updates_dropped"] == 1
    assert stats["radar_events_dropped_total"] == 1
    assert stats["radar_events_write_failed_total"] == 0


def test_replies_from_before_the_worker_was_there_are_not_sent_as_new(monkeypatch):
    client = RadarCoreClient("/tmp/unused-radar-core.sock")
    client.send_config_update("RECEIVER_LAT", 1.0)
    client.send_radar_events([(float(i), 1, 1, None) for i in range(50)])
    monkeypatch.setattr("radar_core.client.socket.socket", lambda *a: MagicMock())
    assert client._ensure_connection() is not None
    assert client._send_queue.qsize() == 0
    assert client._outstanding_events() == 0
    assert client._pending_control, "settings still go"

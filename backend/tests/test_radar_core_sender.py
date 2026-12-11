"""What the worker connection may lose, and what it must not.

Radar events are worth sending only while fresh. Settings and resets must
arrive, in the right order, whatever the event queue or connection does.
"""

import io
import queue
import threading
import time

from radar_core import protocol as P
from radar_core.client import RadarCoreClient


class _Wire(io.BytesIO):
    """A connection that can break on the first frame whose message matches."""

    def __init__(self, breaks_on=None):
        super().__init__()
        self._breaks_on = breaks_on

    def write(self, data):
        if self._breaks_on is not None and len(data) > 4 and self._breaks_on(P.dispatch(bytes(data))):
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
        monkeypatch.setattr(self.client, "_ensure_connection", lambda: (self.generation, None, self.wires[self.generation - 1]))
        monkeypatch.setattr(self.client, "_drop_connection", self._drop)

    def _drop(self, generation=None):
        if generation is None or generation == self.generation:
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


def _reset(iid):
    return {"t": P.MSG_RESET_IID, "i": iid}


def _events(messages):
    out = []
    for m in messages:
        out += m["e"] if m["t"] == P.MSG_RADAR_EVENT_BATCH else [m] if m["t"] == P.MSG_RADAR_EVENT else []
    return [e["a"] for e in out]


def test_full_event_queue_cannot_lose_a_setting_or_a_reset(monkeypatch):
    link = _Link(monkeypatch)
    link.client._send_queue = queue.Queue(maxsize=1)
    link.client.send_radar_event(1.0, 7, 0xABCDEF, None)
    link.client.send_config_update("IID_BASE_PERIOD_S:7", 4.0)
    assert link.client.send_reset_iid(8) is True
    link.run_until(lambda: len(link.wires[0].messages()) == 3)
    assert link.wires[0].messages()[:2] == [_config("IID_BASE_PERIOD_S:7", 4.0), _reset(8)]
    assert link.client.stats()["config_updates_dropped_total"] == 0


def test_only_the_latest_value_of_a_setting_is_sent(monkeypatch):
    link = _Link(monkeypatch)
    for value in (4.0, 4.1, 4.2):
        link.client.send_config_update("IID_BASE_PERIOD_S:7", value)
    link.run_until(link.wires[0].messages)
    assert link.wires[0].messages() == [_config("IID_BASE_PERIOD_S:7", 4.2)]


def test_reset_stays_ahead_of_the_period_learned_after_it(monkeypatch):
    link = _Link(monkeypatch)
    link.client.send_config_update("IID_BASE_PERIOD_S:7", 4.0)  # learned before the reset, so obsolete
    link.client.send_config_update("IID_BASE_PERIOD_S:8", 6.0)
    link.client.send_reset_iid(7)
    link.client.send_config_update("IID_BASE_PERIOD_S:7", 5.0)
    link.run_until(lambda: len(link.wires[0].messages()) >= 3)
    assert link.wires[0].messages() == [
        _config("IID_BASE_PERIOD_S:8", 6.0), _reset(7), _config("IID_BASE_PERIOD_S:7", 5.0),
    ]


def test_setting_and_reset_are_sent_again_after_a_failed_write(monkeypatch):
    link = _Link(monkeypatch, _Wire(breaks_on=lambda m: m["t"] in (P.MSG_CONFIG_UPDATE, P.MSG_RESET_IID)))
    link.client.send_reset_iid(7)
    link.client.send_config_update("IID_BASE_PERIOD_S:7", 5.0)
    link.run_until(lambda: len(link.wires) > 1 and len(link.wires[1].messages()) == 2)
    assert link.wires[1].messages() == [_reset(7), _config("IID_BASE_PERIOD_S:7", 5.0)]


def test_waiting_reset_cannot_wipe_the_settings_restored_on_connect(monkeypatch):
    link = _Link(monkeypatch)
    link.client.verified_model_configs = lambda: {"IID_VERIFIED_MODEL:7": {"base_period_s": 5.0}}
    link.client.send_reset_iid(7)
    link.run_until(lambda: len(link.wires[0].messages()) == 2)
    assert link.wires[0].messages() == [_reset(7), _config("IID_VERIFIED_MODEL:7", {"base_period_s": 5.0})]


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

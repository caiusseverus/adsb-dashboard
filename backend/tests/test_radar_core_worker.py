import os
import socket
import subprocess
import sys
import textwrap

from radar_core.worker import RadarCoreWorker


def _write_fake_radar_core(path: str) -> None:
    script = textwrap.dedent(
        """\
        #!/usr/bin/env python3
        import argparse
        import os
        import signal
        import socket
        import time

        parser = argparse.ArgumentParser()
        parser.add_argument("--socket", required=True)
        args = parser.parse_args()

        os.makedirs(os.path.dirname(args.socket), exist_ok=True)
        try:
            os.remove(args.socket)
        except FileNotFoundError:
            pass

        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv.bind(args.socket)
        srv.listen(1)
        srv.settimeout(0.2)

        running = True
        def _stop(*_):
            nonlocal_running[0] = False

        nonlocal_running = [True]
        signal.signal(signal.SIGTERM, _stop)
        signal.signal(signal.SIGINT, _stop)

        while nonlocal_running[0]:
            try:
                conn, _ = srv.accept()
                conn.close()
            except TimeoutError:
                pass
            except OSError:
                break
            time.sleep(0.01)

        srv.close()
        """
    )
    with open(path, "w", encoding="utf-8") as f:
        f.write(script)
    os.chmod(path, 0o755)


def test_radar_core_worker_managed_start_and_stop(tmp_path):
    fake_bin = tmp_path / "fake-radar-core"
    sock_path = tmp_path / "run" / "radar-core.sock"
    _write_fake_radar_core(str(fake_bin))

    worker = RadarCoreWorker(
        binary_path=str(fake_bin),
        socket_path=str(sock_path),
        managed=True,
        startup_timeout_s=3.0,
    )

    assert worker.start() is True
    running = worker.stats()
    assert running["state"] == "running"
    assert running["started_by_backend"] is True
    assert running["socket_ready"] is True

    worker.stop()
    stopped = worker.stats()
    assert stopped["started_by_backend"] is False
    assert stopped["state"] == "stopped"


def test_radar_core_worker_external_mode_uses_existing_socket(tmp_path):
    sock_path = str(tmp_path / "existing.sock")
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(sock_path)
    server.listen(1)
    try:
        worker = RadarCoreWorker(
            binary_path="/nonexistent/radar-core",
            socket_path=sock_path,
            managed=False,
            startup_timeout_s=0.5,
        )
        assert worker.start() is True
        stats = worker.stats()
        assert stats["started_by_backend"] is False
        assert stats["state"] in {"ready_external_socket", "running_external"}
    finally:
        server.close()


def test_radar_core_worker_reports_missing_binary(tmp_path):
    worker = RadarCoreWorker(
        binary_path=str(tmp_path / "missing-radar-core"),
        socket_path=str(tmp_path / "radar-core.sock"),
        managed=True,
        startup_timeout_s=0.5,
    )
    assert worker.start() is False
    stats = worker.stats()
    assert stats["state"] == "error"
    assert "not found" in (stats["last_error"] or "")


def test_radar_core_worker_removes_stale_socket_file(tmp_path):
    fake_bin = tmp_path / "fake-radar-core"
    sock_path = tmp_path / "run" / "radar-core.sock"
    _write_fake_radar_core(str(fake_bin))
    sock_path.parent.mkdir(parents=True, exist_ok=True)
    sock_path.write_text("stale", encoding="utf-8")

    worker = RadarCoreWorker(
        binary_path=str(fake_bin),
        socket_path=str(sock_path),
        managed=True,
        startup_timeout_s=3.0,
    )

    assert worker.start() is True
    stats = worker.stats()
    assert stats["running"] is True
    assert stats["socket_exists"] is True
    worker.stop()


def test_radar_core_worker_start_is_idempotent_while_running(tmp_path):
    fake_bin = tmp_path / "fake-radar-core"
    sock_path = tmp_path / "run" / "radar-core.sock"
    _write_fake_radar_core(str(fake_bin))

    worker = RadarCoreWorker(
        binary_path=str(fake_bin),
        socket_path=str(sock_path),
        managed=True,
        startup_timeout_s=3.0,
    )

    assert worker.start() is True
    first = worker.stats()
    assert first["pid"] is not None

    assert worker.start() is True
    second = worker.stats()
    assert second["pid"] == first["pid"]
    assert second["running"] is True

    worker.stop()


def test_radar_core_worker_marks_exited_process_not_running(tmp_path):
    sock_path = tmp_path / "run" / "radar-core.sock"
    worker = RadarCoreWorker(
        binary_path=sys.executable,
        socket_path=str(sock_path),
        managed=True,
        startup_timeout_s=0.5,
    )

    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait(timeout=2.0)
    worker._process = proc
    worker._started_by_backend = True
    worker._state = "running"

    stats = worker.stats()
    assert stats["running"] is False
    assert stats["exit_code"] is None
    assert stats["pid"] is None
    assert stats["state"] == "exited"
    assert "exit=0" in (stats["last_error"] or "")
    assert worker.stats()["started_by_backend"] is False


class _Clock:
    def __init__(self, now: float = 0.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def test_a_worker_that_dies_is_restarted(tmp_path):
    fake_bin = tmp_path / "fake-radar-core"
    sock_path = tmp_path / "run" / "radar-core.sock"
    _write_fake_radar_core(str(fake_bin))
    clock = _Clock(100.0)
    worker = RadarCoreWorker(
        binary_path=str(fake_bin), socket_path=str(sock_path), managed=True, startup_timeout_s=3.0, clock=clock,
    )
    assert worker.start() is True
    first = worker.stats()["pid"]
    worker._process.kill()
    worker._process.wait(timeout=2.0)

    assert worker.supervise_once() is False, "found dead: waits before the first restart"
    assert worker.stats()["next_restart_in_s"] == 5.0
    clock.now = 104.0
    assert worker.supervise_once() is False
    clock.now = 105.0
    assert worker.supervise_once() is True
    stats = worker.stats()
    assert stats["running"] is True and stats["pid"] != first
    assert (stats["restarts"], stats["next_restart_in_s"]) == (1, None)
    worker.stop()


def test_a_worker_that_will_not_start_is_retried_ever_more_slowly(tmp_path):
    clock = _Clock()
    worker = RadarCoreWorker(
        binary_path=str(tmp_path / "no-such-radar-core"), socket_path=str(tmp_path / "s.sock"), managed=True, clock=clock,
    )
    assert worker.start() is False
    worker.supervise_once()  # found not running
    waits = []
    for _ in range(9):
        wait = worker.stats()["next_restart_in_s"]
        waits.append(wait)
        clock.now += wait - 0.5
        assert worker.supervise_once() is False
        clock.now += 0.5
        assert worker.supervise_once() is True
    assert waits == [5, 10, 20, 40, 80, 160, 300, 300, 300]
    stats = worker.stats()
    assert stats["restarts"] == 9 and stats["running"] is False
    assert "not found" in stats["last_error"]


def test_restarts_go_on_after_days_of_failures(tmp_path):
    clock = _Clock()
    worker = RadarCoreWorker(binary_path=str(tmp_path / "no-such"), socket_path=str(tmp_path / "s.sock"), managed=True, clock=clock)
    worker._failures = 5000
    worker.supervise_once()
    clock.now = 300.0
    assert worker.supervise_once() is True
    assert worker.stats()["next_restart_in_s"] == 300.0


def test_a_worker_found_running_counts_as_running_while_it_answers(tmp_path, monkeypatch):
    import radar_core.worker as module
    probes = []
    monkeypatch.setattr(module, "_socket_is_listening", lambda path: probes.append(path) or True)
    clock, connected = _Clock(), [True]
    worker = RadarCoreWorker(binary_path=str(tmp_path / "no-such"), socket_path=str(tmp_path / "s.sock"), managed=True,
                             clock=clock, client_connected=lambda: connected[0])
    try:
        assert worker.start() is True
        for clock.now in range(1, 20):
            assert worker.supervise_once() is False
        assert worker.stats()["restarts"] == 0 and worker.stats()["socket_ready"] is True
        assert len(probes) == 1, "no more probes while the client is connected"
    finally:
        worker._socket_ready_stop.set()
        worker._socket_ready_thread.join(5)
    worker._socket_ready_cache = False  # it went away
    monkeypatch.setattr(module, "_socket_is_listening", lambda path: False)
    clock.now = 100.0
    assert worker.supervise_once() is False
    clock.now = 105.0
    assert worker.supervise_once() is True


def test_an_external_worker_is_not_restarted(tmp_path):
    worker = RadarCoreWorker(binary_path="unused", socket_path=str(tmp_path / "s.sock"), managed=False, startup_timeout_s=0.2)
    assert worker.supervise_once() is False
    assert worker.stats()["restarts"] == 0


def test_the_page_is_told_why_radar_is_off(monkeypatch):
    import main

    class _Client:
        def __init__(self, connected):
            self.connected = connected

        def is_connected(self):
            return self.connected

    assert main._radar_availability(True, _Client(True), {}) == {"available": True, "unavailable_reason": None}
    monkeypatch.setattr(main.config, "DEBUG_TOOLS", False)
    missing = {"last_error": "radar-core binary not found at '/opt/x/radar-core'", "next_restart_in_s": 79.6}
    off = main._radar_availability(True, _Client(False), missing)
    assert off == {"available": False, "unavailable_reason": "the radar service is not installed; next restart in 80 s"}
    # Paths and program output are for developers.
    crashed = {"last_error": "radar-core exited before readiness (exit=2); stderr=panic: /opt/x"}
    assert main._radar_availability(True, None, crashed)["unavailable_reason"] == "the radar service is not running"
    assert main._radar_fault(crashed["last_error"]) is None
    monkeypatch.setattr(main.config, "DEBUG_TOOLS", True)
    assert "panic" in main._radar_availability(True, None, crashed)["unavailable_reason"]
    assert main._radar_availability(True, None, {})["unavailable_reason"] == "the radar service is not running"
    assert main._radar_availability(False, None, {})["unavailable_reason"] == "turned off in the server settings"


def test_stopping_during_a_restart_leaves_no_worker_behind(tmp_path, monkeypatch):
    import threading

    import radar_core.worker as module
    binary = tmp_path / "worker"
    binary.write_text("")
    binary.chmod(0o755)
    clock = _Clock(10.0)
    worker = RadarCoreWorker(binary_path=str(binary), socket_path=str(tmp_path / "s.sock"), managed=True, clock=clock)
    worker._retry_at = 9.0
    monkeypatch.setattr(module, "_socket_is_listening", lambda path: False)
    monkeypatch.setattr(worker, "_start_socket_ready_prober", lambda: None)
    launching, stopped, ended = threading.Event(), threading.Event(), []

    class _Child:
        pid = None
        stdout = stderr = None

        def poll(self):
            return 0 if ended else None

        def terminate(self):
            ended.append(True)

        def wait(self, timeout=None):
            return 0

    def _launch(*args, **kwargs):
        launching.set()
        stopped.wait(5)
        return _Child()

    monkeypatch.setattr(module.subprocess, "Popen", _launch)
    worker.start_supervisor(interval_s=0.01)
    assert launching.wait(5)
    stopper = threading.Thread(target=worker.stop)
    stopper.start()
    while not worker._stopping:
        time.sleep(0.005)
    stopped.set()
    stopper.join(5)
    assert not stopper.is_alive() and ended
    assert worker.stats()["running"] is False

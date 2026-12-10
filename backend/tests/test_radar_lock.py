"""The radar lock is taken several times per DF11 event, so it must stay cheap."""

import os
import threading

from radar.sweep import ProfilingLock


def test_taking_the_lock_reads_no_files(monkeypatch):
    # A file check releases the interpreter lock. With another thread busy, each
    # one can stall the event thread for milliseconds until its queue overflows.
    lock = ProfilingLock()
    checks = []
    real_stat = os.stat
    monkeypatch.setattr(os, "stat", lambda *a, **k: checks.append(a) or real_stat(*a, **k))
    with lock:
        pass
    monkeypatch.undo()
    assert checks == []


def test_snapshot_names_the_owner_and_how_long_it_held():
    lock = ProfilingLock()
    with lock:
        held = lock.snapshot()
    released = lock.snapshot()
    assert held["held"] is True
    assert held["owner_thread"] == threading.current_thread().name
    assert released["held"] is False
    assert released["owner_thread"] is None
    assert released["last_owner_thread"] == threading.current_thread().name
    assert released["max_hold_ms"] >= 0.0

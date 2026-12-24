"""Private, best-effort radar observation input. Never runs on the radar IPC reader."""
from __future__ import annotations

import json
import logging
import os
import socket
import stat
import threading

from radar.localise_observations import ObservationStore

log = logging.getLogger(__name__)
MAX_DATAGRAM = 60 * 1024



def _clear_left_over(path):
    """Remove a socket that a server which did not stop cleanly left behind; anything else stays."""
    try:
        if not stat.S_ISSOCK(os.lstat(path).st_mode):
            return
    except FileNotFoundError:
        return
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as probe:
        try:
            probe.connect(path)
        except ConnectionRefusedError:
            os.unlink(path)


class ObservationReceiver:
    def __init__(self, path, aircraft, *, store=None):
        self.path = path
        self.store = store if store is not None else ObservationStore()
        self._aircraft = aircraft
        self._stop = threading.Event()
        self._thread = None
        self._errors = 0

    def target(self, icao):
        return self.store.target(icao, self._aircraft.get_aircraft_live(f"{icao:06X}"))

    def accept(self, data):
        """Shared decoder for recorded datagrams and the live socket."""
        try:
            if len(data) > MAX_DATAGRAM:
                raise ValueError("oversize datagram")
            batch = json.loads(data)
            if not isinstance(batch, dict):
                raise ValueError("invalid envelope")
            return self.store.ingest_batch(batch)
        except (ValueError, TypeError, OverflowError, RecursionError):
            self._errors += 1
            return 0

    def stats(self):
        return {**self.store.stats(), "transport_errors": self._errors,
                "running": bool(self._thread and self._thread.is_alive())}

    def start(self):
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self.store.reconnect()
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        try:
            sock.settimeout(0.2)
            _clear_left_over(self.path)
            sock.bind(self.path)
            self._inode = os.stat(self.path).st_ino
            os.chmod(self.path, 0o600)
        except OSError:
            sock.close()
            self._errors += 1
            log.exception("Observation capture unavailable, radar ingestion continues")
            return
        self._thread = threading.Thread(target=self._receive, args=(sock,),
                                        name="localise-observations", daemon=True)
        self._thread.start()

    def _receive(self, sock):
        with sock:
            while not self._stop.is_set():
                try:
                    self.accept(sock.recv(MAX_DATAGRAM + 1))
                except socket.timeout:
                    continue
                except OSError:
                    self._errors += 1
                    log.exception("Observation socket failed")
                    break

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=1)
            try:
                if os.lstat(self.path).st_ino == self._inode:
                    os.unlink(self.path)
            except FileNotFoundError:
                pass
            self._thread = None
            self.store.reconnect()

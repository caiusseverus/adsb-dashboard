"""Alerts as a receiving ntfy server sees them."""
import threading
from email.header import decode_header, make_header
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

import config
import notifications


@pytest.fixture
def ntfy(monkeypatch):
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"])).decode()
            received.append((str(make_header(decode_header(self.headers["Title"]))), body))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    prefs = dict(notify_emergency="true", notify_acas="true", notify_military="true", notify_interesting="true")
    monkeypatch.setattr(config, "NTFY_URL", f"http://127.0.0.1:{server.server_port}/topic")
    monkeypatch.setattr(config, "NOTIFY_EMAIL_TO", "")
    monkeypatch.setattr(notifications, "_get_prefs", lambda: prefs)
    monkeypatch.setattr(notifications, "_fetch_planespotters_thumb", lambda icao: None)
    monkeypatch.setattr(notifications, "_notified", type(notifications._notified)())
    yield received, prefs
    server.shutdown()
    server.server_close()


def _military(range_nm):
    notifications.notify_military("43C6F1", "RRR1", None, "United Kingdom", 5000, range_nm)


def test_every_kind_of_alert_is_delivered(ntfy):
    received, _ = ntfy
    notifications.notify_emergency_squawk("400001", "7700", "BAW1", 5000, None)
    notifications.notify_acas("400001", "Climb", True, "G-ABCD", None, 5000, 10.0)
    notifications.notify_watchlist("400001", "Zoë", None, None, 5000)
    notifications.notify_interesting("400001", "BAW1", "SPIT", None, 5000)
    _military(None)
    assert [title for title, _ in received] == [
        "Squawk 7700 — General emergency", "ACAS RA — G-ABCD", "Watchlist: Zoë",
        "Interesting: BAW1", "Military: RRR1",
    ]


def test_a_range_limit_waits_for_a_range(ntfy):
    received, prefs = ntfy
    prefs["military_max_range_nm"] = "20"
    _military(None)
    _military(180.0)
    assert received == []
    _military(19.0)
    _military(5.0)
    assert len(received) == 1 and "Range: 19.0 nm" in received[0][1]


def test_an_advisory_without_a_position_says_so(ntfy):
    received, prefs = ntfy
    prefs["acas_max_range_nm"] = "20"
    notifications.notify_acas("400001", "Climb", True, None, None, 5000, 180.0)
    assert received == []
    notifications.notify_acas("400002", "Climb", True, None, None, 5000, None)
    assert "Range: not known" in received[0][1]

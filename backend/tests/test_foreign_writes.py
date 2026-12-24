"""Changes asked for by another website are refused; the dashboard's own are not."""
import pytest

from foreign_writes import is_foreign_write

ALLOWED = ["http://localhost:5173"]


@pytest.mark.parametrize("headers", [
    {"host": "pi:8888", "origin": "http://evil.example"},
    {"host": "pi:8888", "origin": "null"},
    {"host": "pi:8888", "origin": "http://pi.evil.example", "sec-fetch-site": "cross-site"},
    {"origin": "http://pi"},
])
def test_another_site_cannot_change_anything(headers):
    for method in ("POST", "PUT", "DELETE", "PATCH"):
        assert is_foreign_write(method, headers, ALLOWED)
    assert not is_foreign_write("GET", headers, ALLOWED)


@pytest.mark.parametrize("headers", [
    {"host": "pi:8888"},                                      # curl
    {"host": "pi:8888", "origin": "http://pi:8888"},
    {"host": "[fe80::1]:8888", "origin": "http://[fe80::1]:8888"},
    {"host": "PI:8888", "origin": "http://pi:8888"},
    {"host": "pi", "origin": "http://pi:8888"},               # a proxy that drops the port
    {"host": "localhost:8000", "x-forwarded-host": "adsb.home", "origin": "https://adsb.home"},
    {"host": "localhost:8000", "origin": "https://adsb.home", "sec-fetch-site": "same-origin"},
    {"host": "localhost:8000", "origin": "http://localhost:5173"},
])
def test_the_dashboard_itself_can(headers):
    assert not is_foreign_write("POST", headers, ALLOWED)

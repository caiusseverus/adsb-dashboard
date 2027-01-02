"""The lookups of aircraft details and photos on the web."""
import gc
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

import cast
import enrichment


@pytest.fixture
def site():
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(404 if self.path == "/none" else 200)
            self.end_headers()
            self.wfile.write(b"a photo" if self.path == "/photo" else json.dumps({"agent": self.headers["User-Agent"]}).encode())

        def log_message(self, *args):
            pass
    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


def test_a_lookup_leaves_nothing_for_the_full_memory_clean_up(site):
    """Each left an opener that refers to itself. It is done once a night, as everything waits for it."""
    def look():
        assert json.loads(enrichment._fetch(site + "/details")) == {"agent": "adsb-dashboard"}
        with pytest.raises(Exception, match="404"):
            enrichment._fetch(site + "/none", _attempts=1)
    look()
    gc.collect()
    gc.disable()
    try:
        for _ in range(5):
            look()
        gc.set_debug(gc.DEBUG_SAVEALL)
        gc.collect()
        found = [o for o in gc.garbage if type(o).__module__.startswith(("urllib", "http"))]
    finally:
        gc.set_debug(0)
        gc.garbage.clear()
        gc.enable()
    assert found == []


def test_a_lookup_is_tried_three_times(site, monkeypatch):
    waits = []
    monkeypatch.setattr(enrichment.time, "sleep", waits.append)
    with pytest.raises(Exception, match="404"):
        enrichment._fetch(site + "/none")
    assert waits == [1, 2]


def test_a_photo_is_fetched_with_the_same_opener(site, monkeypatch):
    asked, real = [], enrichment.OPENER.open

    def open(request, timeout):
        asked.append(request.full_url)
        if "planespotters" in request.full_url:
            class Answer:
                def __enter__(self): return self
                def __exit__(self, *_): pass
                def read(self): return json.dumps({"photos": [{"thumbnail_large": {"src": site + "/photo"}}]}).encode()
            return Answer()
        return real(request, timeout=timeout)
    monkeypatch.setattr(enrichment.OPENER, "open", open)
    monkeypatch.setattr(cast, "_photo_cache", type(cast._photo_cache)())
    assert cast._fetch_photo("abcdef") == b"a photo"
    assert len(asked) == 2

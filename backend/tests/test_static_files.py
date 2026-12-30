"""The built page's compression and cache rules (static_files.py)."""
import asyncio
import gzip
from types import SimpleNamespace

import pytest
from starlette.exceptions import HTTPException

from static_files import PageFiles

SCRIPT = b"console.log('page')\n" * 200


@pytest.fixture
def client(tmp_path):
    (tmp_path / "assets").mkdir()
    (tmp_path / "index.html").write_text("<html></html>")
    (tmp_path / "assets/app-1a2b.js").write_bytes(SCRIPT)
    (tmp_path / "assets/app-1a2b.js.gz").write_bytes(gzip.compress(SCRIPT))
    (tmp_path / "assets/logo-3c4d.png").write_bytes(b"png")
    app = PageFiles(directory=tmp_path, html=True)

    def get(path, **headers):
        sent = []

        async def send(message):
            sent.append(message)

        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}

        scope = {"type": "http", "method": "GET", "path": path, "root_path": "", "query_string": b"",
                 "headers": [(k.replace("_", "-").encode(), v.encode()) for k, v in headers.items()]}
        asyncio.run(app(scope, receive, send))
        return SimpleNamespace(
            status=sent[0]["status"], headers={k.decode(): v.decode() for k, v in sent[0]["headers"]},
            content=b"".join(m.get("body", b"") for m in sent[1:]))
    return get


def test_compressed_copy_is_sent_to_browsers_that_take_it(client):
    reply = client("/assets/app-1a2b.js", accept_encoding="gzip, br")
    assert gzip.decompress(reply.content) == SCRIPT
    assert reply.headers["content-encoding"] == "gzip"
    assert int(reply.headers["content-length"]) == len(reply.content) < len(SCRIPT) / 5
    assert "javascript" in reply.headers["content-type"]
    plain = client("/assets/app-1a2b.js")
    assert plain.content == SCRIPT and "content-encoding" not in plain.headers
    assert plain.headers["vary"] == reply.headers["vary"] == "Accept-Encoding"
    assert plain.headers["etag"] != reply.headers["etag"]


def test_only_hashed_names_are_kept_by_the_browser(client):
    for path in ("/assets/app-1a2b.js", "/assets/logo-3c4d.png"):
        assert "immutable" in client(path, accept_encoding="gzip").headers["cache-control"]
    page = client("/")
    assert page.headers["cache-control"] == "no-cache"
    again = client("/", if_none_match=page.headers["etag"])
    assert again.status == 304 and again.headers["cache-control"] == "no-cache"
    with pytest.raises(HTTPException):
        client("/assets/app-old.js")


@pytest.mark.parametrize("accept, compressed", [
    ("gzip;q=0", False), ("br, gzip; q=0.0, *", False), ("identity", False), ("xgzip", False), ("*;q=0", False),
    ("gzip;q=0.5", True), ("GZIP", True), ("br;q=1, *;q=0.1", True),
])
def test_a_browser_that_refuses_gzip_gets_the_plain_file(client, accept, compressed):
    assert ("content-encoding" in client("/assets/app-1a2b.js", accept_encoding=accept).headers) is compressed

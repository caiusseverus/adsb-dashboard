"""DEBUG_TOOLS decides whether the developer tools are served at all."""
import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from fastapi import FastAPI

import debug
import health

GATED = ("/api/debug", "/api/position-quality", "/docs", "/redoc", "/openapi.json")


def _served(value: str | None) -> list[str]:
    """The gated paths a fresh server offers with this setting."""
    env = {k: v for k, v in os.environ.items() if k != "DEBUG_TOOLS"} | {"DEBUG_TOOLS": value or ""}
    out = subprocess.run(
        [sys.executable, "-c", "import json, main; print(json.dumps([r.path for r in main.app.routes if hasattr(r, 'path')]))"],
        cwd=Path(__file__).parent.parent, env=env, capture_output=True, text=True, check=True, timeout=60)
    return [path for path in json.loads(out.stdout.splitlines()[-1]) if path.startswith(GATED)]


def test_developer_routes_are_off_unless_asked_for():
    assert _served("false") == []
    paths = _served("true")
    for prefix in GATED:
        assert any(path.startswith(prefix) for path in paths), prefix


def _call(app, method: str, path: str, body: bytes = b"", content_type: str | None = None) -> int:
    """The status of one request, sent straight to the app."""
    sent = []

    async def receive():
        return {"type": "http.request", "body": body, "more_body": False}

    async def send(message):
        sent.append(message)

    path, _, query = path.partition("?")
    headers = [(b"content-type", content_type.encode())] if content_type else []
    asyncio.run(app({"type": "http", "method": method, "path": path, "raw_path": path.encode(),
                     "query_string": query.encode(), "headers": headers, "http_version": "1.1",
                     "scheme": "http", "server": ("test", 80), "client": ("test", 1), "root_path": ""}, receive, send))
    return sent[0]["status"]


@pytest.fixture
def app():
    app = FastAPI()
    app.include_router(debug.router)
    return app


def test_only_a_json_post_starts_the_benchmark(app, monkeypatch):
    runs = []
    monkeypatch.setattr(debug, "_run_with_pause", lambda n: runs.append(n) or {"total_bench_time_s": 1.0, "verdict": "ok"})
    monkeypatch.setattr(debug._benchmark_module, "get_last_result", lambda: None)
    path, body = "/api/debug/benchmark", b'{"n": 100}'
    assert _call(app, "GET", path + "?fresh=true") == 404
    # What a page from another site can send without the browser asking this server first.
    assert _call(app, "POST", path) == 422
    assert _call(app, "POST", path, body) == 422
    assert _call(app, "POST", path, body, "text/plain") == 422
    assert _call(app, "POST", path, b"n=100", "application/x-www-form-urlencoded") == 422
    assert runs == []
    assert _call(app, "POST", path, body, "application/json") == 200
    assert runs == [100]


def test_military_cannot_be_overridden(app):
    body = json.dumps({"field": "military", "value": "Yes"}).encode()
    assert _call(app, "POST", "/api/debug/aircraft/ABC123/override", body, "application/json") == 400


def test_health_tells_everyone_only_that_the_server_is_up(monkeypatch):
    monkeypatch.setattr(health.config, "DEBUG_TOOLS", False)
    assert asyncio.run(health.get_health()) == {"status": "ok"}
    monkeypatch.setattr(health.config, "DEBUG_TOOLS", True)
    assert "loop_lag_ms" in asyncio.run(health.get_health())

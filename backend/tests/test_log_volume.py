"""What the log says of page requests: nothing, unless DEBUG_LOG is on."""
import os
import subprocess
import sys
from pathlib import Path

import pytest

BACKEND = Path(__file__).parents[1]
# A real server, set up as uvicorn does it, but without the program's background work.
SCRIPT = """
import asyncio, contextlib, socket, urllib.request, uvicorn, websockets
sock = socket.socket(); sock.bind(("127.0.0.1", 0)); port = sock.getsockname()[1]
settings = uvicorn.Config("main:app", lifespan="off")
settings.load()
server = uvicorn.Server(settings)
async def run():
    task = asyncio.create_task(server.serve([sock]))
    while not server.started:
        await asyncio.sleep(0.02)
    def get():
        return urllib.request.urlopen(f"http://127.0.0.1:{port}/api/radar/pins-of-nothing")
    with contextlib.suppress(urllib.error.HTTPError):
        await asyncio.to_thread(get)
    async with websockets.connect(f"ws://127.0.0.1:{port}/ws"):
        pass
    server.should_exit = True
    await task
asyncio.run(run())
"""


@pytest.mark.parametrize("debug", [False, True])
def test_requests_are_logged_only_with_debug_log(tmp_path, debug):
    env = {**os.environ, "DEBUG_LOG": str(debug).lower(), "PYTHONWARNINGS": "always::DeprecationWarning", "DEBUG_TOOLS": "false", "DB_PATH": str(tmp_path / "test.db")}
    done = subprocess.run([sys.executable, "-c", SCRIPT], cwd=BACKEND, env=env, capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr
    log = done.stdout + done.stderr
    for line in ("http_start", '"GET /api/radar/pins-of-nothing', "WebSocket client connected", "connection open", "ws_handler"):
        assert (line in log) == debug, log

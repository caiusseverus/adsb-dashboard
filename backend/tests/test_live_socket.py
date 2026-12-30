"""The live page's connection (main.websocket_endpoint)."""
import asyncio

import main


def test_a_page_that_takes_nothing_is_let_go(monkeypatch):
    monkeypatch.setattr(main, "_WS_FIRST_SEND_TIMEOUT_S", .05)

    class Stalled:
        async def accept(self):
            pass

        async def send_text(self, _text):
            await asyncio.sleep(3600)

    async def go():
        await asyncio.wait_for(main.websocket_endpoint(Stalled()), 5)
    asyncio.run(go())
    assert not main._clients

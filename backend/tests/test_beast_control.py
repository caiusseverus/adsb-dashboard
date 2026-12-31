"""Exercise command changes with the real TCP reader and a local splitter stand-in."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from beast_client import BeastClient
from beast_control import BeastControl, options


def profile():
    return SimpleNamespace(BEAST_HOST="127.0.0.1", BEAST_PORT=40005, BEAST_CONTROL=True,
                           BEAST_CLASSIC=False, BEAST_SUPPRESS_045=False, BEAST_DF_FILTER=False,
                           BEAST_CRC=True, BEAST_FEC=True, BEAST_MODE_AC=False, BEAST_VERBATIM=False)


def test_listener_mode_and_inverted_options():
    p = profile()
    assert options(p) == "Cdfijv"
    p.BEAST_SUPPRESS_045 = True
    assert options(p) == "Cdfijv"  # R listener, even if the serial device is B
    p.BEAST_CLASSIC = True
    assert options(p) == "CdGfijv"
    p.BEAST_CRC = p.BEAST_FEC = False
    p.BEAST_VERBATIM = p.BEAST_MODE_AC = p.BEAST_DF_FILTER = True
    assert options(p) == "CDgFIJV"
    p.BEAST_CLASSIC = False
    assert options(p) == "CDFIJV"
    p.BEAST_CONTROL = False
    assert options(p) == ""


def test_primary_socket_live_changes_and_reset():
    async def exercise():
        accepted = asyncio.Queue()
        server = await asyncio.start_server(lambda r, w: accepted.put_nowait((r, w)), "127.0.0.1", 0)
        p = profile()
        p.BEAST_PORT = server.sockets[0].getsockname()[1]
        p.BEAST_CONTROL = False
        control = BeastControl(p)
        frames = asyncio.Queue()
        client = BeastClient(*control.endpoint, frames.put_nowait, control=control)
        mlat = BeastClient(*control.endpoint, lambda m: None, name="MLAT")
        async with server:
            tasks = [asyncio.create_task(client.run())]
            reader, writer = await accepted.get()
            tasks.append(asyncio.create_task(mlat.run()))
            other, peer = await accepted.get()
            p.BEAST_CONTROL = True
            await control.update(p)
            initial = b"\x1a1C\x1a1d\x1a1f\x1a1i\x1a1j\x1a1v"
            assert await reader.readexactly(len(initial)) == initial
            assert control.state == "sent"
            p.BEAST_PORT += 1
            p.BEAST_MODE_AC = True
            await control.update(p)  # a new receiver's profile must never go to the old one
            p.BEAST_PORT -= 1
            p.BEAST_MODE_AC = False
            p.BEAST_DF_FILTER = True
            await control.update(p)
            expected = initial.replace(b"d", b"D")
            assert await reader.readexactly(len(expected)) == expected
            assert client.connections == 1
            p.BEAST_CONTROL = False
            await control.update(p)
            assert await reader.read() == b""
            writer.close()
            fresh, writer = await accepted.get()
            writer.write(b"\x1a2" + (123).to_bytes(6, "big") + b"\x3c1234567")
            assert (await frames.get())["connection_generation"] == 2
            assert control.state == "off"
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            assert await fresh.read() == await other.read() == b""
            assert mlat.connections == 1
            writer.close()
            peer.close()

    asyncio.run(asyncio.wait_for(exercise(), 4))


def test_reapply_after_failed_write_and_reconnect():
    async def exercise():
        control = BeastControl(profile())
        writer = Mock(is_closing=Mock(return_value=False), drain=AsyncMock(side_effect=BrokenPipeError()))
        await control.connected(writer)
        assert control.state == "failed"
        writer.close.assert_called_once()
        for _ in range(2):
            control.disconnected()
            fresh = Mock(is_closing=Mock(return_value=False), drain=AsyncMock())
            await control.connected(fresh)
            assert control.state == "sent"
            assert fresh.write.call_args == writer.write.call_args
        control.disconnected()
        assert control.state == "pending"

    asyncio.run(exercise())

"""Test connection: whether a receiver answers with Beast messages. Says nothing of what it sent."""
import asyncio
import re
import socket

# A frame starts with 0x1a and its type; 0x1a inside a frame is doubled, so this pair is a start.
_FRAME = re.compile(rb"\x1a[\x31-\x34][^\x1a]")
_ENOUGH = 3


async def test(host: str, port: int, seconds: float = 5.0) -> str:
    """messages, silent (connected, no messages), refused, not_found or no_answer."""
    writer = None
    connected = False
    try:
        async with asyncio.timeout(seconds):
            reader, writer = await asyncio.open_connection(host, port)
            connected = True
            data = b""
            while True:
                chunk = await reader.read(4096)
                if not chunk:
                    return "silent"
                data = (data + chunk)[-65536:]
                if len(_FRAME.findall(data)) >= _ENOUGH:
                    return "messages"
    except TimeoutError:
        return "silent" if connected else "no_answer"
    except (socket.gaierror, UnicodeError):
        return "not_found"
    except ConnectionRefusedError:
        return "refused"
    except OSError:
        return "silent" if connected else "no_answer"
    finally:
        if writer is not None:
            writer.close()

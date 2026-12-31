"""Per-connection Beast binary options. The splitter sends no acknowledgements."""
import asyncio
import logging

log = logging.getLogger(__name__)


def options(settings) -> str:
    if not settings.BEAST_CONTROL:
        return ""
    flags = "C" + ("D" if settings.BEAST_DF_FILTER else "d")
    # G means GPS timestamps on an R listener, even with B serial hardware.
    if settings.BEAST_CLASSIC:
        flags += "G" if settings.BEAST_SUPPRESS_045 and not settings.BEAST_DF_FILTER else "g"
    flags += "f" if settings.BEAST_CRC else "F"
    flags += "i" if settings.BEAST_FEC else "I"
    flags += "J" if settings.BEAST_MODE_AC else "j"
    flags += "V" if settings.BEAST_VERBATIM else "v"
    return flags


class BeastControl:
    def __init__(self, settings):
        self.endpoint = (settings.BEAST_HOST, settings.BEAST_PORT)
        self.flags = options(settings)
        self.state = "pending" if self.flags else "off"
        self.writer = None
        self._lock = asyncio.Lock()

    async def connected(self, writer):
        self.writer = writer
        if self.flags:
            await self._send(writer)

    def disconnected(self):
        self.writer = None
        if self.state == "sent":
            self.state = "pending"

    async def update(self, settings):
        # A feed replacement may already be scheduled for a new address.
        if self.endpoint != (settings.BEAST_HOST, settings.BEAST_PORT):
            return
        previous, self.flags = self.flags, options(settings)
        if self.flags == previous:
            return
        self.state = "pending" if self.flags else "off"
        writer = self.writer
        if writer is None or writer.is_closing():
            return
        # Reopen to inherit listener defaults for options we no longer manage.
        if not self.flags or (("G" in previous or "g" in previous) and not settings.BEAST_CLASSIC):
            writer.close()
        else:
            await self._send(writer)

    async def _send(self, writer):
        async with self._lock:
            if writer is not self.writer or writer.is_closing() or self.state == "sent":
                return
            flags = self.flags
            try:
                writer.write(b"".join(b"\x1a1" + ch.encode("ascii") for ch in flags))
                await asyncio.wait_for(writer.drain(), timeout=2)
            except (OSError, asyncio.TimeoutError) as exc:
                if writer is self.writer:
                    self.state = "failed"
                    writer.close()
                    log.warning("Could not send Beast settings, reconnecting: %s", exc)
                return
            if writer is self.writer and self.flags == flags and not writer.is_closing():
                self.state = "sent"

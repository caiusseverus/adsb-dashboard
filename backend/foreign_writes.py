"""Refuses changes that another website asks for.

The dashboard has no login, so without this any page open in a browser on the home network could
send it changes. Browsers name the asking site in the Origin header, and pages cannot alter it.
Requests without one do not come from a web page (curl, scripts) and are let through.
"""
import json
import logging
from urllib.parse import urlsplit

log = logging.getLogger(__name__)

_READS = {"GET", "HEAD", "OPTIONS"}
_REFUSAL = json.dumps({
    "detail": "This change came from another website. If the dashboard is behind a proxy, "
              "add its address to CORS_ORIGINS",
}).encode()


def _hostname(address: str) -> str | None:
    try:
        return urlsplit(address).hostname
    except ValueError:
        return None


def is_foreign_write(method: str, headers: dict[str, str], allowed: list[str]) -> bool:
    """headers has lower-case names. Ports are not compared: some proxies drop them from Host."""
    origin = headers.get("origin")
    if method in _READS or origin is None or origin in allowed or "*" in allowed:
        return False
    if headers.get("sec-fetch-site") == "same-origin":
        return False
    asking = _hostname(origin)   # None for "null", which sandboxed pages send
    own = {_hostname("//" + headers[name].split(",")[0].strip())
           for name in ("host", "x-forwarded-host") if headers.get(name)}
    return asking is None or asking not in own


class RefuseForeignWrites:
    def __init__(self, app, allowed: list[str]):
        self.app = app
        self.allowed = allowed

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope["headers"]}
            if is_foreign_write(scope["method"], headers, self.allowed):
                log.warning("refused %s %s from %s", scope["method"], scope["path"], headers["origin"])
                await send({"type": "http.response.start", "status": 403,
                            "headers": [(b"content-type", b"application/json")]})
                await send({"type": "http.response.body", "body": _REFUSAL})
                return
        await self.app(scope, receive, send)

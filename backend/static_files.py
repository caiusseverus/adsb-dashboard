"""Serve the built page: compressed copies made at build time, and cache rules for the browser."""

import os

from fastapi.staticfiles import StaticFiles
from starlette.datastructures import Headers
from starlette.responses import FileResponse, Response
from starlette.staticfiles import NotModifiedResponse


def _takes_gzip(accept_encoding: str) -> bool:
    weights = {}
    for part in accept_encoding.lower().split(","):
        name, *parameters = (piece.strip() for piece in part.split(";"))
        weight = next((p[2:] for p in parameters if p.startswith("q=")), "1")
        try:
            weights[name] = float(weight)
        except ValueError:
            weights[name] = 0.0
    return weights.get("gzip", weights.get("*", 0.0)) > 0


class PageFiles(StaticFiles):
    """Files under assets/ have a hash of their content in their name, so a browser may keep them for
    good. All others, index.html above all, must be checked with the server each time."""

    def file_response(self, full_path, stat_result: os.stat_result, scope, status_code: int = 200) -> Response:
        headers = Headers(scope=scope)
        path = os.fspath(full_path)
        hashed = os.path.basename(os.path.dirname(path)) == "assets"
        response = FileResponse(path, status_code=status_code, stat_result=stat_result)
        # vite.config.js writes the .gz next to the original.
        if hashed and _takes_gzip(headers.get("accept-encoding", "")):
            try:
                compressed = os.stat(path + ".gz")
            except OSError:
                pass
            else:
                response = FileResponse(path + ".gz", status_code=status_code, stat_result=compressed,
                                        media_type=response.media_type)
                response.headers["Content-Encoding"] = "gzip"
        if hashed:
            response.headers["Vary"] = "Accept-Encoding"
        response.headers["Cache-Control"] = "public, max-age=31536000, immutable" if hashed else "no-cache"
        if self.is_not_modified(response.headers, headers):
            return NotModifiedResponse(response.headers)
        return response

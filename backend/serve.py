"""Starts the installed dashboard on the port from its settings file."""
import sys
import traceback

import config
import uvicorn


def _how_to_go_back() -> str:
    import pre_update
    from version import VERSION
    before = pre_update.about().get("from")
    copied = pre_update.about().get("to") == VERSION
    return "\n".join([
        "", f"Version {VERSION} did not start. To go back, run in the folder with docker-compose.yml:",
        "  docker compose stop",
        *(["  docker compose run --rm adsb-dashboard restore-database"] if copied else []),
        f"  echo ADSB_VERSION={before or '<the version you had>'} >> .env",
        "  docker compose up -d"])


if __name__ == "__main__":
    try:
        uvicorn.run("main:app", host="0.0.0.0", port=config.host_port())
    except BaseException as exc:
        if config.INSTALLED_AS == "docker" and not isinstance(exc, KeyboardInterrupt) and getattr(exc, "code", 1):
            traceback.print_exc()
            sys.exit(_how_to_go_back())  # last, where someone reading the log looks first
        raise

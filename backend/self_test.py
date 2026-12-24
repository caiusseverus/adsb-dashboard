"""Checks that this copy of the program loads on this computer, without touching any data."""
import importlib
import os
import subprocess
import sys
import tempfile

MODULES = ("cffi", "fastapi", "numpy", "orjson", "PIL.Image", "pyModeS", "pychromecast", "scipy.optimize", "dotenv",
           "uvicorn", "uvloop", "httptools", "websockets", "msgpack", "ssl", "sqlite3")


def main() -> None:
    with tempfile.TemporaryDirectory() as folder:
        os.environ["ADSB_DATA_DIR"], os.environ["ADSB_ENV_FILE"] = folder, os.path.join(folder, "none")
        check()


def check() -> None:
    for name in MODULES:
        importlib.import_module(name)
    import config
    import decode_cffi
    from version import VERSION
    decode_cffi._get_lib()
    worker = subprocess.run([config._default_radar_core_binary(), "--version"], capture_output=True, text=True, timeout=30)
    if VERSION not in worker.stdout:
        raise SystemExit(f"radar-core is version {worker.stdout.strip() or worker.stderr.strip()}, not {VERSION}")
    for name in ("airports.json", "coastline.json"):
        if not (config.STATIC_DATA_DIR / name).exists():
            raise SystemExit(f"{name} is missing")
    if not (config.STATIC_DATA_DIR.parent / "frontend/dist/index.html").exists():
        raise SystemExit("the pages are missing")
    print(f"ok {VERSION} on Python {sys.version.split()[0]}")


if __name__ == "__main__":
    main()

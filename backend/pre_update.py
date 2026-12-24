"""A copy of the database, made before a new version opens it for the first time.

The copy stays until the next update, and `restore` puts it back. It also protects those who update
by hand. Nothing here imports db, which opens the database and changes it.
"""
import json
import os
import shutil
import sqlite3
import time
from pathlib import Path

import config
import startup_phase
from version import PACKAGED, VERSION

FOLDER = config.DATA_DIR / "pre-update"
COPY = FOLDER / "adsb.db"
ABOUT = FOLDER / "about.json"
LAST = config.DATA_DIR / "last-version.json"   # the version that opened the database last
_SPARE = 50 * 1024 * 1024


class NoSpace(RuntimeError):
    pass


def _read(path: Path) -> dict:
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return {}


def _write(path: Path, content: dict) -> None:
    temporary = path.with_name(path.name + ".tmp")
    with open(temporary, "w") as file:
        json.dump(content, file)
        file.flush()
        os.fsync(file.fileno())
    os.replace(temporary, path)
    folder = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(folder)
    finally:
        os.close(folder)


def _size() -> int:
    return sum(Path(f"{config.DB_PATH}{end}").stat().st_size for end in ("", "-wal") if Path(f"{config.DB_PATH}{end}").exists())


def missing_space() -> int:
    """Bytes short for a copy; 0 when it fits. The copy of the last update is replaced, so it counts as free."""
    old = COPY.stat().st_size if COPY.exists() else 0
    return max(0, _size() + _SPARE - shutil.disk_usage(config.DATA_DIR).free - old)


def before_open() -> None:
    """Called once at the start of the program, before the database is opened."""
    if not PACKAGED:
        return
    startup_phase.report("Starting")
    last = _read(LAST).get("version")
    if last == VERSION:
        return
    if config.DB_PATH.exists() and config.DB_PATH.stat().st_size:
        _copy(last)
    _write(LAST, {"version": VERSION})


def _copy(from_version: str | None) -> None:
    short = missing_space()
    if short:
        raise NoSpace(f"Not enough free space to copy the database before the update: {short // 1_000_000 + 1} MB more "
                      f"is needed in {config.DATA_DIR}. Nothing was changed. Free some space, or go back to the old version")
    FOLDER.mkdir(exist_ok=True)
    ABOUT.unlink(missing_ok=True)
    COPY.unlink(missing_ok=True)
    temporary = FOLDER / "adsb.db.tmp"
    temporary.unlink(missing_ok=True)
    startup_phase.report("Copying the database", 0)

    def progress(_status, remaining, total):
        startup_phase.report("Copying the database", round(100 * (total - remaining) / total) if total else 100)

    source, target = sqlite3.connect(config.DB_PATH), sqlite3.connect(temporary)
    try:
        source.backup(target, pages=8192, progress=progress)
    finally:
        source.close()
        target.close()
    with open(temporary, "rb") as file:
        os.fsync(file.fileno())
    os.replace(temporary, COPY)
    _write(ABOUT, {"from": from_version, "to": VERSION, "at": time.time()})


def about() -> dict:
    """The copy's versions and time; empty without a whole copy."""
    return _read(ABOUT) if COPY.exists() else {}


def restore() -> dict:
    """Put the copy back in place of the database. The dashboard must be stopped."""
    copy = about()
    if not copy:
        raise FileNotFoundError("There is no database copy from an update")
    # Rename, so that the space for a second copy is not needed and a power cut leaves one or the other.
    # First the old log files: they belong to the database that is being replaced.
    moved = config.DB_PATH.parent.stat().st_dev == COPY.stat().st_dev
    ready = COPY
    if not moved:
        ready = config.DB_PATH.with_name(config.DB_PATH.name + ".restored")
        shutil.copyfile(COPY, ready)
    for end in ("-wal", "-shm"):
        Path(f"{config.DB_PATH}{end}").unlink(missing_ok=True)
    os.replace(ready, config.DB_PATH)
    ABOUT.unlink(missing_ok=True)
    COPY.unlink(missing_ok=True)
    if copy.get("from"):
        _write(LAST, {"version": copy["from"]})
    else:
        LAST.unlink(missing_ok=True)
    return copy

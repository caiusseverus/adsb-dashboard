"""Keep the catalogue with the nightly SQLite copy, never in the live write path."""
import json
import logging
import os
import sqlite3
from pathlib import Path
from uuid import uuid4

from .catalog import Catalog, _LOCK, validate_catalog

log = logging.getLogger(__name__)


def _decode(payload):
    data = json.loads(payload)
    validate_catalog(data)
    return data


def include_catalog(dest: sqlite3.Connection, directory: Path) -> None:
    # The catalogue writer atomically replaces the file. Read one whole version
    # without holding up pin changes during the (possibly networked) DB write.
    path = Catalog(directory).path
    try:
        payload = path.read_bytes()
    except FileNotFoundError:
        return
    try:
        _decode(payload)
    except (ValueError, TypeError, RecursionError, OverflowError) as exc:
        # Keep the previous good backup and surface this in the backup status.
        raise OSError(f"Invalid Mode A/C catalogue in {path}") from exc

    # The source can use WAL. Publish a single file even on a network share.
    dest.execute("PRAGMA journal_mode=DELETE")
    with dest:
        dest.execute("DROP TABLE IF EXISTS mode_ac_restore")
        dest.execute("CREATE TABLE mode_ac_restore (catalogue BLOB NOT NULL)")
        dest.execute("INSERT INTO mode_ac_restore VALUES (?)", (payload,))


def restore_catalog(conn: sqlite3.Connection, live_path: Path, directory: Path) -> None:
    """Consume the snapshot once when the restored database first starts."""
    opened = Path(conn.execute("PRAGMA database_list").fetchone()[2])
    if opened.resolve() != live_path.resolve() or opened.match("adsb_backup_*.db"):
        return
    catalog = Catalog(directory)
    try:
        rows = conn.execute("SELECT catalogue FROM mode_ac_restore LIMIT 2").fetchall()
        if len(rows) != 1:
            raise ValueError("Expected one Mode A/C catalogue")
        data = _decode(rows[0][0])
        with _LOCK:
            try:
                current = catalog.path.read_bytes()
            except FileNotFoundError:
                current = None
            if current != rows[0][0]:
                if current is not None:
                    saved = directory / f"mode-ac-sites.before-restore-{uuid4().hex}.json"
                    with saved.open("xb") as stream:
                        stream.write(current)
                        stream.flush()
                        os.fsync(stream.fileno())
                    log.warning("Retained the previous Mode A/C catalogue at %s", saved)
                catalog._write(data)
            with conn:
                conn.execute("DROP TABLE mode_ac_restore")
        log.info("Restored Mode A/C sites and pins from the database backup")
    except (OSError, sqlite3.Error, ValueError, TypeError, RecursionError, OverflowError):
        # Do not prevent reception or discard the embedded copy on failure.
        log.exception("Mode A/C catalogue restore failed, snapshot retained in the database")

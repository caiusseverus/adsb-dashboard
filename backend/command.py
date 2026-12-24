"""The commands that work on an installation's data. The helper on the server and the image use them.

Nothing here imports db, which upgrades the database as it opens it, nor the server: these commands
must also work when that does not.
"""
import json
import sqlite3
import sys
import time
import urllib.error
import urllib.request

import config
import pre_update
from version import VERSION


def reset_password() -> str:
    if not config.DB_PATH.exists():
        return "No password was set."
    conn = sqlite3.connect(config.DB_PATH, timeout=30)
    try:
        with conn:
            found = conn.execute("DELETE FROM notify_prefs WHERE key = 'admin_password'").rowcount
    finally:
        conn.close()
    return "The password is cleared. Choose a new one in Settings, Updates." if found else "No password was set."


def ready_answer() -> dict:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{config.host_port()}/api/ready", timeout=5) as answer:
            return json.load(answer)
    except urllib.error.HTTPError as exc:
        return json.load(exc)


def restore_database() -> str:
    try:
        answering = bool(ready_answer())
    except (OSError, ValueError):
        answering = False
    if answering:
        raise SystemExit("Stop the dashboard first.")
    try:
        copy = pre_update.restore()
    except FileNotFoundError as exc:
        raise SystemExit(str(exc)) from exc
    at = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(copy["at"]))
    return f"The database is as it was at {at}, before version {copy['to']}. " \
           f"Start version {copy.get('from') or 'you had before'} now."


def ready() -> str:
    try:
        answer = ready_answer()
    except (OSError, ValueError):
        raise SystemExit("Not answering yet") from None
    if not answer.get("ready"):
        raise SystemExit("; ".join(answer.get("problems", ["Not ready"])))
    return "Ready"


COMMANDS = {
    "reset-password": reset_password,
    "restore-database": restore_database,
    "missing-space": lambda: str(pre_update.missing_space()),
    "copy": lambda: json.dumps(pre_update.about()),
    "ready": ready,
    "version": lambda: VERSION,
}

if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in COMMANDS:
        raise SystemExit("Use one of: " + ", ".join(COMMANDS))
    print(COMMANDS[sys.argv[1]]())

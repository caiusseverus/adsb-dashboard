"""The administrator password. It protects updates and itself; the rest is open on the home network."""
import base64
import hashlib
import hmac
import json
import secrets
import threading
import time

from db import stats_db

SHORTEST, LONGEST = 8, 200
COOKIE = "adsb_admin"
SESSION_S = 12 * 3600
_TRIES, _WAIT_S = 5, 60
_KEY = "admin_password"
_COST = {"n": 2 ** 14, "r": 8, "p": 1}

_lock = threading.Lock()
_sessions: dict[str, tuple[float, str]] = {}   # token → (ends, the stored password it was opened with)
_wrong: list[float] = []


class Refused(Exception):
    """With what to tell the user."""


class Wait(Refused):
    pass


def _hash(password: str, salt: bytes) -> bytes:
    return hashlib.scrypt(password.encode(), salt=salt, maxmem=64 * 1024 * 1024, **_COST)


def _store(password: str) -> None:
    if not SHORTEST <= len(password) <= LONGEST:
        raise Refused(f"The password must have at least {SHORTEST} characters")
    salt = secrets.token_bytes(16)
    stats_db.set_notify_pref(_KEY, json.dumps({
        "salt": base64.b64encode(salt).decode(), "hash": base64.b64encode(_hash(password, salt)).decode()}))


def is_set() -> bool:
    return bool(stats_db.get_saved_setting(_KEY))


def set_first_password(password: str) -> None:
    with _lock:
        if is_set():
            raise Refused("A password is already set")
        _store(password)


def _check(password: str) -> str:
    """The stored password, if this is it."""
    now = time.monotonic()
    _wrong[:] = [at for at in _wrong if now - at < _WAIT_S]
    if len(_wrong) >= _TRIES:
        raise Wait("Too many wrong passwords. Wait a minute and try again")
    stored = stats_db.get_saved_setting(_KEY)
    if not stored:
        raise Refused("No password is set")
    kept = json.loads(stored)
    if len(password) <= LONGEST and hmac.compare_digest(
            _hash(password, base64.b64decode(kept["salt"])), base64.b64decode(kept["hash"])):
        _wrong.clear()
        return stored
    _wrong.append(now)
    raise Refused("Wrong password")


def sign_in(password: str) -> str:
    """A new session's token."""
    with _lock:
        stored = _check(password)
        now = time.monotonic()
        for token in [t for t, (ends, _) in _sessions.items() if ends < now]:
            del _sessions[token]
        token = secrets.token_urlsafe(32)
        _sessions[token] = (now + SESSION_S, stored)
        return token


def change_password(old: str, new: str) -> None:
    """Every session ends, as each belongs to the password it was opened with."""
    with _lock:
        _check(old)
        _store(new)


def signed_in(token: str | None) -> bool:
    with _lock:
        ends, stored = _sessions.get(token or "", (0.0, ""))
    # Read again each time, so that a password reset on the server ends the sessions.
    return ends > time.monotonic() and stored == stats_db.get_saved_setting(_KEY)


def sign_out(token: str | None) -> None:
    with _lock:
        _sessions.pop(token or "", None)

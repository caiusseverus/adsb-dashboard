"""The settings a user may change: where each is kept, how it is checked, and how it takes effect.

They live in the database and are read from the config module, as before. A value in the environment
(backend/.env, or environment: in docker-compose.yml) is copied in once, at the first start that
finds the receiver there; from then on the saved value is used and the environment is ignored.
"""
import ipaddress
import json
import logging
import math
import os
import re
from dataclasses import dataclass
from pathlib import Path
from threading import RLock
from typing import Any, Callable

from dotenv import dotenv_values

import config

log = logging.getLogger(__name__)


# ── Reading and checking a value. Each takes text and raises ValueError with what is wrong. ──

def _text(limit: int = 500) -> Callable[[str], str]:
    def read(raw: str) -> str:
        if len(raw) > limit or not raw.isprintable():
            raise ValueError("is too long or has characters that cannot be used")
        return raw
    return read


def host(raw: str) -> str:
    good = re.fullmatch(r"[A-Za-z0-9._:%-]{1,253}", raw) and not raw.startswith("-")
    if good and ":" in raw:  # only an IPv6 address has colons; else it is a port
        try:
            ipaddress.IPv6Address(raw)
        except ValueError:
            good = False
    if not good:
        raise ValueError("must be a name or an IP address, without http:// or a port")
    return raw


def _whole(low: int, high: int) -> Callable[[str], int]:
    def read(raw: str) -> int:
        try:
            value = int(raw)
        except ValueError:
            raise ValueError("must be a whole number") from None
        if not low <= value <= high:
            raise ValueError(f"must be from {low} to {high}")
        return value
    return read


def _number(low: float, high: float) -> Callable[[str], float]:
    def read(raw: str) -> float:
        try:
            value = float(raw)
        except ValueError:
            raise ValueError("must be a number") from None
        if not (math.isfinite(value) and low <= value <= high):
            raise ValueError(f"must be from {low:g} to {high:g}")
        return value
    return read


def _switch(raw: str) -> bool:
    value = {"1": True, "true": True, "yes": True, "on": True,
             "0": False, "false": False, "no": False, "off": False}.get(raw.lower())
    if value is None:
        raise ValueError("must be true or false")
    return value


def _choice(*names: str) -> Callable[[str], str]:
    def read(raw: str) -> str:
        if raw.lower() not in names:
            raise ValueError("must be one of " + ", ".join(names))
        return raw.lower()
    return read


def _altitude(raw: str) -> float:
    try:
        feet = config._parse_alt_ft(raw)
    except ValueError:
        raise ValueError("must be a height, such as 106ft or 32m") from None
    if not -2000 <= feet <= 30000:
        raise ValueError("must be from -2000 to 30000 ft")
    return feet


def _mlat(raw: str) -> str:
    for entry in filter(None, (part.strip() for part in raw.split(","))):
        # A name is optional in neither form: Name@host:port, or Name:port on the receiver's host.
        found = re.fullmatch(r"[^@:,]+(?:@([A-Za-z0-9._%:\[\]-]+))?\s*:\s*(\d{1,5})\s*", entry)
        if not found:
            raise ValueError(f"has an entry that cannot be read: {entry}. Use Name@host:port")
        try:
            if found[1]:
                host(found[1].removeprefix("[").removesuffix("]"))
        except ValueError as exc:
            raise ValueError(f"has an entry whose host {exc}: {entry}") from None
        if not 1 <= int(found[2]) <= 65535:
            raise ValueError(f"has an entry whose port must be from 1 to 65535: {entry}")
    return _text(2000)(raw)


def _folder(raw: str) -> str:
    if raw and not Path(raw).is_absolute():
        raise ValueError("must be a full path")
    return _text()(raw)


def _web_address(raw: str) -> str:
    if not re.fullmatch(r"https?://\S+", raw):
        raise ValueError("must start with http:// or https://")
    return _text()(raw)


def _max_points(raw: str) -> int | None:
    return _whole(0, 100_000_000)(raw) or None


@dataclass(frozen=True)
class Setting:
    default: Any
    read: Callable[[str], Any]
    key: str = ""          # where Settings kept it before this module; else "setting.<name>"
    secret: bool = False   # can be replaced, never sent back
    restart: bool = False  # used only at the start


SETTINGS: dict[str, Setting] = {
    "BEAST_HOST": Setting("localhost", host),
    "BEAST_PORT": Setting(30005, _whole(1, 65535)),
    "BEAST_CONTROL": Setting(False, _switch),
    "BEAST_CLASSIC": Setting(False, _switch),
    "BEAST_DF_FILTER": Setting(False, _switch),
    "BEAST_SUPPRESS_045": Setting(False, _switch),
    "BEAST_MODE_AC": Setting(False, _switch),
    "MODE_AC_RADAR_ENABLED": Setting(False, _switch),
    "BEAST_CRC": Setting(True, _switch),
    "BEAST_FEC": Setting(True, _switch),
    "BEAST_VERBATIM": Setting(False, _switch),
    "HOME_COUNTRY": Setting("", _text(80)),
    "RECEIVER_ALT_FT": Setting(0.0, _altitude),
    "MLAT_SERVERS": Setting("", _mlat),
    "AIRCRAFT_TIMEOUT": Setting(60, _whole(5, 3600)),
    "RARE_THRESHOLD": Setting(5, _whole(0, 100_000)),
    "MAX_RANGE_NM": Setting(300.0, _number(1, 1000)),
    "MINUTE_STATS_RETENTION_DAYS": Setting(30, _whole(1, 36500)),
    "EVENT_RETENTION_DAYS": Setting(365, _whole(1, 36500)),
    "DAILY_AIRCRAFT_SEEN_RETENTION_DAYS": Setting(365, _whole(1, 36500)),
    "TERRAIN_ENABLED": Setting(True, _switch),
    "BACKUP_PATH": Setting("", _folder, key="backup_path"),
    "BACKUP_RETAIN": Setting(7, _whole(0, 100_000), key="backup_retain"),
    "NTFY_URL": Setting("", _web_address, secret=True),
    "NOTIFY_EMAIL_TO": Setting("", _text()),
    "NOTIFY_EMAIL_FROM": Setting("", _text()),
    "NOTIFY_SMTP_HOST": Setting("localhost", host),
    "NOTIFY_SMTP_PORT": Setting(587, _whole(1, 65535)),
    "NOTIFY_SMTP_USER": Setting("", _text()),
    "NOTIFY_SMTP_PASS": Setting("", _text(), secret=True),
    "NOTIFY_EMERGENCY": Setting(True, _switch, key="notify_emergency"),
    "NOTIFY_ACAS": Setting(False, _switch, key="notify_acas"),
    "NOTIFY_MILITARY": Setting(False, _switch, key="notify_military"),
    "NOTIFY_INTERESTING": Setting(False, _switch, key="notify_interesting"),
    "INGEST_MODE": Setting("beast", _choice("beast", "readsb", "hybrid"), restart=True),
    "READSB_STATS_ENABLED": Setting(None, _switch, restart=True),  # None: on where readsb decodes
    "READSB_JSON_DIR": Setting("/run/readsb", _folder, restart=True),
    "AIRSPY_STATS_PATH": Setting("/run/airspy_adsb/stats.json", _folder),
    "MLAT_FUSION": Setting("none", _choice("none", "spike_filter", "weighted", "kalman")),
    "GHOST_FILTER_MSGS": Setting(2, _whole(0, 1000)),
    "HIRES_MAX_AGE_S": Setting(43200, _whole(600, 604800)),
    "HIRES_MAX_POINTS": Setting(None, _max_points),
}
# These have their own place in Settings and their own routes.
ELSEWHERE = {name for name, setting in SETTINGS.items() if setting.key}
MOVED = frozenset(SETTINGS) | {"RECEIVER_LAT", "RECEIVER_LON"}

ADVANCED = frozenset("""
MODE_AC_SPACING MODE_AC_TIMING_SHADOW
HOST_PORT DB_PATH ADSB_DATA_DIR READSB_POLL_INTERVAL_S READSB_AIRCRAFT_JSON_PATH READSB_AIRCRAFT_JSON_URL
POS_FRESH_S ALT_FRESH_S SQLITE_SYNCHRONOUS RARITY_RECALC_SECONDS REGISTRY_FLUSH_SECONDS MEMORY_POLICY_ENABLED
QUEUE_PRESSURE_ELEVATED QUEUE_PRESSURE_HIGH QUEUE_PRESSURE_CRITICAL SNAPSHOT_MODE_OVERRIDE PUSH_INTERVAL_S
WS_SEND_TIMEOUT_S CORS_ORIGINS DECODE_BATCH_SIZE DECODE_BATCH_SIZE_MAX DECODE_BATCH_BACKLOG_THRESHOLD
RADAR_IID_WS_REBUILD_INTERVAL_S TIMING_WS_MAX_SENT_EVENTS DEBUG_LOG DEBUG_TOOLS COMMB_DIAGNOSTICS REPLY_CONFLICT_MONITOR DEBUG_ENRICHMENT LIBDECODE_PATH
RADAR_CORE_ENABLED RADAR_CORE_MANAGED RADAR_CORE_BINARY RADAR_CORE_SOCKET RADAR_CORE_STARTUP_TIMEOUT_S
RADAR_CORE_CONNECT_TIMEOUT_S RADAR_CORE_RECONNECT_DELAY_S RADAR_CORE_DEBUG_LOG RADAR_DIAGNOSTICS
RADAR_CORE_SITE_FIT_FAMILIES RADAR_CORE_PULSE_SORTING RADAR_CORE_SYNC_MODE RADAR_CORE_SITE_FIT_PATH
RADAR_CORE_SITE_FIT_FAR RADAR_CORE_SITE_FIT_LONG LOCALISE_OBSERVATION_SOCKET RADAR_CORE_PPROF_ADDR RECORD_RADAR_PLACES
RECORD_PAIR_PLACES
RADAR_CORE_MUTEX_PROFILE_FRACTION RADAR_CORE_BLOCK_PROFILE_RATE
""".split())

OBSOLETE = frozenset("""
ADSB_LOCAL_ENTRY_MAX_RANGE_NM ADSB_MAX_IMPLIED_SPEED_KT CHART_MAX_BURST_RESIDUAL_POINTS
CHART_MAX_DF11_RESIDUAL_POINTS CHART_HISTORY_CACHE_TTL_S MLAT_HOST MLAT_PORT RADAR_PLACE_METHOD
RADAR_SYNC_DEEP_DIAGNOSTICS_ENABLED RADAR_SYNC_RESIDUAL_REPLAY_ENABLED RADAR_SYNC_EVENT_HISTORY_ENABLED
RADAR_CORE_TRANSPORT_DEEP_METRICS_ENABLED RADAR_CORE_PROFILE_METRICS_ENABLED RADAR_CORE_REPLAY_CAPTURE_PATH
RADAR_CORE_SYNC_TRACE_IID RADAR_CORE_IPC_DEBUG RADAR_CORE_DEBUG LOCALISE_RECEIVER_ID CAST_PREVIEW_API_BASE
""".split())

# Set by the package, the image or the compose file.
_INTERNAL = {"ADSB_ENV_FILE", "ADSB_INSTALLED_AS", "ADSB_UPDATE_DIR", "ADSB_VERSION", "ADSB_STACK_DIR"}
# In a container the environment also has names of other programs; these are plainly meant for us.
_OURS = ("ADSB_", "BEAST_", "MLAT_", "NOTIFY_", "NTFY_", "RADAR_", "READSB_", "RECEIVER_", "HIRES_",
         "DECODE_BATCH_", "QUEUE_PRESSURE_", "LOCALISE_", "CHART_", "BACKUP_")

_lock = RLock()
_running: dict[str, Any] = {}    # value in use for each setting that needs a restart
_import_invalid: list[str] = []


def ignored_environment(environ: dict[str, str] | None = None, env_file: Path | None = None) -> dict[str, list[str]]:
    """Names set in the environment that have no effect, by reason. Never their values."""
    environ = dict(os.environ) if environ is None else environ
    path = config.ENV_FILE if env_file is None else env_file
    in_file = {name: value or "" for name, value in dotenv_values(path).items()} if path.is_file() else {}
    names = {name for name, value in (environ | in_file).items() if value.strip()} - _INTERNAL
    known = MOVED | ADVANCED | OBSOLETE
    unknown = {n for n in names - known if n in in_file or n.startswith(_OURS)}
    return {
        "moved": sorted(names & MOVED),
        "unused": sorted(names & OBSOLETE),
        "unknown": sorted(unknown),
        "invalid": sorted((set(config.ENV_INVALID) | set(_import_invalid)) & names),
    }


# ── Saving and using ──

def _key(name: str) -> str:
    return SETTINGS[name].key or f"setting.{name}"


def _saved(db, name: str) -> Any:
    raw = db.get_saved_setting(_key(name))
    if raw is None or (raw == "" and not SETTINGS[name].key):
        return SETTINGS[name].default
    try:
        return SETTINGS[name].read(raw)
    except ValueError as exc:
        log.warning("The saved %s %s; using the default", name, exc)
        return SETTINGS[name].default


def _use(db, names) -> None:
    """Put saved values into config, where the program reads them."""
    for name in names:
        value = _saved(db, name)
        if name == "MLAT_SERVERS":
            continue  # below: it depends on the receiver's host
        if name == "RECEIVER_ALT_FT":
            config.RECEIVER_ALT_SET = bool(db.get_saved_setting(_key(name)))
        elif name == "BACKUP_PATH":
            value = Path(value) if value else None
        elif name == "READSB_STATS_ENABLED" and value is None:
            value = _saved(db, "INGEST_MODE") != "beast"
        setattr(config, name, value)
    config.MLAT_SERVERS = config._parse_mlat_servers(_saved(db, "MLAT_SERVERS"), config.BEAST_HOST)
    # The daily list also feeds what the minute data does, so it is kept at least as long.
    config.DAILY_AIRCRAFT_SEEN_RETENTION_DAYS = max(
        _saved(db, "DAILY_AIRCRAFT_SEEN_RETENTION_DAYS"), config.MINUTE_STATS_RETENTION_DAYS)


def load(db) -> None:
    """At the start: copy in the environment's values if that has not been done, then use what is saved."""
    with _lock:
        if db.get_saved_setting("settings_imported") is None:
            _import_environment(db)
        _use(db, SETTINGS)
        _running.update({name: getattr(config, name) for name, s in SETTINGS.items() if s.restart})


def _import_environment(db) -> None:
    env = {name: os.environ[name].strip() for name in MOVED | {"MLAT_HOST", "MLAT_PORT"} if os.environ.get(name, "").strip()}
    if "MLAT_SERVERS" not in env and "MLAT_HOST" in env:
        env["MLAT_SERVERS"] = f"mlat@{env['MLAT_HOST']}:{env.get('MLAT_PORT', '30105')}"
    values: dict[str, str] = {}
    _import_invalid.clear()
    for name, setting in SETTINGS.items():
        raw = env.get(name)
        if raw is None or db.get_saved_setting(_key(name)) is not None:
            continue
        try:
            setting.read(raw)
        except ValueError as exc:
            _import_invalid.append(name)
            log.warning("%s in the environment %s; not copied to Settings", name, exc)
            continue
        if name.startswith("NOTIFY_") and setting.read is _switch:
            raw = "true" if _switch(raw) else "false"  # as the Settings page writes them
        values[_key(name)] = raw
    if {"RECEIVER_LAT", "RECEIVER_LON"} <= env.keys() and db.get_saved_setting("receiver_location") is None:
        try:
            place = {"lat": _number(-90, 90)(env["RECEIVER_LAT"]), "lon": _number(-180, 180)(env["RECEIVER_LON"])}
            values["receiver_location"] = json.dumps(place)
        except ValueError as exc:
            _import_invalid.extend(["RECEIVER_LAT", "RECEIVER_LON"])
            log.warning("The receiver location in the environment %s; not copied to Settings", exc)
    # Without a receiver this is a new install: the first-run screen follows, and until it is
    # answered the environment may still be filled in.
    readsb = SETTINGS["INGEST_MODE"].read(env["INGEST_MODE"]) == "readsb" if (
        "INGEST_MODE" in env and "INGEST_MODE" not in _import_invalid) else False
    if ("BEAST_HOST" in env and "BEAST_HOST" not in _import_invalid) or readsb or db.has_aircraft():
        values |= {"settings_imported": "true", "setup_done": "true"}
    db.save_settings(values)
    if env:
        log.info("Copied to Settings from the environment: %s", ", ".join(sorted(set(env) - set(_import_invalid))))


def used_at_start(name: str) -> Any:
    """The value in use of a setting that needs a restart."""
    return _running.get(name, getattr(config, name))


def setup_needed(db) -> bool:
    return db.get_saved_setting("setup_done") is None


def finish_setup(db) -> None:
    db.save_settings({"settings_imported": "true", "setup_done": "true"})


def current(db) -> dict:
    """For the Settings page: values, which secrets are set, and what waits for a restart."""
    values = {name: _saved(db, name) for name, s in SETTINGS.items() if not s.secret and name not in ELSEWHERE}
    values["RECEIVER_ALT_FT"] = values["RECEIVER_ALT_FT"] if db.get_saved_setting(_key("RECEIVER_ALT_FT")) else None
    if values["READSB_STATS_ENABLED"] is None:
        values["READSB_STATS_ENABLED"] = values["INGEST_MODE"] != "beast"
    return {
        "values": values,
        "set": {name: bool(_saved(db, name)) for name, s in SETTINGS.items() if s.secret},
        "restart": sorted(name for name, used in _running.items() if values[name] != used),
    }


def save(db, changes: dict[str, Any]) -> set[str]:
    """Check every change, then save and use them together. An empty value goes back to the default.
    Returns the names whose value in use is now different."""
    with _lock:
        texts = {}
        endpoint_changed = False
        for name, value in changes.items():
            if name not in SETTINGS or name in ELSEWHERE:
                raise ValueError(f"{name} is not a setting")
            raw = "" if value is None else str(value).lower() if isinstance(value, bool) else str(value).strip()
            try:
                parsed = SETTINGS[name].read(raw) if raw else SETTINGS[name].default
            except ValueError as exc:
                raise ValueError(f"{name} {exc}") from None
            if name in {"BEAST_HOST", "BEAST_PORT"} and parsed != getattr(config, name):
                endpoint_changed = True
            texts[_key(name)] = raw
        if endpoint_changed:
            # Permission to send commands and the meaning of G/g belong to the listener.
            texts.setdefault(_key("BEAST_CONTROL"), "false")
            texts.setdefault(_key("MODE_AC_RADAR_ENABLED"), "false")
            texts.setdefault(_key("BEAST_CLASSIC"), "false")
        used = (*(n for n, s in SETTINGS.items() if not s.restart), "MLAT_SERVERS", "RECEIVER_ALT_SET")
        before = {name: getattr(config, name) for name in used}
        db.save_settings(texts)
        _use(db, [name for name, setting in SETTINGS.items() if not setting.restart])
        return {name for name in used if getattr(config, name) != before[name]}


def mode_ac_endpoint() -> tuple[str, int] | None:
    """Read the listener and its command permission together during a settings change."""
    with _lock:
        if config.MODE_AC_RADAR_ENABLED and used_at_start("INGEST_MODE") != "readsb":
            return config.BEAST_HOST, config.BEAST_PORT
        return None

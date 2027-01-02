"""The values the program runs with.

Settings a user may change have only their default here: settings_store.py puts the saved value in
its place at start and on each change. The others are read from the environment, and from the
environment file, and are listed in docs/advanced-settings.md.
"""
import logging
import os
from pathlib import Path
from typing import Optional
from dotenv import load_dotenv

# The package's service names its file; a source checkout has backend/.env.
ENV_FILE = Path(os.getenv("ADSB_ENV_FILE") or Path(__file__).parent / ".env")
load_dotenv(ENV_FILE)

# Environment settings whose value could not be used, so the default was.
ENV_INVALID: list[str] = []


def _env(name: str, default, read=str):
    """An environment setting. A value that cannot be read must not stop the dashboard."""
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return read(raw)
    except ValueError:
        ENV_INVALID.append(name)
        logging.getLogger(__name__).warning("%s is not valid in the environment; using %r", name, default)
        return default


def host_port() -> int:
    """The port the dashboard answers on; a wrong value must not stop it."""
    raw = os.getenv("HOST_PORT", "").strip()
    return int(raw) if raw.isdecimal() and 0 < int(raw) < 65536 else 8000


BEAST_HOST: str = "localhost"
BEAST_PORT: int = 30005
BEAST_CONTROL: bool = False
BEAST_CLASSIC: bool = False
BEAST_DF_FILTER: bool = False
BEAST_SUPPRESS_045: bool = False
BEAST_MODE_AC: bool = False
MODE_AC_RADAR_ENABLED: bool = False
BEAST_CRC: bool = True
BEAST_FEC: bool = True
BEAST_VERBATIM: bool = False
AIRCRAFT_TIMEOUT: int = 60


def _parse_mlat_servers(val: str, default_host: str) -> list[tuple[str, str, int]]:
    """Parse MLAT_SERVERS env var into list of (name, host, port).

    Two formats are supported per entry:
      Name@host:port  — explicit host (required when host differs from BEAST_HOST)
      Name:port       — host defaults to BEAST_HOST

    Example: "ADSBx@adsbpi:30158,FlightAware:30105,Airplanes:30157"
      → ('ADSBx', 'adsbpi', 30158), ('FlightAware', 'adsbpi', 30105), ('Airplanes', 'adsbpi', 30157)
    """
    servers: list[tuple[str, str, int]] = []
    for i, entry in enumerate(val.split(","), 1):
        entry = entry.strip()
        if not entry:
            continue
        try:
            if "@" in entry:
                # Name@host:port
                name, hostport = entry.split("@", 1)
                host, port_str = hostport.rsplit(":", 1)
            else:
                # Name:port  — use default_host
                name, port_str = entry.rsplit(":", 1)
                host = default_host
            servers.append((name.strip(), host.strip(), int(port_str.strip())))
        except (ValueError, AttributeError):
            logging.getLogger(__name__).warning(
                "MLAT_SERVERS: skipping malformed entry %d %r", i, entry
            )
    return servers


MLAT_SERVERS: list[tuple[str, str, int]] = []

RECEIVER_LAT: Optional[float] = None
RECEIVER_LON: Optional[float] = None


def _parse_alt_ft(val: str) -> float:
    """Parse altitude: '32m' → feet, '106ft' → feet, bare number → feet."""
    v = val.strip().lower()
    if v.endswith('m'):
        return float(v[:-1]) * 3.28084
    if v.endswith('ft'):
        return float(v[:-2])
    return float(v)

RECEIVER_ALT_FT: float = 0.0
RECEIVER_ALT_SET: bool = False  # without one, the ground height at the receiver is used

# DEBUG_ENRICHMENT: 0=off, 1=all (enrichment + ACAS), 2=ACAS only
# Accepts integer (0/1/2) or boolean-style string (true/false)
def _parse_debug_level(val: str) -> int:
    if val.lower() in ("true", "yes"):
        return 1
    if val.lower() in ("false", "no", ""):
        return 0
    return int(val)
DEBUG_ENRICHMENT: int = _env("DEBUG_ENRICHMENT", 0, _parse_debug_level)

HOME_COUNTRY: str = ""
RARE_THRESHOLD: int = 5
# Minimum messages before an aircraft is written to the registry.
# With the ICAO filter enabled, this is a secondary persistence gate —
# mainly guards against very brief sightings (e.g. a single reflected DF17).
# Set to 0 to disable filtering. ADSBex/hexdb hit bypasses this check.
GHOST_FILTER_MSGS: int = 2
EVENT_RETENTION_DAYS: int = 365
MINUTE_STATS_RETENTION_DAYS: int = 30
# How many days to keep the per-day list of aircraft seen. It feeds the calendar
# categories (new, military, notable) and the receiver history position totals.
# Never shorter than MINUTE_STATS_RETENTION_DAYS.
DAILY_AIRCRAFT_SEEN_RETENTION_DAYS: int = 365

DATA_DIR = _env("ADSB_DATA_DIR", Path(__file__).parent / "data", Path)
DATA_DIR.mkdir(parents=True, exist_ok=True)
# Airports and coastline that come with a release. A source checkout has them in DATA_DIR.
STATIC_DATA_DIR = Path(__file__).resolve().parents[1] / "static_data"

DB_PATH: Path = _env("DB_PATH", DATA_DIR / "adsb.db", Path)


def static_data(name: str) -> Path:
    shipped = STATIC_DATA_DIR / name
    return shipped if shipped.exists() else DATA_DIR / name


# How this copy was installed: "package" or "docker", else a source checkout. Both restart the
# program when it stops. Set by the service file and the image, not by users.
INSTALLED_AS: str = os.getenv("ADSB_INSTALLED_AS", "")
# Where updates are asked for (request/) and reported (status/). Unset where there is no updater.
UPDATE_DIR: Optional[Path] = _env("ADSB_UPDATE_DIR", None, Path)

BACKUP_PATH: Optional[Path] = None
BACKUP_RETAIN: int = 7

# Allowed CORS origins. Defaults to the Vite dev server only; not needed in
# production because the frontend is served from the same origin as the backend.
_cors_raw = os.getenv("CORS_ORIGINS", "http://localhost:5173")
CORS_ORIGINS: list[str] = [o.strip() for o in _cors_raw.split(",") if o.strip()]

# ---------------------------------------------------------------------------
# Notifications (ntfy.sh and/or SMTP email)
# ---------------------------------------------------------------------------
NTFY_URL: str = ""          # e.g. https://ntfy.sh/my-topic

NOTIFY_EMAIL_TO:   str = ""
NOTIFY_EMAIL_FROM: str = ""
NOTIFY_SMTP_HOST:  str = "localhost"
NOTIFY_SMTP_PORT:  int = 587
NOTIFY_SMTP_USER:  str = ""
NOTIFY_SMTP_PASS:  str = ""

# Trigger switches — defaults: emergency on, everything else off
def _bool(key: str, default: bool) -> bool:
    v = os.getenv(key, "")
    if not v:
        return default
    return v.lower() not in ("0", "false", "no")

NOTIFY_EMERGENCY:    bool = True
NOTIFY_ACAS:         bool = False
NOTIFY_MILITARY:     bool = False
NOTIFY_INTERESTING:  bool = False

COMMB_DIAGNOSTICS: bool = _bool("COMMB_DIAGNOSTICS", True)
REPLY_CONFLICT_MONITOR: bool = _bool("REPLY_CONFLICT_MONITOR", False)
DEBUG_LOG: bool = _bool("DEBUG_LOG", False)  # set true to enable verbose logging
# Developer tools: their routes, the API docs and their panels in the UI. A server setting, not one
# in the UI: the dashboard has no login, so anyone on the network could switch it on there.
DEBUG_TOOLS: bool = _bool("DEBUG_TOOLS", False)

# ---------------------------------------------------------------------------
# SQLite / Pi tuning
# ---------------------------------------------------------------------------
# synchronous=NORMAL is safe with WAL and eliminates most fsync() calls.
# Use FULL only if the Pi's power supply is unreliable.
SQLITE_SYNCHRONOUS: str = os.getenv("SQLITE_SYNCHRONOUS", "NORMAL")

# How often to run the full-table rarity recalculation (seconds).
# The rare flag changes only when a new type appears; daily is more than enough.
# Default: 6 hours (21600 s). Set to 3600 for hourly, 86400 for daily.
RARITY_RECALC_SECONDS: float = _env("RARITY_RECALC_SECONDS", 21600, float)

# MLAT position quality and fusion mode.
# none         — Phase A: last-write-wins, no position change (default, safe)
# spike_filter — reject fixes whose implied groundspeed exceeds threshold
# weighted     — ECEF weighted centroid of recent fixes from all active sources
MLAT_FUSION: str = "none"

# Freshness gates used when persisting coverage altitude values.
POS_FRESH_S: float = _env("POS_FRESH_S", 15, float)
ALT_FRESH_S: float = _env("ALT_FRESH_S", 20, float)

# How often to flush buffered aircraft_registry upserts to disk (seconds).
# Buffers write_minute()'s per-aircraft upserts so SD writes happen at most
# once per interval rather than once per minute per aircraft.
REGISTRY_FLUSH_SECONDS: float = _env("REGISTRY_FLUSH_SECONDS", 300, float)

# readsb aircraft JSON source for position QA checker.
READSB_AIRCRAFT_JSON_PATH: str = os.getenv("READSB_AIRCRAFT_JSON_PATH", "/run/readsb/aircraft.json")
_AIRCRAFT_JSON_URL: str = os.getenv("READSB_AIRCRAFT_JSON_URL", "")


def aircraft_json_url() -> str:
    return _AIRCRAFT_JSON_URL or f"http://{BEAST_HOST}/tar1090/data/aircraft.json"

# ---------------------------------------------------------------------------
# Ingest mode (Phase 3)
# ---------------------------------------------------------------------------
# beast   — decode raw Beast TCP stream (current behaviour, default)
# readsb  — poll readsb JSON files; no Beast connection
# hybrid  — readsb JSON for positions + Beast/MLAT for ACAS/raw DF counts
INGEST_MODE: str = "beast"
# Supplement primary Beast input with local SDR health files when available.
READSB_STATS_ENABLED: bool = False
# Directory written by readsb (aircraft.json, stats.json, receiver.json).
READSB_JSON_DIR: str = "/run/readsb"
# Path to airspy_adsb stats.json — optional, only present on Airspy SDR installs.
AIRSPY_STATS_PATH: str = "/run/airspy_adsb/stats.json"
# How often to poll aircraft.json (seconds); should match readsb's --write-json interval.
READSB_POLL_INTERVAL_S: float = _env("READSB_POLL_INTERVAL_S", 1.0, float)

# Maximum range (nm) from the receiver for accepted ADS-B positions.
# Mirrors readsb's receiver_range config; 300 nm is a typical ADS-B horizon.
MAX_RANGE_NM: float = 300.0

# ---------------------------------------------------------------------------
# Hi-res timelapse buffer
# ---------------------------------------------------------------------------
# How long to retain in-memory position samples.  12 h is the default
# (down from the original 24 h) to halve worst-case RAM usage.
HIRES_MAX_AGE_S: int = 43200
# Hard cap on total points across all ICAOs.  When hit, the oldest
# points are dropped to make room for new ones.  500 k points ≈ 100–200 MB Python RSS
# depending on GC pressure; reduce if running on a constrained device.
# Set to 0 or leave unset to disable the cap and rely solely on age-based eviction.
HIRES_MAX_POINTS: int | None = None

# Per-client WebSocket send timeout.  Clients that can't accept a payload
# within this window are disconnected — prevents one stalled browser from
# blocking the broadcast to all other clients.
WS_SEND_TIMEOUT_S: float = _env("WS_SEND_TIMEOUT_S", 2.0, float)

# How often to push a snapshot to WebSocket clients (seconds).
# Default 1.0 s.  Pi deployments can set 1.5 or 2.0 to halve broadcast CPU.
PUSH_INTERVAL_S: float = _env("PUSH_INTERVAL_S", 1.0, float)

# Force snapshot mode for broadcast, overriding the memory-policy auto-detection.
# Valid values: full, reduced, thin.  Leave empty to use auto-detection (default).
SNAPSHOT_MODE_OVERRIDE: str = os.getenv("SNAPSHOT_MODE_OVERRIDE", "").lower()

# Decoder batch size: baseline number of messages drained from the queue per
# lock acquisition. Under backlog the worker may adapt upward to the max below.
# Higher values reduce queue/GIL overhead at the cost of longer per-batch
# latency. The feed is read about 50 times a second, so 64 is one read in busy
# airspace. Set to 1 to restore near single-message behaviour when adaptive
# growth is also disabled.
DECODE_BATCH_SIZE: int = _env("DECODE_BATCH_SIZE", 64, int)
DECODE_BATCH_SIZE_MAX: int = _env("DECODE_BATCH_SIZE_MAX", 128, int)
DECODE_BATCH_BACKLOG_THRESHOLD: int = _env("DECODE_BATCH_BACKLOG_THRESHOLD", 64, int)
RADAR_IID_WS_REBUILD_INTERVAL_S: float = _env("RADAR_IID_WS_REBUILD_INTERVAL_S", 5.0, float)

# How many events the timing WebSocket may send per cycle.  When the raw
# event count exceeds this limit, events are downsampled before serialisation.
TIMING_WS_MAX_SENT_EVENTS: int = _env("TIMING_WS_MAX_SENT_EVENTS", 1000, int)

# Enable radar diagnostics endpoints and hot-path debug instrumentation.
# When False (default): flash events, burst sync timeline, and other
# diagnostics-only structures are not populated, saving CPU and memory.
# Set to True (or "1") on development/server deployments for full diagnostics.
RADAR_DIAGNOSTICS: bool = _bool("RADAR_DIAGNOSTICS", False)

# The worker's observations for aircraft location, whose switch is in Settings.
# Left empty, the socket goes beside the worker's own (below).
LOCALISE_OBSERVATION_SOCKET = os.getenv("LOCALISE_OBSERVATION_SOCKET", "").strip()

# Work out where radars are from their pulses, and record it. Which places are used: radar/tracks.py, take_pulse_place.
RECORD_RADAR_PLACES: bool = _bool("RECORD_RADAR_PLACES", True)

# The same from aircraft that answer one pulse, which needs no repeating sequence.
RECORD_PAIR_PLACES: bool = _bool("RECORD_PAIR_PLACES", True)

# Queue-depth thresholds for CPU-pressure-triggered snapshot degradation.
# When the median queue depth over a 6-cycle window exceeds a threshold the
# snapshot mode escalates (same levels as memory pressure: elevated/high/critical).
# Set a threshold to 0 to disable that level.  Defaults are tuned for Pi 4.
QUEUE_PRESSURE_ELEVATED: int = _env("QUEUE_PRESSURE_ELEVATED", 200, int)
QUEUE_PRESSURE_HIGH:     int = _env("QUEUE_PRESSURE_HIGH", 1000, int)
QUEUE_PRESSURE_CRITICAL: int = _env("QUEUE_PRESSURE_CRITICAL", 3000, int)

# Enable adaptive memory pressure policy (reads /proc/meminfo every 10 s).
# Set to "false" to lock the system to normal/full-retention mode regardless
# of available RAM.  Has no effect on non-Linux hosts.
MEMORY_POLICY_ENABLED: bool = _bool("MEMORY_POLICY_ENABLED", True)

# Enable SRTM terrain downloads and the terrain overlay in the 3D coverage view.
# Set to "false" on systems with limited storage (SRTM tiles are ~25 MB each;
# a full 400 nm radius requires up to ~350 tiles).  When disabled, the terrain
# button is hidden in the UI and no tile downloads or grid processing occur.
TERRAIN_ENABLED: bool = True

# ---------------------------------------------------------------------------
# radar-core Go service integration
# ---------------------------------------------------------------------------
# RADAR_CORE_ENABLED: enable the production radar frame/localisation service.
# radar-core is the sole live frame/FM owner; disabling it leaves radar
# localisation unavailable rather than activating a Python fallback.
RADAR_CORE_ENABLED: bool = _bool("RADAR_CORE_ENABLED", True)
# Unix-domain socket used by radar-core and the Python client.
RADAR_CORE_SOCKET: str = os.getenv("RADAR_CORE_SOCKET", "/run/adsb/radar-core.sock")


def localise_socket() -> str:
    return LOCALISE_OBSERVATION_SOCKET or os.path.join(os.path.dirname(RADAR_CORE_SOCKET), "observations.sock")


# External FRAME_READY is a diagnostic projection only. Go's internal FM worker
# always receives frames and is the sole production owner.
RADAR_CORE_FRAME_READY_OUTPUT_ENABLED: bool = RADAR_DIAGNOSTICS
# RADAR_CORE_MANAGED: when true, backend launches/stops radar-core itself.
# When false, backend waits for an externally managed radar-core at RADAR_CORE_SOCKET.
RADAR_CORE_MANAGED: bool = _bool("RADAR_CORE_MANAGED", True)


def _default_radar_core_binary() -> str:
    # This release's own worker goes before one an earlier install left in /usr/local/bin.
    own = Path(__file__).resolve().parents[1] / "radar-core" / "radar-core"
    return str(own) if own.exists() else "/usr/local/bin/radar-core"


# Path to radar-core binary used in backend-managed mode.
RADAR_CORE_BINARY: str = os.getenv("RADAR_CORE_BINARY", _default_radar_core_binary())
# Startup readiness timeout for backend-managed or external socket wait.
RADAR_CORE_STARTUP_TIMEOUT_S: float = _env("RADAR_CORE_STARTUP_TIMEOUT_S", 15.0, float)
# Client socket connect timeout and reconnect cadence.
RADAR_CORE_CONNECT_TIMEOUT_S: float = _env("RADAR_CORE_CONNECT_TIMEOUT_S", 5.0, float)
RADAR_CORE_RECONNECT_DELAY_S: float = _env("RADAR_CORE_RECONNECT_DELAY_S", 2.0, float)
# Extra radar-core logging (backend bridge + worker stderr/stdout forwarding).
RADAR_CORE_DEBUG_LOG: bool = _bool("RADAR_CORE_DEBUG_LOG", False)

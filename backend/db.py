"""
SQLite persistence layer for ADS-B Dashboard.

Stores per-minute stats, per-day rollups, aircraft registry with notable flags.
All public methods are synchronous and safe to call via asyncio.to_thread().
"""

import calendar
import json
import logging
import math
import os
import sqlite3
import tempfile
import threading
import time
from array import array
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from uuid import uuid4

import numpy as np

import commb_store
import coverage_days
import freshness
import config
import pre_update
import startup_phase
import enrichment as _enrichment
import gps_record
import mlat_delay_record
import wind_record
from event_state import SAME_EMERGENCY_S
from radar import (fit_comparison, locate_record, pair_place, pair_place_record, pulse_place, pulse_place_record,
                   pulse_record)
from signal_utils import raw_signal_to_dbfs
from utils import ONE_LETTER_COUNTRIES, utc_today

log = logging.getLogger(__name__)

# How long a writer waits for another. No write here holds the lock for as much as a second,
# but one caught by a busy disk has held it for over 50 s, and what waited 10 s was lost.
_LOCK_WAIT_S = 60
_LOCK_RETRY_ATTEMPTS = 2
_LOCK_RETRY_BASE_DELAY_S = 0.05
# A backup is kept to this speed. At full speed the nightly one filled the Pi's Wi-Fi for minutes, and
# twice in December 2026 the Wi-Fi stopped passing traffic until the Pi was restarted.
_BACKUP_BYTES_PER_S = 8_000_000
_BACKUP_STEP_BYTES = 2_000_000
_HEATMAP_HOUR_S = 3600
_HEATMAP_CACHE_HOURS = 24
COVERAGE_RETENTION_DAYS = 90
RECEIVER_MINUTES_RETENTION_DAYS = 365
_HEATMAP_OPTIONS_MAX_AGE_S = 3600
# One aircraft over a long time: visit tracks and the Coverage page's aircraft filter.
_COVERAGE_BY_AIRCRAFT = "CREATE INDEX IF NOT EXISTS coverage_samples_icao_ts ON coverage_samples(icao, ts)"
QUALITY_METRICS = (
    "signal_measured", "signal_missing", "signal_zero", "signal_max",
    "signal_levels", "signal_dominant", "alt25", "alt100",
)
RECEIVER_METRICS = (
    "msgs", "aircraft", "per_aircraft", "signal", "position", "mlat",
    "df17", "df11", "df4", "df5", "df18", "df20", "df21", "df0", "df16", "df24",
    "noise", "drops", "range", "weak", "rejected", "p90", "strong_pct", "fresh_adsb", "fresh_mlat",
)
_RECEIVER_COLUMNS = RECEIVER_METRICS + QUALITY_METRICS

# The two event tables predate lifecycle tracking. Keep old IDs (and URLs)
# intact and mark old rows as legacy rather than guessing their outcome.
_EVENT_COMMON = {
    "event_key": "TEXT",
    "status": "TEXT NOT NULL DEFAULT 'legacy'",
    "source": "TEXT",
    "observations": "INTEGER",
    "range_nm": "REAL",
    "operator": "TEXT",
    "updated_ts": "REAL",  # when the row was last written, for pages that ask what changed
}
_EVENT_ADDITIONS = {
    "squawk": {
        **_EVENT_COMMON, "previous_squawk": "TEXT", "next_squawk": "TEXT", "emergency": "TEXT",
        "code_change_ts": "REAL",
    },
    "acas": {
        **_EVENT_COMMON, "ts_last": "INTEGER", "callsign": "TEXT", "raw_threat_icao": "TEXT",
        "stages": "TEXT NOT NULL DEFAULT '[]'",
    },
}
_EVENT_COLUMNS = {
    "squawk": ("ts", "ts_last", "icao", "squawk", "callsign", "altitude",
               *_EVENT_ADDITIONS["squawk"]),
    "acas": ("ts", "icao", "ra_description", "ra_corrective", "ra_sense", "ara_bits",
             "rac_bits", "rat", "mte", "tti", "threat_icao", "threat_alt", "threat_range_nm",
             "threat_bearing_deg", "sensitivity_level", "altitude", *_EVENT_ADDITIONS["acas"]),
}
_CONFIRMED_EVENT = "status NOT IN ('pending','unconfirmed')"


_DB_FAULTS = (
    ("full", "the disk is full"),
    ("locked", "the database is busy"),
    ("readonly", "the database cannot be written to"),
    ("read-only", "the database cannot be written to"),
    ("malformed", "the database is damaged"),
    ("i/o", "the disk gave an error"),
)

def fault_reason(error) -> str:
    """Why the database refused, in words for a page."""
    text = str(error).lower()
    return next((reason for sign, reason in _DB_FAULTS if sign in text), "the database gave an error")


def _event_record(kind: str, row: sqlite3.Row) -> dict:
    event = dict(row)
    event["kind"] = kind
    registry_operator = event.pop("registry_operator", None)
    event["operator"] = event["operator"] or registry_operator
    if kind == "acas":
        event["stages"] = json.loads(event["stages"])
    return event


def _day_bounds(day: str) -> tuple[int, int]:
    """First second of a UTC day, and of the day after it."""
    start = calendar.timegm(date.fromisoformat(day).timetuple())
    return start, start + 86400


def _utc_day(ts: int) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).date().isoformat()

def _oldest_whole_coverage_day() -> str:
    """The oldest UTC day that pruning cannot yet have taken any samples of."""
    return (utc_today() - timedelta(days=COVERAGE_RETENTION_DAYS - 1)).isoformat()


def _calendar_cutoff(months: int) -> str:
    """Match the UTC calendar grid, including its first partial week."""
    today = datetime.now(timezone.utc).date()
    year, month = divmod(today.year * 12 + today.month - 1 - months, 12)
    day = min(today.day, calendar.monthrange(year, month + 1)[1])
    start = date(year, month + 1, day)
    return (start - timedelta(days=start.weekday())).isoformat()


def _raw_signal_to_dbfs(raw: float | int | None) -> float | None:
    return raw_signal_to_dbfs(raw)


@lru_cache(maxsize=256)
def _raw_signal_to_dbfs_bucket(raw: float | int | None) -> int | None:
    """Convert a raw signal byte to a positive dBFS-magnitude heatmap bucket."""
    dbfs = _raw_signal_to_dbfs(raw)
    if dbfs is None:
        return None
    return max(0, int(round(-dbfs)))

# ---------------------------------------------------------------------------
# Curated "interesting" type codes
# Add any type code here to flag matching aircraft as interesting.
# ---------------------------------------------------------------------------
INTERESTING_TYPE_CODES: frozenset[str] = frozenset({
    # -----------------------------------------------------------------------
    # WWII warbirds — British
    # -----------------------------------------------------------------------
    "SPIT", "HURI", "LANC", "MOSQ", "MOS",  "BLEN", "BEAU",
    "TYPH", "TEMP", "HALI", "STIR", "WELD", "SUND",
    # WWII warbirds — American
    "P51",  "P47",  "B17",  "B24",  "B29",  "C47",  "F4U",
    "TBF",  "SBD",  "P38",  "P40",  "T6",
    # WWII warbirds — German/other
    "BF09", "FW19", "JU52", "HE11", "ME62",

    # -----------------------------------------------------------------------
    # Classic piston airliners (rare in service)
    # -----------------------------------------------------------------------
    "DC3",  "DC4",  "DC6",  "DC7",  "L049", "L749", "L1049",

    # -----------------------------------------------------------------------
    # Early jets & classic airliners (increasingly rare)
    # -----------------------------------------------------------------------
    "CONC",                          # Concorde (museum/static only)
    "B703", "B720",                  # Boeing 707/720
    "DC8",  "VC10", "TRID",          # DC-8, VC-10, Trident
    "B721", "B722",                  # Boeing 727-100/200
    "DC9",                           # Douglas DC-9
    "B741", "B742", "B743", "B74S",  # Boeing 747-100/200/300/SP
    "B748",                          # Boeing 747-8
    "MD11",                          # McDonnell Douglas MD-11
    "DC10",                          # McDonnell Douglas DC-10
    "F27",  "F50",  "F100",          # Fokker 27 / 50 / 100
    "BA46",                          # BAe 146 / Avro RJ
    "C141",                          # Lockheed C-141 Starlifter

    # -----------------------------------------------------------------------
    # Strategic airlifters & heavy military transport
    # -----------------------------------------------------------------------
    "A124", "A225",                  # Antonov An-124/225
    "AN22", "AN12", "AN26", "AN72",
    "AN32",                          # Antonov series
    "IL76", "IL78", "IL62", "IL96",  # Ilyushin series
    "C17",  "C5M",                   # C-17 Globemaster, C-5 Galaxy
    "C130", "C30J",                  # C-130 Hercules / C-130J
    "C27J", "CN35", "C295",          # C-27J, CN-235, C-295
    "A400",                          # Airbus A400M Atlas
    "L382",                          # Lockheed L-382 (civil C-130)
    "Y20",                           # Xian Y-20
    "CL44",                          # Canadair CL-44

    # -----------------------------------------------------------------------
    # Military tankers
    # -----------------------------------------------------------------------
    "K35R", "K35E",                  # KC-135 Stratotanker variants
    "KC10",                          # KC-10 Extender
    "KC46",                          # KC-46 Pegasus
    "KDC1",                          # KC-767

    # -----------------------------------------------------------------------
    # AEW&C / radar aircraft
    # -----------------------------------------------------------------------
    "E3TF",                          # E-3 Sentry AWACS
    "E767",                          # E-767 AWACS
    "E2",   "E2C",                   # E-2 Hawkeye
    "E737",                          # Boeing E-7A Wedgetail

    # -----------------------------------------------------------------------
    # SIGINT / electronic intelligence / maritime patrol
    # -----------------------------------------------------------------------
    "R135",                          # RC-135 Rivet Joint / Stratotanker
    "RC12",                          # RC-12 Guardrail
    "EP3E",                          # EP-3E Aries II
    "P3",                            # P-3 Orion
    "P8",                            # P-8 Poseidon

    # -----------------------------------------------------------------------
    # Strategic / reconnaissance / UAV
    # -----------------------------------------------------------------------
    "U2",                            # U-2 Dragon Lady
    "SR71",                          # SR-71 Blackbird (museum/research)
    "RQ4",                           # RQ-4 Global Hawk
    "MQ9",                           # MQ-9 Reaper
    "MQ1",                           # MQ-1 Predator

    # -----------------------------------------------------------------------
    # Strategic bombers
    # -----------------------------------------------------------------------
    "B52",                           # B-52 Stratofortress
    "B1B",                           # B-1B Lancer
    "B2",                            # B-2 Spirit
    "TU95",                          # Tupolev Tu-95 Bear
    "T160",                          # Tupolev Tu-160 Blackjack

    # -----------------------------------------------------------------------
    # Rare / oversized cargo
    # -----------------------------------------------------------------------
    "BLCF",                          # Boeing 747 Dreamlifter
    "A3ST",                          # Airbus Beluga / BelugaXL

    # -----------------------------------------------------------------------
    # Notable helicopters
    # -----------------------------------------------------------------------
    "MI26",                          # Mil Mi-26 Halo
    "MI8",  "MI17",                  # Mil Mi-8 / Mi-17
    "KA32", "KA27",                  # Kamov Ka-32 / Ka-27
    "CH47",                          # CH-47 Chinook
    "UH60",                          # UH-60 Black Hawk
    "S61",  "S64",                   # Sikorsky S-61 / S-64 Skycrane
    "EH10",                          # AgustaWestland AW101 Merlin
    "NH90",                          # NHIndustries NH90

    # -----------------------------------------------------------------------
    # Military trainers (often seen on ADS-B during sorties)
    # -----------------------------------------------------------------------
    "T33",  "T38",                   # T-33 / T-38 Talon
    "F86",  "MIG15","MIG21",         # Classic jets
    "HAWK",                          # BAE Hawk
    "L39",                           # Aero L-39 Albatros
    "PC21", "PC9",                   # Pilatus PC-21 / PC-9
    "VULT",                          # Vultee BT-13 Valiant

    # -----------------------------------------------------------------------
    # Rare / vintage turboprops
    # -----------------------------------------------------------------------
    "DHC3", "DHC4", "DHC6", "DHC7",  # DHC Otter, Caribou, Twin Otter, Dash 7
    "F27",                            # Fokker F27 Friendship (duplicate-safe)
    "P180",                           # Piaggio P.180 Avanti (distinctive pusher)

    # -----------------------------------------------------------------------
    # Other notable / unusual
    # -----------------------------------------------------------------------
    "BALL",                           # Balloon
})


def _bucket_picks(total: int, picks: int) -> Iterator[int]:
    """One place in each of ``picks`` equal parts of ``total`` rows, in order. Each part's offset
    differs, so a repeating order of aircraft cannot line up with a fixed step."""
    for bucket in range(picks):
        lo, hi = (bucket * total + picks - 1) // picks, ((bucket + 1) * total + picks - 1) // picks
        yield lo + ((bucket * 2654435761) >> 16) % (hi - lo)


def _build_coverage_top10_indices(rows: Iterable[tuple]) -> tuple[list, list, dict, dict]:
    """Count operators and type codes over (operator, type code, positions) and return top-10 index maps.

    Returns (top_ops, top_tcs, op_idx_map, tc_idx_map).
    op_idx_map/tc_idx_map map each top-10 name to its 0-based index; anything
    outside the top 10 maps to index 10 ("other") in the caller.
    """
    op_counts: dict[str, int] = {}
    tc_counts: dict[str, int] = {}
    for operator, type_code, count in rows:
        if operator:
            op_counts[operator] = op_counts.get(operator, 0) + count
        if type_code:
            tc_counts[type_code] = tc_counts.get(type_code, 0) + count
    top_ops = [op for op, _ in sorted(op_counts.items(), key=lambda x: -x[1])[:10]]
    top_tcs = [tc for tc, _ in sorted(tc_counts.items(), key=lambda x: -x[1])[:10]]
    return top_ops, top_tcs, {op: i for i, op in enumerate(top_ops)}, {tc: i for i, tc in enumerate(top_tcs)}


def _collect_visit_merges(
    by_icao: dict,
    max_gap_secs: int,
) -> tuple[list[tuple], list[int]]:
    """Walk each ICAO's chronologically-sorted visits and collect merge operations.

    Returns (updates, deletes):
      updates — list of positional tuples for the UPDATE visits SQL
      deletes — list of visit IDs absorbed into their predecessor

    A pair (a, b) is merged when the gap is within max_gap_secs and the
    callsigns are compatible (same, or at least one is absent).
    """
    updates: list[tuple] = []
    deletes: list[int] = []
    for visits in by_icao.values():
        i = 0
        while i < len(visits) - 1:
            a, b = visits[i], visits[i + 1]
            gap = b["start_ts"] - a["end_ts"]
            cs_a = (a["callsign"] or "").strip().rstrip("_")
            cs_b = (b["callsign"] or "").strip().rstrip("_")
            compatible = (not cs_a) or (not cs_b) or (cs_a == cs_b)
            if gap < max_gap_secs and compatible:
                alts = [x for x in (a["max_altitude"], b["max_altitude"]) if x is not None]
                merged: dict = {
                    "id":           a["id"],
                    "end_ts":       max(a["end_ts"], b["end_ts"]),
                    "callsign":     cs_a or cs_b or None,
                    "squawk":       a["squawk"] or b["squawk"],
                    "max_altitude": max(alts) if alts else None,
                    "msg_count":    (a["msg_count"] or 0) + (b["msg_count"] or 0),
                    "origin_icao":  a["origin_icao"] or b["origin_icao"],
                    "dest_icao":    b["dest_icao"] or a["dest_icao"],
                }
                updates.append((
                    merged["end_ts"], merged["callsign"], merged["squawk"],
                    merged["max_altitude"], merged["msg_count"],
                    merged["origin_icao"], merged["dest_icao"], merged["id"],
                ))
                deletes.append(b["id"])
                # Replace a in-place so it can absorb further neighbours
                visits[i] = {**a, **{k: v for k, v in merged.items() if k != "id"}}
                visits.pop(i + 1)
            else:
                i += 1
    return updates, deletes


class BackupError(Exception):
    """Why a backup failed or its folder was refused, in words for the Settings page."""


# The kinds of data on the Status page, by the start of their table names.
_STORAGE_KINDS = {
    "aircraft": ("aircraft_registry", "type_manufacturer_overrides"),
    "visits":   ("visits",),
    "receiver": ("minute_", "receiver_", "day_", "daily_", "commb_", "freshness_"),
    "coverage": ("coverage_",),
    "events":   ("acas_events", "squawk_events", "event_track_points"),
    "radar":    ("radar_", "locate_checks"),
}


def _storage_kind(table: str) -> str:
    return next((kind for kind, starts in _STORAGE_KINDS.items() if table.startswith(starts)), "other")


def _paced(path: Path, step_bytes: int):
    """A progress callback for a backup into `path` that keeps it to _BACKUP_BYTES_PER_S.

    Each step is sent to the disk before the wait. Otherwise the system would gather the steps
    in memory and send them over the network together, at full speed."""
    began = time.monotonic()

    def progress(_status: int, remaining: int, _total: int) -> None:
        nonlocal began
        with open(path, "rb+") as file:
            os.fsync(file.fileno())
        if remaining:
            began += step_bytes / _BACKUP_BYTES_PER_S
            wait = began - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            else:
                began -= wait  # a slow disk is not made up for by a faster stretch later

    return progress


class StatsDB:
    def __init__(self) -> None:
        self._last_written_ts: int = 0
        self._local = threading.local()  # thread-local connection storage
        self._backup_lock = threading.Lock()
        self._coverage_heatmap_cache: dict[str, dict[int, tuple[int, np.ndarray]]] = {}
        # Rarity is time-gated — the rare flag changes only when a new type
        # appears, so a full-table UPDATE every minute is wasteful on Pi SD.
        self._last_rarity_recalc: float = 0.0
        self._rarity_recalc_interval: float = config.RARITY_RECALC_SECONDS
        # Registry write buffer — collects per-aircraft upserts from write_minute()
        # and flushes them as a batch every REGISTRY_FLUSH_SECONDS.  This reduces
        # aircraft_registry SD writes from ~100/minute to ~100 every 5 minutes.
        self._registry_dirty: dict[str, tuple[dict, int, int]] = {}  # (aircraft, first heard, last heard)
        self._registry_known: set[str] = set()  # aircraft heard at the last minute that are in the registry
        self._last_registry_flush: float = 0.0
        self._registry_flush_interval: float = config.REGISTRY_FLUSH_SECONDS
        self._fit_series: dict = {}  # kept for fit_comparison.advance
        # The filter lists read every stored minute, up to 20 s on a Pi, and hardly change.
        self._heatmap_options: tuple[float, dict] | None = None  # (monotonic time read, lists)
        self._heatmap_options_lock = threading.Lock()
        self._opening = True
        self._init_schema()
        self.commb = commb_store.Store(self._connect)
        self._opening = False
        self._connect().set_progress_handler(None, 0)

    # ------------------------------------------------------------------
    # Connection
    # ------------------------------------------------------------------

    def _connect(self) -> sqlite3.Connection:
        """Return a per-thread persistent SQLite connection.
        Each asyncio.to_thread worker gets its own connection on first call, then
        reuses it. check_same_thread=False is safe here because no connection is
        ever shared between threads — threading.local() enforces that."""
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(str(config.DB_PATH), timeout=_LOCK_WAIT_S, check_same_thread=False)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute(f"PRAGMA synchronous={config.SQLITE_SYNCHRONOUS}")
            conn.execute("PRAGMA cache_size=-8000")   # 8 MB page cache per thread
            conn.execute("PRAGMA temp_store=MEMORY")  # temp tables in RAM, not SD card
            conn.row_factory = sqlite3.Row
            self._local.conn = conn
            if self._opening:
                conn.set_progress_handler(startup_phase.still_working, 100_000)
        return conn

    def _run_with_lock_retry(self, op_name: str, fn):
        """Retry transient SQLite lock failures with a short backoff."""
        delay_s = _LOCK_RETRY_BASE_DELAY_S
        for attempt in range(1, _LOCK_RETRY_ATTEMPTS + 1):
            try:
                return fn()
            except sqlite3.OperationalError as exc:
                if "database is locked" not in str(exc).lower() or attempt == _LOCK_RETRY_ATTEMPTS:
                    raise
                log.warning(
                    "StatsDB: %s hit database lock (attempt %d/%d); retrying in %.2fs",
                    op_name,
                    attempt,
                    _LOCK_RETRY_ATTEMPTS,
                    delay_s,
                )
                time.sleep(delay_s)
                delay_s *= 2.0

    # ------------------------------------------------------------------
    # Schema
    # ------------------------------------------------------------------

    def _init_schema(self) -> None:
        with self._connect() as conn:
            fit_comparison.ensure_schema(conn)
            locate_record.ensure_schema(conn)
            pulse_record.ensure_schema(conn)
            pulse_place_record.ensure_schema(conn)
            pair_place_record.ensure_schema(conn)
            wind_record.ensure_schema(conn)
            gps_record.ensure_schema(conn)
            commb_store.ensure_schema(conn)
            freshness.ensure_schema(conn)
            coverage_days.ensure_schema(conn)
            mlat_delay_record.ensure_schema(conn)
            # Keep local receiver counters separate from legacy mixed-stream rates.
            columns = ", ".join(f"{name} {'INTEGER' if name in QUALITY_METRICS else 'REAL'}"
                                for name in _RECEIVER_COLUMNS)
            conn.execute(f"CREATE TABLE IF NOT EXISTS receiver_minutes (ts INTEGER PRIMARY KEY, {columns})")
            existing = {r[1] for r in conn.execute("PRAGMA table_info(receiver_minutes)")}
            for name in QUALITY_METRICS:
                if name not in existing:
                    conn.execute(f"ALTER TABLE receiver_minutes ADD COLUMN {name} INTEGER")
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS receiver_annotations (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts INTEGER NOT NULL,
                    label TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_receiver_annotations_ts ON receiver_annotations(ts);

                CREATE TABLE IF NOT EXISTS minute_stats (
                    ts          INTEGER PRIMARY KEY,
                    msg_min     REAL    NOT NULL,
                    msg_max     REAL    NOT NULL,
                    msg_mean    REAL    NOT NULL,
                    ac_total    INTEGER NOT NULL,
                    ac_civil    INTEGER NOT NULL,
                    ac_military INTEGER NOT NULL,
                    signal_avg  REAL,
                    signal_min  REAL,
                    signal_max  REAL
                );

                CREATE TABLE IF NOT EXISTS minute_df_counts (
                    ts    INTEGER NOT NULL,
                    df    INTEGER NOT NULL,
                    count INTEGER NOT NULL,
                    PRIMARY KEY (ts, df)
                ) WITHOUT ROWID;

                CREATE TABLE IF NOT EXISTS minute_type_counts (
                    ts        INTEGER NOT NULL,
                    type_code TEXT    NOT NULL,
                    count     INTEGER NOT NULL,
                    PRIMARY KEY (ts, type_code)
                ) WITHOUT ROWID;

                CREATE TABLE IF NOT EXISTS minute_operator_counts (
                    ts       INTEGER NOT NULL,
                    operator TEXT    NOT NULL,
                    count    INTEGER NOT NULL,
                    PRIMARY KEY (ts, operator)
                ) WITHOUT ROWID;

                CREATE TABLE IF NOT EXISTS daily_aircraft_seen (
                    date    TEXT NOT NULL,
                    icao    TEXT NOT NULL,
                    mlat    INTEGER NOT NULL DEFAULT 0,
                    had_pos INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (date, icao)
                );

                CREATE TABLE IF NOT EXISTS receiver_daily_history (
                    date TEXT PRIMARY KEY,
                    pending_token TEXT,
                    max_nm REAL,
                    avg_nm REAL,
                    total INTEGER,
                    adsb_count INTEGER,
                    mlat_count INTEGER,
                    no_pos_count INTEGER
                );

                CREATE TABLE IF NOT EXISTS coverage_daily_polar (
                    date   TEXT    NOT NULL,
                    sector INTEGER NOT NULL,
                    band   INTEGER NOT NULL,
                    count  INTEGER NOT NULL,
                    PRIMARY KEY (date, sector, band)
                );

                CREATE TABLE IF NOT EXISTS coverage_daily_range_hist (
                    date   TEXT    NOT NULL,
                    sector INTEGER NOT NULL,
                    bucket INTEGER NOT NULL,
                    count  INTEGER NOT NULL,
                    PRIMARY KEY (date, sector, bucket)
                );

                -- Bytes in use at the end of each day's clean-up, for the growth on the Status page.
                CREATE TABLE IF NOT EXISTS database_sizes (
                    date  TEXT PRIMARY KEY,
                    bytes INTEGER NOT NULL
                ) WITHOUT ROWID;

                CREATE TABLE IF NOT EXISTS day_stats (
                    date             TEXT PRIMARY KEY,
                    msg_total        INTEGER NOT NULL DEFAULT 0,
                    msg_max          REAL    NOT NULL DEFAULT 0,
                    ac_peak          INTEGER NOT NULL DEFAULT 0,
                    ac_civil_peak    INTEGER NOT NULL DEFAULT 0,
                    ac_military_peak INTEGER NOT NULL DEFAULT 0,
                    unique_aircraft  INTEGER NOT NULL DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS day_type_counts (
                    date      TEXT    NOT NULL,
                    type_code TEXT    NOT NULL,
                    count     INTEGER NOT NULL,
                    PRIMARY KEY (date, type_code)
                );

                CREATE TABLE IF NOT EXISTS coverage_samples (
                    ts          INTEGER NOT NULL,
                    icao        TEXT    NOT NULL,
                    bearing_deg REAL    NOT NULL,
                    range_nm    REAL    NOT NULL,
                    altitude    INTEGER,
                    signal      INTEGER,
                    mlat        INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (ts, icao)
                ) WITHOUT ROWID;  -- kept in time order, so a period is read in one go

                CREATE TABLE IF NOT EXISTS coverage_heatmap_revisions (
                    hour_ts INTEGER PRIMARY KEY,
                    revision INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS visits (
                    id           INTEGER PRIMARY KEY AUTOINCREMENT,
                    icao         TEXT    NOT NULL,
                    start_ts     INTEGER NOT NULL,
                    end_ts       INTEGER NOT NULL,
                    callsign     TEXT,
                    squawk       TEXT,
                    max_altitude INTEGER,
                    msg_count    INTEGER NOT NULL DEFAULT 0,
                    origin_icao  TEXT,
                    dest_icao    TEXT
                );
                CREATE INDEX IF NOT EXISTS visits_by_aircraft_time ON visits(icao, start_ts, id, end_ts);
                CREATE INDEX IF NOT EXISTS visits_start ON visits(start_ts);
                -- Visits not finished yet, saved every few minutes: see recover_open_visits
                CREATE TABLE IF NOT EXISTS open_visits (
                    icao         TEXT    NOT NULL,
                    start_ts     INTEGER NOT NULL,
                    end_ts       INTEGER NOT NULL,
                    callsign     TEXT,
                    squawk       TEXT,
                    max_altitude INTEGER,
                    msg_count    INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (icao, start_ts)
                ) WITHOUT ROWID;

                CREATE TABLE IF NOT EXISTS aircraft_registry (
                    icao             TEXT    PRIMARY KEY,
                    first_seen       INTEGER NOT NULL,
                    last_seen        INTEGER NOT NULL,
                    sighting_count   INTEGER NOT NULL DEFAULT 1,
                    registration     TEXT,
                    type_code        TEXT,
                    type_category    TEXT,
                    military         INTEGER NOT NULL DEFAULT 0,
                    country          TEXT,
                    foreign_military INTEGER NOT NULL DEFAULT 0,
                    interesting      INTEGER NOT NULL DEFAULT 0,
                    rare             INTEGER NOT NULL DEFAULT 1,
                    first_seen_flag  INTEGER NOT NULL DEFAULT 0,
                    lat              REAL,
                    lon              REAL,
                    operator         TEXT,
                    manufacturer     TEXT,
                    year             TEXT
                );
                CREATE INDEX IF NOT EXISTS aircraft_by_type ON aircraft_registry(type_code, icao);
            """)
        self._run_migrations()
        self._upgrade_layout()
        # Only database copies made by backup() carry this one-use table.
        if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='mode_ac_restore'").fetchone():
            from mode_ac.backup import restore_catalog
            restore_catalog(conn, config.DB_PATH, config.DATA_DIR)
        log.info("DB: schema ready at %s", config.DB_PATH)

    def _upgrade_layout(self) -> None:
        """Work on existing data that is needed once. PRAGMA user_version tells what is done.

        All in one transaction: after a power cut the old tables are still there. The space
        freed stays in the file and is used for new data.
        """
        conn = self._connect()
        if conn.execute("PRAGMA user_version").fetchone()[0] >= 1:
            return
        started = time.monotonic()
        conn.execute("BEGIN IMMEDIATE")
        with conn:
            # Tables found by their key alone, now stored in key order without a second copy of it.
            for table, columns in {
                "minute_df_counts": "ts INTEGER NOT NULL, df INTEGER NOT NULL, count INTEGER NOT NULL",
                "minute_type_counts": "ts INTEGER NOT NULL, type_code TEXT NOT NULL, count INTEGER NOT NULL",
                "minute_operator_counts": "ts INTEGER NOT NULL, operator TEXT NOT NULL, count INTEGER NOT NULL",
                "coverage_samples": """ts INTEGER NOT NULL, icao TEXT NOT NULL, bearing_deg REAL NOT NULL,
                    range_nm REAL NOT NULL, altitude INTEGER, signal INTEGER, mlat INTEGER NOT NULL DEFAULT 0""",
            }.items():
                sql = conn.execute("SELECT sql FROM sqlite_master WHERE name = ?", (table,)).fetchone()[0]
                if "WITHOUT ROWID" in sql.upper():
                    continue
                names = ", ".join(column.split()[0] for column in columns.split(","))
                key = ", ".join(names.split(", ")[:2])
                conn.execute(f"CREATE TABLE {table}_new ({columns}, PRIMARY KEY ({key})) WITHOUT ROWID")
                conn.execute(f"INSERT INTO {table}_new SELECT {names} FROM {table} ORDER BY {key}")
                conn.execute(f"DROP TABLE {table}")  # its indexes go with it
                conn.execute(f"ALTER TABLE {table}_new RENAME TO {table}")
            conn.execute(_COVERAGE_BY_AIRCRAFT)
            fit_comparison.compact(conn)
            conn.execute("DROP INDEX IF EXISTS visits_icao")  # replaced by visits_by_aircraft_time
            # Days recorded before daily_aircraft_seen had the column.
            conn.execute("""
                UPDATE daily_aircraft_seen SET had_pos = 1
                WHERE had_pos = 0
                  AND (date, icao) IN (
                      SELECT DISTINCT date(ts, 'unixepoch'), icao FROM coverage_samples
                  )
            """)
            conn.execute("PRAGMA user_version = 1")
        log.warning("DB: storage layout upgraded in %.1f s", time.monotonic() - started)

    def _run_migrations(self) -> None:
        """Apply incremental ALTER TABLE and CREATE TABLE migrations.

        Each block is idempotent (try/except on already-existing columns/tables).
        New migrations should be appended at the end.
        """
        # first_seen_flag added after initial schema
        try:
            with self._connect() as conn:
                conn.execute(
                    "ALTER TABLE aircraft_registry ADD COLUMN first_seen_flag INTEGER NOT NULL DEFAULT 0"
                )
            log.info("DB: migrated aircraft_registry — added first_seen_flag")
        except Exception:
            pass  # column already exists

        # Old summaries lack sample counts. Backfill them one day at a time.
        with self._connect() as conn:
            existing = {r[1] for r in conn.execute("PRAGMA table_info(receiver_daily_history)")}
            for name, kind in (("range_count", "INTEGER"), ("p99_nm", "REAL"), ("local_max_nm", "REAL")):
                if name not in existing:
                    conn.execute(f"ALTER TABLE receiver_daily_history ADD COLUMN {name} {kind}")
            if "local_max_nm" not in existing and "range_count" in existing:
                # Invalidate only the derived range cache on intermediate installs.
                conn.execute("UPDATE receiver_daily_history SET range_count = NULL WHERE range_count > 0")

        # Signal columns in minute_stats
        with self._connect() as conn:
            for col in ("signal_avg REAL", "signal_min REAL", "signal_max REAL",
                        "ac_with_pos INTEGER", "ac_mlat INTEGER"):
                try:
                    conn.execute(f"ALTER TABLE minute_stats ADD COLUMN {col}")
                except Exception:
                    pass

        # readsb-sourced SDR/CPR health columns
        with self._connect() as conn:
            for col in (
                "noise_dbfs REAL", "blocks_dropped INTEGER",
                "cpr_global_ok INTEGER", "cpr_global_bad INTEGER", "cpr_local_ok INTEGER",
                "tracks_all INTEGER", "tracks_single_msg INTEGER",
            ):
                try:
                    conn.execute(f"ALTER TABLE minute_stats ADD COLUMN {col}")
                except Exception:
                    pass

        # lat/lon/operator/manufacturer/year in aircraft_registry
        with self._connect() as conn:
            for col in ("lat REAL", "lon REAL", "operator TEXT", "manufacturer TEXT", "year TEXT"):
                try:
                    conn.execute(f"ALTER TABLE aircraft_registry ADD COLUMN {col}")
                except Exception:
                    pass

        # acas_events table (added for ACAS/TCAS RA logging)
        with self._connect() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS acas_events (
                    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts                 INTEGER NOT NULL,
                    icao               TEXT    NOT NULL,
                    ra_description     TEXT    NOT NULL,
                    ra_corrective      INTEGER NOT NULL DEFAULT 0,
                    ra_sense           TEXT,
                    ara_bits           TEXT,
                    rac_bits           TEXT,
                    rat                INTEGER NOT NULL DEFAULT 0,
                    mte                INTEGER NOT NULL DEFAULT 0,
                    tti                INTEGER NOT NULL DEFAULT 0,
                    threat_icao        TEXT,
                    threat_alt         INTEGER,
                    threat_range_nm    REAL,
                    threat_bearing_deg REAL,
                    sensitivity_level  INTEGER,
                    altitude           INTEGER
                );
                CREATE INDEX IF NOT EXISTS acas_events_ts
                    ON acas_events(ts);
                CREATE INDEX IF NOT EXISTS acas_events_icao
                    ON acas_events(icao);
                CREATE INDEX IF NOT EXISTS acas_events_threat_icao
                    ON acas_events(threat_icao)
                    WHERE threat_icao IS NOT NULL;
            """)

        # squawk_events table — emergency squawk occurrences
        with self._connect() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS squawk_events (
                    id       INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts       INTEGER NOT NULL,
                    ts_last  INTEGER NOT NULL,
                    icao     TEXT    NOT NULL,
                    squawk   TEXT    NOT NULL,
                    callsign TEXT,
                    altitude INTEGER
                );
                CREATE INDEX IF NOT EXISTS squawk_events_ts
                    ON squawk_events(ts);
                CREATE INDEX IF NOT EXISTS squawk_events_icao
                    ON squawk_events(icao);
            """)

        # type_manufacturer_overrides — user-defined type_code → manufacturer mappings
        with self._connect() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS type_manufacturer_overrides (
                    type_code    TEXT PRIMARY KEY,
                    manufacturer TEXT NOT NULL
                );
            """)

        # notify_watchlist, notify_prefs, cast_config, cast_rules
        with self._connect() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS notify_watchlist (
                    icao         TEXT    PRIMARY KEY,
                    label        TEXT,
                    max_range_nm REAL,
                    added_ts     INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS notify_prefs (
                    key   TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS cast_config (
                    key   TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS cast_rules (
                    id               INTEGER PRIMARY KEY AUTOINCREMENT,
                    match_type       TEXT    NOT NULL,
                    match_value      TEXT,
                    max_range_nm     REAL,
                    max_altitude_ft  INTEGER,
                    enabled          INTEGER NOT NULL DEFAULT 1
                );
            """)

        # mlat/had_pos columns in daily_aircraft_seen
        with self._connect() as conn:
            for col in ("mlat INTEGER NOT NULL DEFAULT 0", "had_pos INTEGER NOT NULL DEFAULT 0"):
                try:
                    conn.execute(f"ALTER TABLE daily_aircraft_seen ADD COLUMN {col}")
                except Exception:
                    pass

        # mlat column in coverage_samples
        with self._connect() as conn:
            try:
                conn.execute("ALTER TABLE coverage_samples ADD COLUMN mlat INTEGER NOT NULL DEFAULT 0")
            except Exception:
                pass

        # max_altitude_ft in cast_rules
        with self._connect() as conn:
            try:
                conn.execute("ALTER TABLE cast_rules ADD COLUMN max_altitude_ft INTEGER")
            except Exception:
                pass

        # radar_iids table (passive radar positioning)
        with self._connect() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS radar_iids (
                    iid             INTEGER PRIMARY KEY,
                    resolution_mode TEXT    NOT NULL DEFAULT 'auto',
                    status          TEXT    NOT NULL DEFAULT 'UNKNOWN',
                    period_s        REAL,
                    verified_period_s REAL,
                    secondary_period_s REAL,
                    period_std_s    REAL,
                    rpm             REAL,
                    last_updated    REAL    NOT NULL DEFAULT 0,
                    multi_radar_flag INTEGER NOT NULL DEFAULT 0,
                    primary_support_count INTEGER NOT NULL DEFAULT 0,
                    secondary_support_count INTEGER NOT NULL DEFAULT 0,
                    fm_lat          REAL,
                    fm_lon          REAL,
                    fm_cep_m        REAL,
                    fm_source       TEXT,
                    fm_updated_ts   REAL,
                    fm_valid        INTEGER NOT NULL DEFAULT 0,
                    fm_quality      TEXT,
                    fm_provenance   TEXT NOT NULL DEFAULT '{}',
                    fm_config_epoch INTEGER,
                    fm_retired_config_epoch INTEGER,
                    fm_solve_epoch  INTEGER NOT NULL DEFAULT 0,
                    position_config_epoch INTEGER,
                    manual_lat      REAL,
                    manual_lon      REAL,
                    manual_note     TEXT,
                    manual_updated_ts REAL,
                    unresolvable_reason TEXT,
                    unresolvable_updated_ts REAL
                );

                -- Coincident-illumination pairs, no longer collected (empty everywhere).
                DROP TABLE IF EXISTS radar_calibration;

                CREATE TABLE IF NOT EXISTS radar_frame_positions (
                    iid                 INTEGER NOT NULL,
                    frame_index         INTEGER NOT NULL,
                    sweep_start_us      REAL    NOT NULL,
                    lat                 REAL    NOT NULL,
                    lon                 REAL    NOT NULL,
                    cep_km              REAL    NOT NULL,
                    n_contributing_arcs INTEGER NOT NULL,
                    azimuth_spread_deg  REAL    NOT NULL,
                    weight              REAL    NOT NULL,
                    PRIMARY KEY (iid, sweep_start_us)
                );
                CREATE INDEX IF NOT EXISTS radar_frame_positions_iid
                    ON radar_frame_positions(iid);

                -- One row per radar; several can share an iid. AUTOINCREMENT keeps
                -- the id of a deleted radar from being given to another.
                CREATE TABLE IF NOT EXISTS radar_tracks (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    iid         INTEGER NOT NULL,
                    number      INTEGER,
                    period_s    REAL    NOT NULL,
                    lat         REAL    NOT NULL,
                    lon         REAL    NOT NULL,
                    spread_km   REAL,
                    fits        INTEGER NOT NULL,
                    first_seen  REAL    NOT NULL,
                    last_seen   REAL    NOT NULL,
                    recent_fits TEXT    NOT NULL,
                    pin_lat     REAL,
                    pin_lon     REAL,
                    pin_note    TEXT,
                    fingerprint TEXT,
                    pattern     TEXT,
                    place_history TEXT
                );

                -- Kept for its stored rows; nothing reads or writes it since the old aircraft
                -- localiser was removed (22 Dec 2026).
                CREATE TABLE IF NOT EXISTS radar_bearing_calibration (
                    iid                 INTEGER PRIMARY KEY,
                    bearing_offset_deg  REAL    NOT NULL,
                    effective_delay_us  REAL    NOT NULL,
                    bearing_sigma_deg   REAL    NOT NULL,
                    n_samples           INTEGER NOT NULL,
                    quality             TEXT    NOT NULL,
                    last_calibrated_ts  REAL    NOT NULL
                );
            """)
            for stmt in (
                "ALTER TABLE radar_iids ADD COLUMN resolution_mode TEXT NOT NULL DEFAULT 'auto'",
                "ALTER TABLE radar_iids ADD COLUMN secondary_period_s REAL",
                "ALTER TABLE radar_iids ADD COLUMN verified_period_s REAL",
                "ALTER TABLE radar_iids ADD COLUMN primary_support_count INTEGER NOT NULL DEFAULT 0",
                "ALTER TABLE radar_iids ADD COLUMN secondary_support_count INTEGER NOT NULL DEFAULT 0",
                # Forward model localisation columns
                "ALTER TABLE radar_iids ADD COLUMN fm_lat REAL",
                "ALTER TABLE radar_iids ADD COLUMN fm_lon REAL",
                "ALTER TABLE radar_iids ADD COLUMN fm_cep_m REAL",
                "ALTER TABLE radar_iids ADD COLUMN fm_source TEXT",
                "ALTER TABLE radar_iids ADD COLUMN fm_updated_ts REAL",
                "ALTER TABLE radar_iids ADD COLUMN fm_valid INTEGER NOT NULL DEFAULT 0",
                "ALTER TABLE radar_iids ADD COLUMN fm_quality TEXT",
                "ALTER TABLE radar_iids ADD COLUMN fm_provenance TEXT NOT NULL DEFAULT '{}'",
                "ALTER TABLE radar_iids ADD COLUMN fm_config_epoch INTEGER",
                "ALTER TABLE radar_iids ADD COLUMN fm_retired_config_epoch INTEGER",
                "ALTER TABLE radar_iids ADD COLUMN fm_solve_epoch INTEGER NOT NULL DEFAULT 0",
                "ALTER TABLE radar_iids ADD COLUMN position_config_epoch INTEGER",
                "ALTER TABLE radar_iids ADD COLUMN manual_lat REAL",
                "ALTER TABLE radar_iids ADD COLUMN manual_lon REAL",
                "ALTER TABLE radar_iids ADD COLUMN manual_note TEXT",
                "ALTER TABLE radar_iids ADD COLUMN manual_updated_ts REAL",
                "ALTER TABLE radar_iids ADD COLUMN unresolvable_reason TEXT",
                "ALTER TABLE radar_iids ADD COLUMN unresolvable_updated_ts REAL",
                # Frame position filter quality columns
                "ALTER TABLE radar_frame_positions ADD COLUMN cluster_dominance_ratio REAL",
                "ALTER TABLE radar_frame_positions ADD COLUMN interpolated_position_fraction REAL",
                "ALTER TABLE radar_tracks ADD COLUMN pin_lat REAL",
                "ALTER TABLE radar_tracks ADD COLUMN pin_lon REAL",
                "ALTER TABLE radar_tracks ADD COLUMN pin_note TEXT",
                "ALTER TABLE radar_tracks ADD COLUMN fingerprint TEXT",
                "ALTER TABLE radar_tracks ADD COLUMN pattern TEXT",
                "ALTER TABLE radar_tracks ADD COLUMN place_history TEXT",
            ):
                try:
                    conn.execute(stmt)
                except Exception:
                    pass

        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            for kind, additions in _EVENT_ADDITIONS.items():
                table = f"{kind}_events"
                existing = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})")}
                for column, definition in additions.items():
                    if column not in existing:
                        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")
                # SQLite permits multiple NULLs for the original, unkeyed events.
                conn.execute(f"CREATE UNIQUE INDEX IF NOT EXISTS {table}_key ON {table}(event_key)")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS event_track_points (
                    event_key TEXT NOT NULL, icao TEXT NOT NULL, ts REAL NOT NULL,
                    lat REAL, lon REAL, altitude INTEGER,
                    PRIMARY KEY (event_key, icao, ts)
                ) WITHOUT ROWID
            """)
            conn.execute("CREATE INDEX IF NOT EXISTS event_track_ts ON event_track_points(ts)")
            self._join_repeated_squawks(conn)
            # The radar change history (radar/history.py). Kept forever (owner decision,
            # 14 Dec 2026): tens of rows a week, so it is left out of prune().
            conn.execute("""
                CREATE TABLE IF NOT EXISTS radar_events (
                    id       INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts       REAL    NOT NULL,
                    radar_id INTEGER,
                    iid      INTEGER,
                    number   INTEGER,
                    kind     TEXT    NOT NULL,
                    detail   TEXT    NOT NULL
                )
            """)
            conn.execute("CREATE INDEX IF NOT EXISTS radar_events_ts ON radar_events(ts)")
            conn.execute("CREATE INDEX IF NOT EXISTS radar_events_radar ON radar_events(radar_id, ts)")

    # ------------------------------------------------------------------
    # Write path (called every minute via asyncio.to_thread)
    # ------------------------------------------------------------------

    def write_minute(self, snapshot: dict) -> None:
        """Persist completed minute stats and current aircraft state."""
        history = snapshot.get("rate_history", [])
        aircraft = snapshot.get("aircraft", [])
        now = time.time()
        today = utc_today().isoformat()

        # The watermark moves only once the transaction has committed: a failed
        # statement or commit rolls the rows back, and the next call must rewrite them.
        written_ts = self._last_written_ts
        with self._connect() as conn:
            # Write all newly completed minute buckets (everything except the last,
            # which is the still-accumulating current minute)
            for entry in history[:-1]:
                ts = entry["minute"] * 60
                if ts <= self._last_written_ts:
                    continue
                conn.execute(
                    "INSERT OR REPLACE INTO minute_stats"
                    " (ts,msg_min,msg_max,msg_mean,ac_total,ac_civil,ac_military,"
                    "signal_avg,signal_min,signal_max,ac_with_pos,ac_mlat)"
                    " VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    (ts, entry["min"], entry["max"], entry["mean"],
                     entry["ac_total"], entry["ac_civil"], entry["ac_military"],
                     entry.get("signal_avg"), entry.get("signal_min"), entry.get("signal_max"),
                     entry.get("ac_with_pos"), entry.get("ac_mlat")),
                )
                written_ts = max(written_ts, ts)

            # Write DF counts for newly completed minutes (same watermark as above)
            conn.executemany(
                "INSERT OR REPLACE INTO minute_df_counts VALUES (?,?,?)",
                (
                    (entry["minute"] * 60, int(df_type), count)
                    for entry in snapshot.get("df_history", [])[:-1]
                    if entry["minute"] * 60 > self._last_written_ts
                    for df_type, count in entry["counts"].items()
                ),
            )

            # Write type and operator counts for the current snapshot
            if history:
                cur_ts = history[-1]["minute"] * 60
                type_counts = Counter(
                    a["type_code"] for a in aircraft if a.get("type_code")
                )
                conn.executemany(
                    "INSERT OR REPLACE INTO minute_type_counts VALUES (?,?,?)",
                    ((cur_ts, tc, cnt) for tc, cnt in type_counts.items()),
                )
                operator_counts = Counter(
                    a["operator"] for a in aircraft if a.get("operator")
                )
                conn.executemany(
                    "INSERT OR REPLACE INTO minute_operator_counts VALUES (?,?,?)",
                    ((cur_ts, op, cnt) for op, cnt in operator_counts.items()),
                )

            # When each aircraft was first and last heard in this stretch of tracking.
            heard = {}
            for ac in aircraft:
                last = int(now - max(0, ac.get("age") or 0))
                heard[ac["icao"]] = (min(last, int(now - (ac.get("tracked_s") or 0))), last)
            days_heard = {icao: _utc_day(last) for icao, (_, last) in heard.items()}

            # Daily aircraft seen (deduped by UTC date + icao)
            # mlat=1 if ever seen via MLAT; had_pos=1 if ever had a decoded position
            conn.executemany(
                """INSERT INTO daily_aircraft_seen (date, icao, mlat, had_pos) VALUES (?,?,?,?)
                   ON CONFLICT(date, icao) DO UPDATE SET
                       mlat    = MAX(mlat,    excluded.mlat),
                       had_pos = MAX(had_pos, excluded.had_pos)
                   WHERE excluded.mlat > mlat OR excluded.had_pos > had_pos""",
                (
                    (days_heard[ac["icao"]], ac["icao"],
                     1 if ac.get("mlat") else 0,
                     1 if ac.get("lat") is not None else 0)
                    for ac in aircraft
                ),
            )
            conn.executemany(
                "DELETE FROM receiver_daily_history WHERE date = ?",
                ((day,) for day in set(days_heard.values()) if day < today),
            )

            # Buffer registry upserts — the latest snapshot value for each ICAO
            # overwrites any earlier buffered entry, so only one upsert per aircraft
            # reaches the DB per flush interval.
            for ac in aircraft:
                first, last = heard[ac["icao"]]
                if ac["icao"] in self._registry_dirty:
                    first = min(first, self._registry_dirty[ac["icao"]][1])
                self._registry_dirty[ac["icao"]] = (ac, first, last)
        self._last_written_ts = written_ts

        # Flush buffered registry upserts when the interval has elapsed. An aircraft that has
        # just appeared does not wait for that: a power cut would leave no trace of it.
        now = time.time()
        if self._registry_dirty and now - self._last_registry_flush >= self._registry_flush_interval:
            self._flush_registry()
        else:
            self._save_to_registry([icao for icao in heard if icao not in self._registry_known])
        self._registry_known = set(heard)

        # Recalculate type-based rarity flags outside the main write transaction,
        # but only when the interval has elapsed — the rare flag changes at most
        # a handful of times per day, so every-minute UPDATEs are unnecessary.
        if now - self._last_rarity_recalc >= self._rarity_recalc_interval:
            self.recalculate_type_rarity()
            self._last_rarity_recalc = now

    def write_receiver_metrics(self, samples: list[dict]) -> None:
        """Store completed UTC minutes. A missing measurement stays NULL, including at restart."""
        if not samples:
            return
        columns = ", ".join(_RECEIVER_COLUMNS)
        placeholders = ", ".join("?" for _ in _RECEIVER_COLUMNS)
        with self._connect() as conn:
            conn.executemany(
                f"INSERT OR REPLACE INTO receiver_minutes (ts, {columns}) VALUES (?, {placeholders})",
                [(row["ts"], *(row.get(k) for k in _RECEIVER_COLUMNS)) for row in samples],
            )

    def write_freshness(self, minute: freshness.Minute) -> None:
        with self._connect() as conn:
            freshness.write(conn, minute)

    def write_readsb_stats(self, ts: int, stats: dict) -> bool:
        """Update SDR/CPR health columns on the minute_stats row for timestamp ts.

        The minute writer calls this after saving the corresponding traffic row.
        A missing row is left alone so an SDR measurement cannot fabricate traffic.
        Returns whether the row was there, so that the caller knows it is saved.
        """
        with self._connect() as conn:
            conn.execute(
                "UPDATE receiver_minutes SET noise = ? WHERE ts = ? AND noise IS NOT ?",
                (stats.get("noise_dbfs"), ts, stats.get("noise_dbfs")),
            )
            saved = conn.execute(
                """UPDATE minute_stats SET
                    noise_dbfs      = ?,
                    blocks_dropped  = ?,
                    cpr_global_ok   = ?,
                    cpr_global_bad  = ?,
                    cpr_local_ok    = ?,
                    tracks_all      = ?,
                    tracks_single_msg = ?
                WHERE ts = ?""",
                (
                    stats.get("noise_dbfs"),
                    stats.get("blocks_dropped"),
                    stats.get("cpr_global_ok"),
                    stats.get("cpr_global_bad"),
                    stats.get("cpr_local_ok"),
                    stats.get("tracks_all"),
                    stats.get("tracks_single_msg"),
                    ts,
                ),
            ).rowcount > 0
        return saved

    def _flush_registry(self) -> None:
        """Write all buffered dirty aircraft to the registry in a single transaction."""
        if not self._registry_dirty:
            return
        count = len(self._registry_dirty)
        self._save_to_registry(list(self._registry_dirty))
        self._last_registry_flush = time.time()
        log.debug("DB: flushed %d registry entries", count)

    def _save_to_registry(self, icaos: list[str]) -> None:
        """Save these buffered aircraft; they leave the buffer once that has succeeded."""
        if not icaos:
            return
        with self._connect() as conn:
            for ac, first_ts, last_ts in map(self._registry_dirty.get, icaos):
                self._upsert_aircraft(conn, ac, last_ts, first_ts)
        for icao in icaos:
            del self._registry_dirty[icao]

    def flush_registry_now(self) -> None:
        """Force an immediate registry flush regardless of the interval — call on shutdown."""
        self._flush_registry()

    def _upsert_aircraft(self, conn: sqlite3.Connection, ac: dict, last_ts: int,
                         first_ts: int | None = None) -> None:
        """Save one aircraft with the times it was heard, not the time of saving.
        first_ts starts this stretch of tracking; a gap of over an hour before it is a new sighting."""
        home = (config.HOME_COUNTRY or "").lower()
        foreign_mil = bool(
            ac.get("military") and home and ac.get("country")
            and ac["country"].lower() != home
        )
        interesting = bool(
            ac.get("type_code") and ac["type_code"].upper() in INTERESTING_TYPE_CODES
        )
        # The live country wins when there is one: for military aircraft it comes from the
        # ICAO address block, as does the startup repair (fix_military_countries).
        # foreign_military is recomputed from whichever country will actually be stored.
        conn.execute("""
            INSERT INTO aircraft_registry
                (icao, first_seen, last_seen, sighting_count,
                 registration, type_code, type_category,
                 military, country, foreign_military, interesting, rare, first_seen_flag,
                 lat, lon, operator, manufacturer, year)
            VALUES (?,?,?,1, ?,?,?, ?,?,?,?,1, 1, ?,?, ?,?,?)
            ON CONFLICT(icao) DO UPDATE SET
                last_seen        = MAX(last_seen, excluded.last_seen),
                sighting_count   = sighting_count +
                    CASE WHEN excluded.first_seen - last_seen > 3600 THEN 1 ELSE 0 END,
                registration     = COALESCE(excluded.registration, registration),
                type_code        = COALESCE(excluded.type_code, type_code),
                type_category    = COALESCE(excluded.type_category, type_category),
                military         = excluded.military,
                country          = COALESCE(excluded.country, country),
                foreign_military = CASE
                    WHEN excluded.military = 0 THEN 0
                    WHEN ? = '' THEN 0
                    ELSE CASE
                        WHEN LOWER(COALESCE(excluded.country, country)) != ?
                        THEN 1 ELSE 0 END
                    END,
                interesting      = excluded.interesting,
                lat              = COALESCE(excluded.lat, lat),
                lon              = COALESCE(excluded.lon, lon),
                operator         = COALESCE(excluded.operator, operator),
                manufacturer     = COALESCE(excluded.manufacturer, manufacturer),
                year             = COALESCE(excluded.year, year)
        """, (
            ac["icao"], last_ts if first_ts is None else first_ts, last_ts,
            ac.get("registration"), ac.get("type_code"), ac.get("type_category"),
            int(bool(ac.get("military"))), ac.get("country"),
            int(foreign_mil), int(interesting),
            ac.get("lat"), ac.get("lon"),
            ac.get("operator"), ac.get("manufacturer"), ac.get("year"),
            # extra params for foreign_military recomputation in UPDATE path:
            home, home,
        ))

    # ------------------------------------------------------------------
    # Day rollup
    # ------------------------------------------------------------------

    def rollup_missed_days(self) -> None:
        """Roll up every completed UTC day that has minute data but no day_stats row.

        Called at startup and once a day has ended. A day without any minute data gets
        no row: nothing was measured, which is not the same as no traffic. Each day
        commits on its own, so one that fails neither blocks the others nor is
        forgotten; the first failure is raised once the rest are done.
        """
        with self._connect() as conn:
            days = [r[0] for r in conn.execute("""
                SELECT day FROM (
                    SELECT DISTINCT date(ts, 'unixepoch') AS day FROM minute_stats WHERE ts < ?
                ) WHERE day NOT IN (SELECT date FROM day_stats) ORDER BY day
            """, (_day_bounds(utc_today().isoformat())[0],))]
        failure: Exception | None = None
        for day in days:
            try:
                with self._connect() as conn:
                    self._rollup_day(conn, day)
                log.info("DB: rolled up %s", day)
            except sqlite3.Error as exc:
                log.exception("DB: rollup of %s failed", day)
                failure = failure or exc
        if failure is not None:
            raise failure

    def _rollup_day(self, conn: sqlite3.Connection, date_str: str) -> None:
        start, end = _day_bounds(date_str)
        conn.execute("""
            INSERT OR REPLACE INTO day_stats
                (date, msg_total, msg_max, ac_peak, ac_civil_peak, ac_military_peak, unique_aircraft)
            SELECT
                ?,
                CAST(SUM(msg_mean * 60) AS INTEGER),
                -- p95 of per-minute mean rates instead of MAX(msg_max); avoids
                -- reconnection bursts or single-second spikes inflating the heatmap
                (SELECT MAX(msg_mean) FROM (
                    SELECT msg_mean,
                           ROW_NUMBER() OVER (ORDER BY msg_mean) AS rn,
                           COUNT(*) OVER () AS n
                    FROM minute_stats
                    WHERE ts >= ? AND ts < ?
                ) WHERE rn * 100 <= n * 95 OR rn = 1),
                MAX(ac_total),
                MAX(ac_civil),
                MAX(ac_military),
                (SELECT COUNT(*) FROM daily_aircraft_seen WHERE date = ?)
            FROM minute_stats
            WHERE ts >= ? AND ts < ?
        """, (date_str, start, end, date_str, start, end))

        conn.execute("""
            INSERT OR REPLACE INTO day_type_counts (date, type_code, count)
            SELECT ?, type_code, MAX(count)
            FROM minute_type_counts
            WHERE ts >= ? AND ts < ?
            GROUP BY type_code
        """, (date_str, start, end))

        self._rollup_day_coverage(conn, date_str)

    def _rollup_day_coverage(self, conn: sqlite3.Connection, date_str: str) -> None:
        """Pre-aggregate coverage_samples for one calendar day into fast-query tables."""
        start, end = _day_bounds(date_str)
        # 32-sector polar bins (11.25° × 25 nm cells)
        conn.execute("DELETE FROM coverage_daily_polar WHERE date = ?", (date_str,))
        conn.execute("""
            INSERT INTO coverage_daily_polar (date, sector, band, count)
            SELECT ?,
                   CAST(bearing_deg / 11.25 AS INTEGER),
                   CAST(range_nm    / 25.0  AS INTEGER),
                   COUNT(*)
            FROM coverage_samples
            WHERE ts >= ? AND ts < ?
              AND bearing_deg IS NOT NULL AND range_nm IS NOT NULL
            GROUP BY CAST(bearing_deg / 11.25 AS INTEGER),
                     CAST(range_nm    / 25.0  AS INTEGER)
        """, (date_str, start, end))

        # 36-sector range histogram (10° × 5 nm buckets) for percentile queries
        conn.execute("DELETE FROM coverage_daily_range_hist WHERE date = ?", (date_str,))
        conn.execute("""
            INSERT INTO coverage_daily_range_hist (date, sector, bucket, count)
            SELECT ?,
                   CAST(bearing_deg / 10.0 AS INTEGER),
                   CAST(range_nm    /  5.0 AS INTEGER),
                   COUNT(*)
            FROM coverage_samples
            WHERE ts >= ? AND ts < ?
              AND bearing_deg IS NOT NULL AND range_nm > 0
            GROUP BY CAST(bearing_deg / 10.0 AS INTEGER),
                     CAST(range_nm    /  5.0 AS INTEGER)
        """, (date_str, start, end))

    @staticmethod
    def _missing_receiver_days(
        conn: sqlite3.Connection, cutoff: str, today: str, limit: int,
        *, ranges: bool, positions: bool,
    ) -> list[str]:
        # Probe the date and timestamp indexes for each calendar day. Looking for
        # any sample, including an invalid range, keeps every probe bounded.
        # A day that has started to lose its samples can no longer be summarised.
        cutoff = max(cutoff, _oldest_whole_coverage_day())
        return [row[0] for row in conn.execute("""
            WITH RECURSIVE days(day) AS (
                SELECT date(?, '-1 day') WHERE date(?, '-1 day') >= ?
                UNION ALL SELECT date(day, '-1 day') FROM days WHERE day > ?
            )
            SELECT day FROM days
            WHERE NOT EXISTS (
                SELECT 1 FROM receiver_daily_history WHERE date = day AND pending_token IS NULL
                  AND (NOT ? OR range_count IS NOT NULL)
            )
              AND (
                (? AND EXISTS (
                    SELECT 1 FROM coverage_samples
                    WHERE ts >= CAST(strftime('%s', day) AS INTEGER) AND ts < CAST(strftime('%s', day, '+1 day') AS INTEGER)
                ))
                OR (? AND EXISTS (SELECT 1 FROM daily_aircraft_seen WHERE date = day))
              )
            LIMIT ?
        """, (today, today, cutoff, cutoff, ranges, ranges, positions, limit))]

    @staticmethod
    def _receiver_range_for_day(conn: sqlite3.Connection, day: str) -> sqlite3.Row:
        return conn.execute("""
            WITH ranked AS (
                SELECT range_nm, mlat,
                       ROW_NUMBER() OVER (ORDER BY range_nm) AS rn,
                       COUNT(*) OVER () AS n
                FROM coverage_samples
                WHERE ts >= CAST(strftime('%s', ?) AS INTEGER) AND ts < CAST(strftime('%s', ?, '+1 day') AS INTEGER)
                  AND range_nm > 0
            )
            SELECT ? AS date,
                   ROUND(MIN(CASE WHEN rn * 100 >= n * 95 THEN range_nm END), 1) AS max_nm,
                   ROUND(AVG(range_nm), 1) AS avg_nm,
                   ROUND(MIN(CASE WHEN rn * 100 >= n * 99 THEN range_nm END), 1) AS p99_nm,
                   COUNT(*) AS range_count,
                   ROUND(MAX(CASE WHEN mlat = 0 AND range_nm <= ? THEN range_nm END), 1) AS local_max_nm
            FROM ranked
        """, (day, day, day, config.MAX_RANGE_NM)).fetchone()

    @staticmethod
    def _receiver_positions_for_day(conn: sqlite3.Connection, day: str) -> sqlite3.Row:
        return conn.execute("""
            WITH pos_flags AS (
                SELECT icao,
                       MAX(mlat = 0) AS had_adsb_pos,
                       MAX(mlat = 1) AS had_mlat_pos
                FROM coverage_samples
                WHERE ts >= CAST(strftime('%s', ?) AS INTEGER) AND ts < CAST(strftime('%s', ?, '+1 day') AS INTEGER)
                GROUP BY icao
            )
            SELECT ? AS date,
                   NULLIF(COUNT(*), 0) AS total,
                   SUM(COALESCE(pos.had_adsb_pos, 0)) AS adsb_count,
                   SUM(COALESCE(pos.had_adsb_pos, 0) = 0
                       AND COALESCE(pos.had_mlat_pos, 0) = 1) AS mlat_count,
                   SUM(COALESCE(pos.had_adsb_pos, 0) = 0
                       AND COALESCE(pos.had_mlat_pos, 0) = 0) AS no_pos_count
            FROM daily_aircraft_seen AS seen
            LEFT JOIN pos_flags AS pos ON pos.icao = seen.icao
            WHERE seen.date = ?
        """, (day, day, day, day)).fetchone()

    def backfill_receiver_history_day(self) -> bool:
        """Summarize at most one completed UTC day, newest first."""
        today = utc_today()
        cutoff = (today - timedelta(days=365)).isoformat()
        token = uuid4().hex
        # Usually there is nothing to do, so look before taking the write lock.
        days = self._missing_receiver_days(
            self._connect(), cutoff, today.isoformat(), 1, ranges=True, positions=True,
        )
        if not days:
            return False
        day = days[0]
        with self._connect() as conn:
            conn.execute("""
                INSERT INTO receiver_daily_history (date, pending_token) VALUES (?, ?)
                ON CONFLICT(date) DO UPDATE SET pending_token = excluded.pending_token
            """, (day, token))
        with self._connect() as conn:
            conn.execute("BEGIN")
            ranges = self._receiver_range_for_day(conn, day)
            positions = self._receiver_positions_for_day(conn, day)
        with self._connect() as conn:
            # Any relevant source mutation removes the pending token. Unrelated
            # commits may run during the expensive scan and sort.
            conn.execute("""
                UPDATE receiver_daily_history
                SET max_nm = ?, avg_nm = ?, p99_nm = ?, range_count = ?, local_max_nm = ?,
                    total = ?, adsb_count = ?, mlat_count = ?,
                    no_pos_count = ?, pending_token = NULL
                WHERE date = ? AND pending_token = ?
            """, (*tuple(ranges)[1:], *tuple(positions)[1:], day, token))
        return True

    def _receiver_history_rows(self, days: int, *, ranges: bool) -> tuple[list[sqlite3.Row], bool]:
        today = utc_today()
        cutoff = (today - timedelta(days=days)).isoformat()
        calculate = self._receiver_range_for_day if ranges else self._receiver_positions_for_day
        field = "max_nm" if ranges else "total"
        ready = "AND range_count IS NOT NULL" if ranges else ""
        with self._connect() as conn:
            conn.execute("BEGIN")
            rows = conn.execute(f"""
                SELECT * FROM receiver_daily_history
                WHERE date >= ? AND date < ? AND pending_token IS NULL AND {field} IS NOT NULL {ready}
            """, (cutoff, today.isoformat())).fetchall()
            missing = self._missing_receiver_days(
                conn, cutoff, today.isoformat(), 2, ranges=ranges, positions=not ranges,
            )
            # Keep requests bounded while legacy data warms. One missing day is
            # served in full, including a day just invalidated by retention.
            for day in (*missing[:1], today.isoformat()):
                if day >= cutoff:
                    row = calculate(conn, day)
                    if row[field] is not None:
                        rows.append(row)
        return sorted(rows, key=lambda row: row["date"]), len(missing) > 1

    def prepare_coverage_day(self) -> bool:
        """Summarise at most one finished UTC day for the flow map and Directions, newest first."""
        return coverage_days.prepare_one(self._connect())

    def backfill_us_mil_years(self) -> None:
        """Set year from FY serial number for US military aircraft lacking a manufacture year."""
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT icao, registration FROM aircraft_registry
                WHERE military = 1
                  AND (year IS NULL OR year = '')
                  AND registration IS NOT NULL AND registration != ''
            """).fetchall()
        updates = [
            (yr, r["icao"])
            for r in rows
            if (yr := _enrichment.extract_us_mil_serial_year(r["registration"]))
        ]
        if updates:
            with self._connect() as conn:
                conn.executemany("UPDATE aircraft_registry SET year = ? WHERE icao = ?", updates)
        log.info("DB: backfilled year for %d US military aircraft from serial numbers", len(updates))

    def backfill_daily_coverage(self) -> None:
        """Populate coverage_daily_polar/range_hist for past dates not yet aggregated."""
        with self._connect() as conn:
            first = conn.execute("SELECT MIN(ts) FROM coverage_samples").fetchone()[0]
            if first is None:
                return
            done = {r[0] for r in conn.execute("SELECT DISTINCT date FROM coverage_daily_polar")}
            midnight = _day_bounds(utc_today().isoformat())[0]
            days = [
                day for start in range(first // 86400 * 86400, midnight, 86400)
                if (day := _utc_day(start)) not in done and conn.execute(
                    "SELECT 1 FROM coverage_samples WHERE ts >= ? AND ts < ? LIMIT 1",
                    (start, start + 86400),
                ).fetchone()
            ]
        for day in days:
            with self._connect() as conn:
                self._rollup_day_coverage(conn, day)
            log.info("DB: backfilled coverage stats for %s", day)

    # ------------------------------------------------------------------
    # Prune
    # ------------------------------------------------------------------

    def prune(self) -> None:
        """Delete short-term data older than the retention window."""
        cutoff_ts = int(
            (datetime.now(timezone.utc) - timedelta(days=config.MINUTE_STATS_RETENTION_DAYS))
            .timestamp()
        )
        # The per-day aircraft list, and the receiver history built from it, outlive
        # the per-minute tables.
        cutoff_date = (
            utc_today() - timedelta(days=max(
                config.DAILY_AIRCRAFT_SEEN_RETENTION_DAYS, config.MINUTE_STATS_RETENTION_DAYS,
            ))
        ).isoformat()
        coverage_cutoff_ts = int(
            (datetime.now(timezone.utc) - timedelta(days=COVERAGE_RETENTION_DAYS)).timestamp()
        )
        coverage_cutoff_date = datetime.fromtimestamp(coverage_cutoff_ts, timezone.utc).date().isoformat()
        with self._connect() as conn:
            # The receiver raster has a separate, full-year window.
            conn.execute("DELETE FROM receiver_minutes WHERE ts < ?", (
                int(time.time()) - RECEIVER_MINUTES_RETENTION_DAYS * 86400,))
            conn.execute("DELETE FROM minute_stats WHERE ts < ?", (cutoff_ts,))
            conn.execute("DELETE FROM minute_df_counts WHERE ts < ?", (cutoff_ts,))
            conn.execute("DELETE FROM minute_type_counts WHERE ts < ?", (cutoff_ts,))
            conn.execute("DELETE FROM minute_operator_counts WHERE ts < ?", (cutoff_ts,))
            conn.execute("DELETE FROM daily_aircraft_seen WHERE date < ?", (cutoff_date,))
            conn.execute("""
                DELETE FROM receiver_daily_history
                WHERE pending_token IS NOT NULL AND (date < ? OR date < ?)
            """, (cutoff_date, coverage_cutoff_date))
            conn.execute("""
                UPDATE receiver_daily_history
                SET total = NULL, adsb_count = NULL, mlat_count = NULL, no_pos_count = NULL
                WHERE date < ? AND total IS NOT NULL
            """, (cutoff_date,))
            # A saved summary outlives the samples it was made from. Earlier versions
            # overwrote it with "every aircraft had no position" as they expired: where
            # the aircraft list shows that is false, the counts are unknown.
            conn.execute("""
                UPDATE receiver_daily_history
                SET total = NULL, adsb_count = NULL, mlat_count = NULL, no_pos_count = NULL
                WHERE date < ? AND adsb_count = 0 AND mlat_count = 0 AND EXISTS (
                    SELECT 1 FROM daily_aircraft_seen AS seen
                    WHERE seen.date = receiver_daily_history.date AND seen.had_pos = 1
                )
            """, (coverage_cutoff_date,))
            conn.execute("""
                DELETE FROM receiver_daily_history WHERE date < ? AND date < ?
            """, (cutoff_date, coverage_cutoff_date))
            conn.execute("DELETE FROM coverage_samples WHERE ts < ?", (coverage_cutoff_ts,))
            conn.execute("DELETE FROM coverage_heatmap_revisions WHERE hour_ts < ?", (
                coverage_cutoff_ts // _HEATMAP_HOUR_S * _HEATMAP_HOUR_S,
            ))
            if config.EVENT_RETENTION_DAYS > 0:
                event_cutoff = int(time.time()) - config.EVENT_RETENTION_DAYS * 86400
                for table in ("acas_events", "squawk_events", "event_track_points"):
                    conn.execute(f"DELETE FROM {table} WHERE ts < ?", (event_cutoff,))
            locate_record.prune(conn)
            pulse_place_record.prune(conn)
            pair_place_record.prune(conn)
            wind_record.prune(conn)
            gps_record.prune(conn)
            commb_store.prune(conn)
            freshness.prune(conn)
            coverage_days.prune(conn)
            fit_comparison.thin(conn)
        with self._connect() as conn:
            conn.execute("INSERT OR REPLACE INTO database_sizes VALUES (?, ?)",
                         (utc_today().isoformat(), self._file_bytes(conn)[0]))
        log.info("DB: pruned data older than %s", cutoff_date)

    # ------------------------------------------------------------------
    # Coverage samples
    # ------------------------------------------------------------------

    def write_coverage(self, samples: list[dict]) -> None:
        """Persist one coverage sample per aircraft that has a position.
        Called from the minute write task. Each sample: {icao, ts, bearing_deg,
        range_nm, altitude, signal, mlat}."""
        if not samples:
            return
        with self._connect() as conn:
            conn.executemany(
                "INSERT OR REPLACE INTO coverage_samples "
                "(ts, icao, bearing_deg, range_nm, altitude, signal, mlat) "
                "VALUES (:ts, :icao, :bearing_deg, :range_nm, :altitude, :signal, :mlat)",
                samples,
            )
            timestamps = {sample["ts"] for sample in samples}
            self._invalidate_late_coverage(conn, timestamps)
            self._bump_heatmap_revisions(conn, timestamps)

    def write_coverage_tuples(self, samples: Iterable[tuple]) -> None:
        """Like write_coverage but accepts pre-built (ts, icao, bearing_deg, range_nm,
        altitude, signal, mlat) tuples — avoids per-row dict construction in the caller."""
        if not samples:
            return
        timestamps: set[int] = set()

        def tracked_samples() -> Iterator[tuple]:
            for sample in samples:
                timestamps.add(sample[0])
                yield sample

        with self._connect() as conn:
            conn.executemany(
                "INSERT OR REPLACE INTO coverage_samples "
                "(ts, icao, bearing_deg, range_nm, altitude, signal, mlat) VALUES (?,?,?,?,?,?,?)",
                tracked_samples(),
            )
            self._invalidate_late_coverage(conn, timestamps)
            self._bump_heatmap_revisions(conn, timestamps)

    @staticmethod
    def _bump_heatmap_revisions(conn: sqlite3.Connection, timestamps: set[int]) -> None:
        hours = {ts // _HEATMAP_HOUR_S * _HEATMAP_HOUR_S for ts in timestamps}
        conn.executemany("""
            INSERT INTO coverage_heatmap_revisions (hour_ts, revision) VALUES (?, 1)
            ON CONFLICT(hour_ts) DO UPDATE SET revision = revision + 1
        """, ((hour,) for hour in hours))

    def _invalidate_late_coverage(self, conn: sqlite3.Connection, timestamps: set[int]) -> None:
        """Samples for a finished day arrived: bring what was summarised from that day up to date."""
        today = utc_today().isoformat()
        # An older day has lost samples: what was summarised from it cannot be made again.
        oldest = _oldest_whole_coverage_day()
        for day in {_utc_day(ts) for ts in timestamps}:
            if not oldest <= day < today:
                continue
            conn.execute("DELETE FROM receiver_daily_history WHERE date = ?", (day,))
            if conn.execute(
                "SELECT 1 FROM coverage_daily_polar WHERE date = ? LIMIT 1", (day,)
            ).fetchone():
                self._rollup_day_coverage(conn, day)

    def query_polar(self, days: int, max_points: int = 8000) -> list[dict]:
        """Coverage samples for the last N days, downsampled to max_points for polar scatter plot."""
        cutoff = int((datetime.now(timezone.utc) - timedelta(days=days)).timestamp())
        with self._connect() as conn:
            total = conn.execute(
                "SELECT COUNT(*) FROM coverage_samples WHERE ts >= ?", (cutoff,)
            ).fetchone()[0]
            stride = max(1, -(-total // max_points))  # ceiling division → result ≤ max_points
            rows = conn.execute("""
                SELECT bearing_deg, range_nm, altitude, signal
                FROM (SELECT *, ROW_NUMBER() OVER (ORDER BY ts, icao) AS n
                      FROM coverage_samples WHERE ts >= ?)
                WHERE n % ? = 0
                ORDER BY n
            """, (cutoff, stride)).fetchall()
        return [{"bearing": round(r["bearing_deg"], 1),
                 "range":   round(r["range_nm"], 1),
                 "alt":     r["altitude"],
                 "signal":  r["signal"]} for r in rows]

    def query_max_range_by_bearing(self, days: int, sectors: int = 72) -> list[dict]:
        """Max range in each azimuth sector (default 5° sectors → 72 buckets)."""
        cutoff = int((datetime.now(timezone.utc) - timedelta(days=days)).timestamp())
        sector_width = 360 / sectors
        with self._connect() as conn:
            rows = conn.execute(f"""
                SELECT CAST(bearing_deg / {sector_width} AS INTEGER) AS sector,
                       MAX(range_nm) AS max_range
                FROM coverage_samples
                WHERE ts >= ?
                GROUP BY sector
                ORDER BY sector
            """, (cutoff,)).fetchall()
        return [{"bearing": round(r["sector"] * sector_width + sector_width / 2, 1),
                 "max_range": round(r["max_range"], 1)} for r in rows]

    # ------------------------------------------------------------------
    # ACAS events (called via asyncio.to_thread from main.py / acas.py)
    # ------------------------------------------------------------------

    def upsert_events(self, rows: list[dict]) -> None:
        """Save the latest state of each encounter without changing its public ID."""
        now = time.time()
        with self._connect() as conn:
            for row in rows:
                kind = row["kind"]
                columns = _EVENT_COLUMNS[kind]
                values = {key: row.get(key) for key in columns} | {"updated_ts": now}
                if not row["event_key"]:
                    raise ValueError("Missing event key")
                if kind == "acas":
                    values["stages"] = json.dumps(row["stages"])
                updates = ", ".join(f"{key}=excluded.{key}" for key in columns if key != "event_key")
                conn.execute(f"""
                    INSERT INTO {kind}_events ({', '.join(columns)})
                    VALUES ({', '.join(':' + key for key in columns)})
                    ON CONFLICT(event_key) DO UPDATE SET {updates}
                """, values)

    def open_events(self) -> list[dict]:
        with self._connect() as conn:
            return [_event_record(kind, row) for kind in _EVENT_COLUMNS
                    for row in conn.execute(f"SELECT * FROM {kind}_events WHERE status IN ('pending','active')")]

    def ended_emergencies(self) -> list[dict]:
        """Those that ended so lately that the same code would continue them."""
        with self._connect() as conn:
            return [_event_record("squawk", row) for row in conn.execute(f"""
                SELECT * FROM squawk_events
                WHERE ts_last > ? AND event_key IS NOT NULL AND status <> 'active' AND {_CONFIRMED_EVENT}
                ORDER BY ts_last
            """, (time.time() - SAME_EMERGENCY_S,))]

    @staticmethod
    def _join_repeated_squawks(conn: sqlite3.Connection) -> None:
        """Make one event of each emergency stored as many by versions that ended it at every stray code."""
        first = None
        joined = 0
        for row in conn.execute(f"""
            SELECT * FROM squawk_events WHERE event_key IS NOT NULL AND {_CONFIRMED_EVENT}
            ORDER BY icao, squawk, ts, id
        """).fetchall():
            row = dict(row)
            if (first is None or (row["icao"], row["squawk"]) != (first["icao"], first["squawk"])
                    or row["ts"] - first["ts_last"] > SAME_EMERGENCY_S):
                first = row
                continue
            sources = [source for part in (first, row) for source in (part["source"] or "").split(", ") if source]
            first = {
                **first, **{key: value for key, value in row.items() if value is not None},
                "id": first["id"], "ts": first["ts"], "event_key": first["event_key"],
                "previous_squawk": first["previous_squawk"],
                "next_squawk": row["next_squawk"], "code_change_ts": row["code_change_ts"],
                "ts_last": max(first["ts_last"], row["ts_last"]),
                "observations": (first["observations"] or 0) + (row["observations"] or 0),
                "source": ", ".join(dict.fromkeys(sources)),
            }
            conn.execute("DELETE FROM squawk_events WHERE id = ?", (row["id"],))
            conn.execute(f"""
                UPDATE squawk_events SET {', '.join(f'{key} = :{key}' for key in first if key != 'id')} WHERE id = :id
            """, first)
            conn.execute("UPDATE OR IGNORE event_track_points SET event_key = ? WHERE event_key = ?",
                         (first["event_key"], row["event_key"]))
            conn.execute("DELETE FROM event_track_points WHERE event_key = ?", (row["event_key"],))
            joined += 1
        if joined:
            log.info("DB: joined %d repeated emergency events to the ones they continue", joined)

    def write_event_tracks(self, points: list[tuple]) -> None:
        with self._connect() as conn:
            conn.executemany("""
                INSERT OR IGNORE INTO event_track_points (event_key, icao, ts, lat, lon, altitude)
                VALUES (?,?,?,?,?,?)
            """, points)

    def _event_list(self, kind: str, days: int, limit: int, offset: int, search: str, selection: str,
                    start: float | None, end: float | None, since: float | None) -> list[dict]:
        """start and end choose the time instead of days; since leaves only events written from then on."""
        where = ["e.ts >= ?"]
        params = [int(time.time()) - days * 86400 if start is None else start]
        for value, condition in ((end, "e.ts < ?"), (since, "e.updated_ts >= ?")):
            if value is not None:
                where.append(condition)
                params.append(value)
        extra = join = ""
        if kind == "acas":
            extra = """, t.registration AS threat_reg, t.type_code AS threat_type_code,
                        t.operator AS threat_operator, t.country AS threat_country"""
            join = "LEFT JOIN aircraft_registry t ON e.threat_icao = t.icao"
        if selection == "unconfirmed":
            where.append("e.status IN ('pending','unconfirmed')")
        elif selection and selection != "all":
            where.append("e." + _CONFIRMED_EVENT)
            if selection == "active":
                where.append("e.status='active'")
            elif selection != "confirmed":
                if kind == "acas":
                    where.append("e.ra_corrective=?")
                    params.append(int(selection == "corrective"))
                else:
                    where.append("e.squawk=?")
                    params.append(selection)
        if search.strip():
            fields = ["e.icao", "e.callsign", "r.registration", "r.type_code", "r.operator", "e.operator"]
            fields += ["e.threat_icao", "t.registration", "e.ra_description"] if kind == "acas" else ["e.squawk"]
            where.append("(" + " OR ".join(f"instr(lower({col}),?)" for col in fields) + ")")
            params.extend([search.strip().lower()] * len(fields))
        with self._connect() as conn:
            rows = conn.execute(f"""
                SELECT e.*, r.registration, r.type_code, r.operator AS registry_operator, r.country {extra}
                FROM {kind}_events e
                LEFT JOIN aircraft_registry r ON e.icao = r.icao
                {join}
                WHERE {' AND '.join(where)}
                ORDER BY e.ts DESC, e.id DESC LIMIT ? OFFSET ?
            """, (*params, limit, offset))
            return [_event_record(kind, row) for row in rows]

    def query_squawk_events(self, days: int, limit: int = 500, offset: int = 0,
                            search: str = "", filter: str = "", *, start: float | None = None,
                            end: float | None = None, since: float | None = None) -> list[dict]:
        return self._event_list("squawk", days, limit, offset, search, filter, start, end, since)

    def query_acas_events(self, days: int, limit: int, offset: int = 0,
                          search: str = "", filter: str = "", *, start: float | None = None,
                          end: float | None = None, since: float | None = None) -> list[dict]:
        return self._event_list("acas", days, limit, offset, search, filter, start, end, since)

    def query_event_summary(self, days: int) -> dict:
        cutoff = int(time.time()) - days * 86400
        with self._connect() as conn:
            counts = dict.fromkeys(("7500", "7600", "7700"), 0)
            counts.update(conn.execute(f"""
                SELECT squawk, count(*) FROM squawk_events WHERE ts >= ? AND {_CONFIRMED_EVENT}
                GROUP BY squawk
            """, (cutoff,)))
            total, corrective = conn.execute(f"""
                SELECT count(*), coalesce(sum(ra_corrective),0)
                FROM acas_events WHERE ts >= ? AND {_CONFIRMED_EVENT}
            """, (cutoff,)).fetchone()
        return {"squawks": counts, "acas": {"total": total, "corrective": corrective, "preventive": total - corrective}}

    def query_acas_stats(self, days: int) -> dict:
        cutoff = int((datetime.now(timezone.utc) - timedelta(days=days)).timestamp())
        with self._connect() as conn:
            totals = conn.execute("""
                SELECT COUNT(*) AS total,
                       SUM(ra_corrective) AS corrective
                FROM acas_events WHERE ts >= ? AND status NOT IN ('pending','unconfirmed')
            """, (cutoff,)).fetchone()

            by_sense = conn.execute("""
                SELECT ra_sense, COUNT(*) AS cnt
                FROM acas_events WHERE ts >= ? AND status NOT IN ('pending','unconfirmed')
                GROUP BY ra_sense ORDER BY cnt DESC
            """, (cutoff,)).fetchall()

            by_country = conn.execute("""
                SELECT r.country, COUNT(*) AS cnt
                FROM acas_events e
                LEFT JOIN aircraft_registry r ON e.icao = r.icao
                WHERE e.ts >= ? AND e.status NOT IN ('pending','unconfirmed') AND r.country IS NOT NULL
                GROUP BY r.country ORDER BY cnt DESC LIMIT 10
            """, (cutoff,)).fetchall()

            by_type = conn.execute("""
                SELECT r.type_code, COUNT(*) AS cnt
                FROM acas_events e
                LEFT JOIN aircraft_registry r ON e.icao = r.icao
                WHERE e.ts >= ? AND e.status NOT IN ('pending','unconfirmed') AND r.type_code IS NOT NULL
                GROUP BY r.type_code ORDER BY cnt DESC LIMIT 10
            """, (cutoff,)).fetchall()

            by_operator = conn.execute("""
                SELECT r.operator, COUNT(*) AS cnt
                FROM acas_events e
                LEFT JOIN aircraft_registry r ON e.icao = r.icao
                WHERE e.ts >= ? AND e.status NOT IN ('pending','unconfirmed') AND r.operator IS NOT NULL
                GROUP BY r.operator ORDER BY cnt DESC LIMIT 10
            """, (cutoff,)).fetchall()

        total    = totals["total"]    or 0
        correct  = totals["corrective"] or 0
        return {
            "total":       total,
            "corrective":  correct,
            "preventive":  total - correct,
            "by_sense":    [{"ra_sense": r["ra_sense"],  "count": r["cnt"]} for r in by_sense],
            "by_country":  [{"country":  r["country"],   "count": r["cnt"]} for r in by_country],
            "by_type":     [{"type_code": r["type_code"], "count": r["cnt"]} for r in by_type],
            "by_operator": [{"operator": r["operator"],  "count": r["cnt"]} for r in by_operator],
        }

    def query_acas_timeline(self, days: int) -> list[dict]:
        cutoff = int((datetime.now(timezone.utc) - timedelta(days=days)).timestamp())
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT date(ts, 'unixepoch') AS day,
                       COUNT(*) AS total,
                       SUM(ra_corrective) AS corrective
                FROM acas_events
                WHERE ts >= ? AND status NOT IN ('pending','unconfirmed')
                GROUP BY day
                ORDER BY day
            """, (cutoff,)).fetchall()
        return [
            {
                "day":        r["day"],
                "total":      r["total"],
                "corrective": r["corrective"] or 0,
                "preventive": r["total"] - (r["corrective"] or 0),
            }
            for r in rows
        ]

    def query_acas_context(self, event_id: int) -> dict:
        return self._event_context("acas", event_id)

    def query_squawk_context(self, event_id: int) -> dict:
        return self._event_context("squawk", event_id)

    def _event_context(self, kind: str, event_id: int) -> dict:
        with self._connect() as conn:
            ev = conn.execute(
                f"SELECT * FROM {kind}_events WHERE id = ?", (event_id,)
            ).fetchone()
            if not ev:
                return {}
            ev = _event_record(kind, ev)
            points = conn.execute("""
                SELECT ts, icao, altitude, lat, lon FROM event_track_points
                WHERE event_key = ? ORDER BY ts
            """, (ev["event_key"],)).fetchall()
            if points:
                return {"event": ev, "tracks": [dict(row) for row in points]}
            icaos = [ev["icao"]]
            if ev.get("threat_icao"):
                icaos.append(ev["threat_icao"])
            window_lo = ev["ts"] - 120
            window_hi = (ev["ts_last"] or ev["ts"]) + 120
            placeholders = ",".join("?" * len(icaos))
            track_rows = conn.execute(f"""
                SELECT ts, icao, altitude
                FROM coverage_samples
                WHERE icao IN ({placeholders})
                  AND ts BETWEEN ? AND ?
                ORDER BY ts
            """, (*icaos, window_lo, window_hi)).fetchall()

        return {
            "event":  ev,
            "tracks": [dict(r) for r in track_rows],
        }

    def query_acas_for_icao(self, icao: str, limit: int) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT e.*,
                       t.registration AS threat_reg,
                       t.type_code    AS threat_type_code,
                       t.operator     AS threat_operator
                FROM acas_events e
                LEFT JOIN aircraft_registry t ON e.threat_icao = t.icao
                WHERE (e.icao = ? OR e.threat_icao = ?) AND e.status NOT IN ('pending','unconfirmed')
                ORDER BY e.ts DESC
                LIMIT ?
            """, (icao, icao, limit)).fetchall()
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # History queries (called via asyncio.to_thread from history.py)
    # ------------------------------------------------------------------

    def _aircraft_heatmap(
        self, days: int, bucket_mins: int, minute_value: str, params: tuple = (),
    ) -> list[dict]:
        """Average over completed observations, excluding minutes with no stats.

        Filtered counts are sparse. Look up each observed minute using the
        (ts, type_code/operator) key and count absent matches as zero.
        """
        now = datetime.now(timezone.utc)
        start = now.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=days - 1)
        with self._connect() as conn:
            rows = conn.execute(f"""
                SELECT date(m.ts, 'unixepoch') AS day,
                       (m.ts % 86400) / ? AS bucket,
                       AVG(COALESCE({minute_value}, 0)) AS value,
                       COUNT(*) AS observed_minutes
                FROM minute_stats m
                WHERE m.ts >= ? AND m.ts <= ?
                GROUP BY day, bucket
                ORDER BY day, bucket
            """, (bucket_mins * 60, *params, int(start.timestamp()), int(now.timestamp()))).fetchall()
        return [{**dict(row), "value": round(row["value"], 2)} for row in rows]

    def query_live_rates(self, end_minute: int, minutes: int) -> list[dict]:
        """Completed all-feed minutes and the same UTC interval one day earlier."""
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT ts / 60 AS minute, msg_min AS min, msg_max AS max,
                       msg_mean AS mean, ac_total, ac_military
                FROM minute_stats
                WHERE (ts >= :start AND ts < :end)
                   OR (ts >= :start - 86400 AND ts < :end - 86400)
                ORDER BY ts
            """, {"start": (end_minute - minutes) * 60, "end": end_minute * 60}).fetchall()
        return [dict(row) for row in rows]

    def query_traffic_profile(self, day_start: int) -> list[dict]:
        """Quarter-hour totals for a UTC day and four prior weeks, excluding gaps."""
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT (ts / 900) * 900 AS start, COUNT(*) AS minutes,
                       SUM(ac_total) AS aircraft, MAX(ac_total) AS peak,
                       SUM(ac_military) AS military, SUM(msg_mean) AS rate_sum
                FROM minute_stats
                WHERE ts >= ? AND ts < ?
                GROUP BY start ORDER BY start
            """, (day_start - 28 * 86400, day_start + 86400)).fetchall()
        return [dict(row) for row in rows]

    def query_heatmap(self, col: str, days: int, bucket_mins: int = 15) -> list[dict]:
        return self._aircraft_heatmap(days, bucket_mins, col)

    def query_heatmap_type(self, type_code: str, days: int, bucket_mins: int = 15) -> list[dict]:
        return self.query_heatmap_group([type_code], days=days, bucket_mins=bucket_mins)

    def query_heatmap_operator(self, operator: str, days: int, bucket_mins: int = 15) -> list[dict]:
        return self._aircraft_heatmap(
            days, bucket_mins,
            "(SELECT count FROM minute_operator_counts WHERE ts = m.ts AND operator = ?)",
            (operator,),
        )

    def query_calendar(self, col: str, months: int) -> list[dict]:
        cutoff = _calendar_cutoff(months)
        with self._connect() as conn:
            rows = conn.execute(f"""
                SELECT date, {col} AS value
                FROM day_stats
                WHERE date >= ?
                ORDER BY date
            """, (cutoff,)).fetchall()
        return [{"date": r["date"], "value": r["value"] or 0} for r in rows]

    def query_trend(self, days: int) -> list[dict]:
        today = datetime.now(timezone.utc).date()
        cutoff = (today - timedelta(days=days - 1)).isoformat()
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT
                    das.date,
                    COUNT(DISTINCT das.icao)                                                    AS total,
                    COUNT(DISTINCT CASE WHEN COALESCE(ar.military, 0) = 0 THEN das.icao END)   AS civil,
                    COUNT(DISTINCT CASE WHEN ar.military = 1               THEN das.icao END)   AS military,
                    COUNT(DISTINCT CASE WHEN das.mlat = 1                  THEN das.icao END)   AS mlat
                FROM daily_aircraft_seen das
                LEFT JOIN aircraft_registry ar ON ar.icao = das.icao
                WHERE das.date BETWEEN ? AND ?
                GROUP BY das.date
                ORDER BY das.date
            """, (cutoff, today.isoformat())).fetchall()
        return [{"date": r["date"], "total": r["total"],
                 "civil": r["civil"], "military": r["military"], "mlat": r["mlat"]}
                for r in rows]

    def heatmap_options(self) -> dict:
        """``query_heatmap_options``, from memory. Lists over an hour old are still returned at
        once while one thread reads new ones."""
        cached = self._heatmap_options
        if cached is None:
            with self._heatmap_options_lock:  # callers arriving together share one read
                if self._heatmap_options is None:
                    self._heatmap_options = time.monotonic(), self.query_heatmap_options()
                return self._heatmap_options[1]
        if time.monotonic() - cached[0] > _HEATMAP_OPTIONS_MAX_AGE_S and self._heatmap_options_lock.acquire(blocking=False):
            threading.Thread(target=self._refresh_heatmap_options, name="heatmap-options", daemon=True).start()
        return cached[1]

    def _refresh_heatmap_options(self) -> None:
        """Runs in its own thread and releases the lock its caller took."""
        try:
            self._heatmap_options = time.monotonic(), self.query_heatmap_options()
        except Exception:
            log.exception("DB: could not refresh the heatmap filter lists; keeping the old ones")
        finally:
            self._heatmap_options_lock.release()
            conn = getattr(self._local, "conn", None)
            if conn is not None:
                conn.close()

    def query_heatmap_options(self) -> dict:
        """Return distinct type codes and operators seen, ordered by frequency."""
        def most_seen(conn, table: str, column: str) -> list[str]:
            first, last = (conn.execute(f"SELECT {end}(ts) FROM {table}").fetchone()[0] for end in ("MIN", "MAX"))
            total: Counter[str] = Counter()
            # SQLite sorts what it groups in memory: a day at a time, not months at once.
            for day in range(first, last + 1, 86400) if first is not None else ():
                total.update(dict(tuple(row) for row in conn.execute(f"""
                    SELECT {column}, SUM(count) FROM {table} WHERE ts >= ? AND ts < ? GROUP BY {column}
                """, (day, day + 86400))))
            return sorted(total, key=lambda name: (-total[name], name))[:200]

        with self._connect() as conn:
            return {"types":     most_seen(conn, "minute_type_counts", "type_code"),
                    "operators": most_seen(conn, "minute_operator_counts", "operator")}

    # ------------------------------------------------------------------
    # Receiver stats queries
    # ------------------------------------------------------------------

    def query_receiver_scatter(self, days: int) -> list[dict]:
        """Per-minute (ac_total, msg_mean, signal_avg) for scatter plot."""
        cutoff = int((datetime.now(timezone.utc) - timedelta(days=days)).timestamp())
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT ts, ac_total, msg_mean, signal_avg
                FROM minute_stats
                WHERE ts >= ? AND signal_avg IS NOT NULL
                ORDER BY ts
            """, (cutoff,)).fetchall()
        return [{"ts": r["ts"], "ac": r["ac_total"],
                 "msgs": round(r["msg_mean"] * 60),
                 "signal": _raw_signal_to_dbfs(r["signal_avg"])} for r in rows]

    def query_signal_percentiles(self, days: int) -> list[dict]:
        """Hourly signal strength percentiles (10th/50th/90th) over the last N days.

        Beast/raw signal bytes are stored as amplitudes (0=weakest, 255=strongest).
        Convert via the readsb formula and report:
          strong → upper tail, near 0 dBFS
          weak   → lower tail, more negative dBFS
        """
        cutoff = int((datetime.now(timezone.utc) - timedelta(days=days)).timestamp())
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT (ts / 3600) * 3600 AS hour, signal_avg
                FROM minute_stats
                WHERE ts >= ? AND signal_avg IS NOT NULL
                ORDER BY hour, signal_avg
            """, (cutoff,)).fetchall()

        by_hour: dict = defaultdict(list)
        for r in rows:
            by_hour[r["hour"]].append(r["signal_avg"])

        def to_dbfs(raw):
            return _raw_signal_to_dbfs(raw)

        def percentile(vals, p):
            idx = max(0, min(len(vals) - 1, int(p / 100 * len(vals))))
            return to_dbfs(vals[idx])

        result = []
        for hour in sorted(by_hour.keys()):
            vals = by_hour[hour]  # sorted ascending: small raw = weak signal
            result.append({
                "ts":     hour,
                "strong": percentile(vals, 90),  # upper tail of raw amplitudes
                "median": percentile(vals, 50),
                "weak":   percentile(vals, 10),  # lower tail of raw amplitudes
            })
        return result

    def query_df_breakdown(self, days: int) -> list[dict]:
        """Daily DF type message counts over the last N days."""
        cutoff = _day_bounds((utc_today() - timedelta(days=days)).isoformat())[0]
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT date(ts, 'unixepoch') AS day, df, SUM(count) AS total
                FROM minute_df_counts
                WHERE ts >= ?
                GROUP BY day, df
                ORDER BY day, df
            """, (cutoff,)).fetchall()
        # Pivot into {day: {df: count}} then flatten to list
        by_day: dict[str, dict] = {}
        for r in rows:
            by_day.setdefault(r["day"], {})[str(r["df"])] = r["total"]
        return [{"date": d, "counts": counts} for d, counts in sorted(by_day.items())]

    def query_heatmap_group(
        self,
        type_codes: list[str] | None = None,
        category_prefix: str | None = None,
        days: int = 30,
        bucket_mins: int = 15,
    ) -> list[dict]:
        """Sum matching types within each minute before taking the bucket mean."""
        if category_prefix:
            codes = "SELECT type_code FROM aircraft_registry WHERE type_category LIKE ?"
            params = (category_prefix + '%',)
        elif type_codes:
            codes = ','.join('?' for _ in type_codes)
            params = tuple(type_codes)
        else:
            return []
        return self._aircraft_heatmap(
            days, bucket_mins,
            f"(SELECT SUM(count) FROM minute_type_counts WHERE ts = m.ts AND type_code IN ({codes}))",
            params,
        )

    def query_heatmap_df(self, df: int | None, days: int, bucket_mins: int = 60) -> list[dict]:
        """Hourly/15-min heatmap of message count. df=None sums all DF types."""
        cutoff = int((datetime.now(timezone.utc) - timedelta(days=days)).timestamp())
        bucket_secs = bucket_mins * 60
        with self._connect() as conn:
            if df is None:
                # Use minute_stats.msg_mean * 60 for the total so this view works
                # in both Beast mode (where minute_df_counts is populated) and
                # readsb mode (where only minute_stats has message count data).
                rows = conn.execute(f"""
                    SELECT date(ts, 'unixepoch')        AS day,
                           (ts % 86400) / {bucket_secs} AS bucket,
                           CAST(SUM(msg_mean * 60) AS INTEGER) AS value
                    FROM minute_stats
                    WHERE ts >= ?
                    GROUP BY day, bucket
                    ORDER BY day, bucket
                """, (cutoff,)).fetchall()
            else:
                rows = conn.execute(f"""
                    SELECT date(ts, 'unixepoch')      AS day,
                           (ts % 86400) / {bucket_secs} AS bucket,
                           SUM(count)                 AS value
                    FROM minute_df_counts
                    WHERE ts >= ? AND df = ?
                    GROUP BY day, bucket
                    ORDER BY day, bucket
                """, (cutoff, df)).fetchall()
        return [{"day": r["day"], "bucket": r["bucket"], "value": r["value"] or 0}
                for r in rows]

    def query_today_icaos(self, today: str) -> dict:
        """Return sets of all and military ICAOs seen today (for restart persistence)."""
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT das.icao, COALESCE(ar.military, 0) AS military
                FROM daily_aircraft_seen das
                LEFT JOIN aircraft_registry ar ON das.icao = ar.icao
                WHERE das.date = ?
            """, (today,)).fetchall()
        all_icaos = {r["icao"] for r in rows}
        mil_icaos = {r["icao"] for r in rows if r["military"]}
        return {"all": all_icaos, "military": mil_icaos}

    def query_new_aircraft_per_day(self, months: int) -> list[dict]:
        """Count of aircraft first seen on each day."""
        cutoff = _calendar_cutoff(months)
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT date(first_seen, 'unixepoch') AS date, COUNT(*) AS value
                FROM aircraft_registry
                WHERE date(first_seen, 'unixepoch') >= ?
                GROUP BY date
                ORDER BY date
            """, (cutoff,)).fetchall()
        return [{"date": r["date"], "value": r["value"]} for r in rows]

    def _daily_matching_aircraft(
        self, months: int, condition: str, params: tuple = (),
    ) -> list[dict]:
        """Keep zero matches on observed dates, leaving unrecorded days absent.

        Each (date, icao) occurs once and the registry has a single row per ICAO.
        """
        cutoff = _calendar_cutoff(months)
        with self._connect() as conn:
            rows = conn.execute(f"""
                SELECT das.date, COUNT(CASE WHEN {condition} THEN 1 END) AS value
                FROM daily_aircraft_seen das
                JOIN aircraft_registry ar ON das.icao = ar.icao
                WHERE das.date >= ?
                GROUP BY das.date
                ORDER BY das.date
            """, (*params, cutoff)).fetchall()
        return [dict(row) for row in rows]

    def query_military_aircraft_per_day(self, months: int) -> list[dict]:
        return self._daily_matching_aircraft(months, "ar.military = 1")

    def query_notable_sightings_per_day(self, months: int) -> list[dict]:
        return self._daily_matching_aircraft(
            months, "ar.foreign_military OR ar.interesting OR ar.rare OR ar.first_seen_flag",
        )

    def query_receiver_baseline(self) -> list[dict]:
        """30-day rolling baseline: average ac_total and msg_mean by hour-of-day (0–23)."""
        cutoff = int((datetime.now(timezone.utc) - timedelta(days=30)).timestamp())
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT (ts % 86400) / 3600 AS hour_of_day,
                       AVG(ac_total)       AS ac_avg,
                       AVG(msg_mean)       AS msg_avg,
                       AVG(signal_avg)     AS sig_avg,
                       AVG(ac_mlat)        AS mlat_avg
                FROM minute_stats
                WHERE ts >= ?
                GROUP BY hour_of_day
                ORDER BY hour_of_day
            """, (cutoff,)).fetchall()
        return [{"hour": r["hour_of_day"],
                 "ac_avg":   round(r["ac_avg"] or 0, 1),
                 "msg_avg":  round(r["msg_avg"] or 0, 1),
                 "sig_avg":  round(r["sig_avg"] or 0, 1) if r["sig_avg"] else None,
                 "mlat_avg": round(r["mlat_avg"] or 0, 1)}
                for r in rows]

    def get_aircraft(self, icao: str) -> dict | None:
        # Use the same current flags as Fleet and Sightings while preserving
        # the extra registry fields consumed by the detail and debug routes.
        with self._connect() as conn:
            row = conn.execute(self._CLASSIFIED_AIRCRAFT + """
                SELECT c.*, COALESCE(c.military_origin = 'foreign', 0) AS foreign_military,
                       r.lat, r.lon
                FROM aircraft_registry r JOIN classified c ON c.icao = r.icao
                WHERE r.icao = :icao
            """, {**self._classification_params(), "icao": icao}).fetchone()
        return dict(row) if row else None

    def recalculate_type_rarity(self) -> None:
        """Bulk-update the `rare` and `first_seen_flag` flags for all aircraft.
        rare=1 when the type has fewer than RARE_THRESHOLD distinct aircraft in the registry.
        first_seen_flag=1 when sighting_count=1 (unique sighting — never seen more than once).
        Called from write_minute() so it runs every minute — the CTE keeps it fast."""
        with self._connect() as conn:
            conn.execute("""
                WITH type_counts AS (
                    SELECT type_code, COUNT(*) AS tc
                    FROM aircraft_registry
                    WHERE type_code IS NOT NULL AND type_code != ''
                    GROUP BY type_code
                )
                UPDATE aircraft_registry
                SET rare = CASE
                    WHEN type_code IS NULL OR type_code = '' THEN 0
                    WHEN (SELECT tc FROM type_counts WHERE type_code = aircraft_registry.type_code) < ?
                         THEN 1
                    ELSE 0
                END,
                first_seen_flag = CASE WHEN sighting_count = 1 THEN 1 ELSE 0 END
            """, (config.RARE_THRESHOLD,))

    # ------------------------------------------------------------------
    # Fleet queries
    # ------------------------------------------------------------------

    # Compute classification from the same registry snapshot as the results. The
    # persisted rare/first_seen_flag columns are refreshed only every few hours.
    _CLASSIFIED_AIRCRAFT = """
        WITH type_counts AS (
            SELECT type_code, COUNT(*) AS tc FROM aircraft_registry
            WHERE type_code IS NOT NULL AND type_code != '' GROUP BY type_code
        ), classified AS (
            SELECT r.icao, r.registration, r.type_code, r.type_category, r.military,
                   TRIM(r.country) AS country, TRIM(r.operator) AS operator,
                   r.manufacturer, r.year, r.interesting,
                   r.first_seen, r.last_seen, r.sighting_count,
                   r.sighting_count = 1 AS first_seen_flag,
                   tc.tc AS type_count, 1.0 / tc.tc AS type_rarity,
                   COALESCE(tc.tc < :threshold, 0) AS rare,
                   CASE
                     WHEN NOT r.military THEN NULL
                     WHEN :home = '' OR COALESCE(TRIM(r.country), '') = '' THEN 'unknown'
                     WHEN LOWER(TRIM(r.country)) = :home THEN 'home'
                     ELSE 'foreign'
                   END AS military_origin
            FROM aircraft_registry r LEFT JOIN type_counts tc ON r.type_code = tc.type_code
        )
    """

    @staticmethod
    def _classification_params() -> dict:
        return {"threshold": config.RARE_THRESHOLD, "home": (config.HOME_COUNTRY or "").strip().lower()}

    def query_fleet_summary(self, since_ts: int | None = None) -> dict:
        # Older distinct-aircraft totals cannot be recovered from last_seen.
        # Compare completed visit records for both windows instead.
        params = {**self._classification_params(), "since": since_ts or 0}
        with self._connect() as conn:
            summary = dict(conn.execute(self._CLASSIFIED_AIRCRAFT + """
                SELECT COUNT(*) AS total,
                       COUNT(NULLIF(TRIM(registration), '')) AS with_registration,
                       COUNT(*) FILTER (WHERE military) AS military,
                       COUNT(*) FILTER (WHERE military_origin = 'foreign') AS foreign_military,
                       COUNT(*) FILTER (WHERE interesting) AS interesting,
                       COUNT(*) FILTER (WHERE rare) AS rare,
                       COUNT(*) FILTER (WHERE first_seen_flag) AS first_seen,
                       COUNT(*) FILTER (WHERE first_seen >= :since) AS new_aircraft
                FROM classified WHERE last_seen >= :since
            """, params).fetchone())
            visits = """
                SELECT COUNT(*) AS visits, COUNT(DISTINCT v.icao) AS visited_aircraft
                FROM visits v JOIN aircraft_registry r ON r.icao = v.icao
                WHERE v.start_ts >= ?
            """
            if not params["home"]:
                summary["foreign_military"] = None  # not known, rather than none
            summary.update(conn.execute(visits, (since_ts or 0,)).fetchone())
            summary["previous"] = None
            if since_ts is not None:
                previous_start = since_ts - (int(time.time()) - since_ts)
                summary["previous"] = dict(conn.execute(
                    visits + " AND v.start_ts < ?", (previous_start, since_ts)
                ).fetchone())
        return summary

    def get_all_type_manufacturer_overrides(self) -> dict[str, str]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT type_code, manufacturer FROM type_manufacturer_overrides"
            ).fetchall()
        return {r["type_code"]: r["manufacturer"] for r in rows}

    def set_type_manufacturer_override(self, type_code: str, manufacturer: str) -> None:
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO type_manufacturer_overrides (type_code, manufacturer) VALUES (?, ?)"
                " ON CONFLICT(type_code) DO UPDATE SET manufacturer = excluded.manufacturer",
                (type_code.upper(), manufacturer.strip()),
            )

    def get_type_code_stats(self, type_code: str) -> tuple[int, str | None]:
        """Return (airframe_count, most_common_db_manufacturer) for a type code."""
        with self._connect() as conn:
            row = conn.execute(
                """SELECT COUNT(*) AS n,
                          (SELECT manufacturer FROM aircraft_registry
                           WHERE type_code = ? AND manufacturer IS NOT NULL AND manufacturer != ''
                           GROUP BY manufacturer ORDER BY COUNT(*) DESC LIMIT 1) AS manufacturer
                   FROM aircraft_registry WHERE type_code = ?""",
                (type_code, type_code),
            ).fetchone()
        if row:
            return row["n"], row["manufacturer"]
        return 0, None

    def delete_type_manufacturer_override(self, type_code: str) -> bool:
        with self._connect() as conn:
            cur = conn.execute(
                "DELETE FROM type_manufacturer_overrides WHERE type_code = ?",
                (type_code.upper(),),
            )
        return cur.rowcount > 0

    def query_fleet_types(self, limit: int = 20, military: int | None = None,
                          since_ts: int | None = None) -> list[dict]:
        mil_clause = "" if military is None else f"AND military = {int(military)}"
        params: list = []
        since_clause = ""
        if since_ts is not None:
            since_clause = "AND last_seen >= ?"
            params.append(since_ts)
        params.append(limit)
        with self._connect() as conn:
            rows = conn.execute(f"""
                SELECT type_code, COUNT(*) AS count
                FROM aircraft_registry
                WHERE type_code IS NOT NULL AND type_code != '' {mil_clause} {since_clause}
                GROUP BY type_code
                ORDER BY count DESC
                LIMIT ?
            """, params).fetchall()
        return [{"type_code": r["type_code"], "count": r["count"]} for r in rows]

    _MILITARY_OPERATOR = """
        COALESCE(NULLIF(TRIM(operator), ''),
                 CASE WHEN TRIM(country) != '' THEN TRIM(country) || ' (unidentified)'
                      ELSE 'Unknown military' END)
    """

    def query_fleet_operators(self, limit: int = 20, since_ts: int | None = None,
                              military: int | None = None) -> list[dict]:
        # Military-only charts include unidentified operators grouped by country.
        label = self._MILITARY_OPERATOR if military == 1 else "NULLIF(TRIM(operator), '')"
        with self._connect() as conn:
            rows = conn.execute(f"""
                SELECT {label} AS operator, COUNT(*) AS count, SUM(military) AS military_count
                FROM aircraft_registry
                WHERE (:military IS NULL OR military = :military)
                  AND (:since IS NULL OR last_seen >= :since)
                  AND {label} IS NOT NULL
                GROUP BY 1
                ORDER BY count DESC, 1
                LIMIT :limit
            """, {"military": military, "since": since_ts, "limit": limit}).fetchall()
        return [dict(row) for row in rows]

    def query_fleet_countries(self, limit: int = 25, military: int | None = None,
                              since_ts: int | None = None) -> list[dict]:
        mil_clause = "" if military is None else f"AND military = {int(military)}"
        params: list = []
        since_clause = ""
        if since_ts is not None:
            since_clause = "AND last_seen >= ?"
            params.append(since_ts)
        params.append(limit)
        with self._connect() as conn:
            rows = conn.execute(f"""
                SELECT TRIM(country) AS country, COUNT(*) AS count, SUM(military) AS military_count
                FROM aircraft_registry
                WHERE TRIM(country) != '' {mil_clause} {since_clause}
                GROUP BY 1
                ORDER BY count DESC, 1
                LIMIT ?
            """, params).fetchall()
        return [{"country": r["country"], "count": r["count"],
                 "military_count": r["military_count"] or 0} for r in rows]

    def query_fleet_categories(self, military: int | None = None,
                               since_ts: int | None = None) -> list[dict]:
        mil_clause = "" if military is None else f"AND military = {int(military)}"
        params: list = []
        since_clause = ""
        if since_ts is not None:
            since_clause = "AND last_seen >= ?"
            params.append(since_ts)
        with self._connect() as conn:
            rows = conn.execute(f"""
                SELECT type_category, COUNT(*) AS count
                FROM aircraft_registry
                WHERE type_category IS NOT NULL AND type_category != '' {mil_clause} {since_clause}
                GROUP BY type_category
                ORDER BY count DESC
            """, params).fetchall()
        return [{"type_category": r["type_category"], "count": r["count"]} for r in rows]

    def query_fleet_ages(self, since_ts: int | None = None) -> list[dict]:
        params: list = []
        since_clause = ""
        if since_ts is not None:
            since_clause = "AND last_seen >= ?"
            params.append(since_ts)
        with self._connect() as conn:
            rows = conn.execute(f"""
                SELECT year, COUNT(*) AS count
                FROM aircraft_registry
                WHERE year IS NOT NULL AND year != ''
                  AND CAST(year AS INTEGER) BETWEEN 1940 AND 2030
                  {since_clause}
                GROUP BY year
                ORDER BY year
            """, params).fetchall()
        return [{"year": r["year"], "count": r["count"]} for r in rows]

    def query_fleet_top_routes(self, limit: int = 20,
                               since_ts: int | None = None) -> list[dict]:
        params: list = []
        since_clause = ""
        if since_ts is not None:
            since_clause = "AND start_ts >= ?"
            params.append(since_ts)
        params.append(limit)
        with self._connect() as conn:
            rows = conn.execute(f"""
                SELECT origin_icao, dest_icao, COUNT(*) AS count
                FROM visits
                WHERE origin_icao IS NOT NULL AND origin_icao != ''
                  AND dest_icao IS NOT NULL AND dest_icao != ''
                  {since_clause}
                GROUP BY origin_icao, dest_icao
                ORDER BY count DESC
                LIMIT ?
            """, params).fetchall()
        return [{"origin": r["origin_icao"], "dest": r["dest_icao"],
                 "count": r["count"]} for r in rows]

    def query_fleet_top_airports(self, limit: int = 20,
                                  since_ts: int | None = None,
                                  direction: str = "origin") -> list[dict]:
        col = "origin_icao" if direction == "origin" else "dest_icao"
        params: list = []
        since_clause = ""
        if since_ts is not None:
            since_clause = "AND start_ts >= ?"
            params.append(since_ts)
        params.append(limit)
        with self._connect() as conn:
            rows = conn.execute(f"""
                SELECT {col} AS airport, COUNT(*) AS count
                FROM visits
                WHERE {col} IS NOT NULL AND {col} != ''
                  {since_clause}
                GROUP BY {col}
                ORDER BY count DESC
                LIMIT ?
            """, params).fetchall()
        return [{"airport": r["airport"], "count": r["count"]} for r in rows]

    def query_fleet_all_type_codes(
        self,
        since_ts: int | None = None,
        military: int | None = None,
        search: str | None = None,
    ) -> list[dict]:
        """Return per-type_code aggregates without grouping; used for Python-side manufacturer grouping."""
        mil_clause = "" if military is None else f"AND ar.military = {int(military)}"
        params: list = []
        since_clause = ""
        if since_ts is not None:
            since_clause = "AND ar.last_seen >= ?"
            params.append(since_ts)
        visit_since_clause = ""
        visit_params: list = []
        if since_ts is not None:
            visit_since_clause = "WHERE start_ts >= ?"
            visit_params.append(since_ts)
        search_clause = ""
        if search:
            # Match whole types so expansion and the parent count always agree.
            search_clause = "HAVING ar.type_code LIKE ? OR MAX(ar.manufacturer LIKE ?) = 1"
            like = f"%{search}%"
            params.extend([like, like])

        with self._connect() as conn:
            rows = conn.execute(f"""
                SELECT
                    ar.type_code,
                    MAX(NULLIF(ar.manufacturer, '')) AS manufacturer,
                    COUNT(DISTINCT ar.icao)          AS airframes,
                    COALESCE(SUM(vc.flights), 0)     AS flights,
                    MAX(ar.last_seen)                AS last_seen
                FROM aircraft_registry ar
                LEFT JOIN (
                    SELECT icao, COUNT(*) AS flights FROM visits {visit_since_clause} GROUP BY icao
                ) vc ON vc.icao = ar.icao
                WHERE ar.type_code IS NOT NULL AND ar.type_code != ''
                  {mil_clause} {since_clause}
                GROUP BY ar.type_code {search_clause}
            """, visit_params + params).fetchall()

        return [
            {
                "type_code":    r["type_code"],
                "manufacturer": r["manufacturer"],
                "airframes":    r["airframes"],
                "flights":      r["flights"],
                "last_seen":    r["last_seen"],
            }
            for r in rows
        ]

    # Valid sort columns for fleet types table (whitelist — no user data in SQL)
    _FLEET_TYPES_SORT_MAP = {
        "type_code":  "group_key",
        "airframes":  "airframes",
        "flights":    "flights",
        "last_seen":  "last_seen",
    }

    def query_fleet_types_table(
        self,
        limit: int = 50,
        offset: int = 0,
        since_ts: int | None = None,
        military: int | None = None,
        search: str | None = None,
        sort_col: str = "airframes",
        sort_dir: str = "desc",
        group_by: str | None = None,
    ) -> tuple[list[dict], int]:
        sort_expr = self._FLEET_TYPES_SORT_MAP.get(sort_col, "airframes")
        direction = "ASC" if sort_dir == "asc" else "DESC"

        mil_clause = "" if military is None else f"AND ar.military = {int(military)}"
        params: list = []
        since_clause = ""
        if since_ts is not None:
            since_clause = "AND ar.last_seen >= ?"
            params.append(since_ts)
        # Visit subquery also filters by since if provided
        visit_since_clause = ""
        visit_params: list = []
        if since_ts is not None:
            visit_since_clause = "WHERE start_ts >= ?"
            visit_params.append(since_ts)
        search_clause = ""
        if search:
            # Match whole types so expansion and the parent count always agree.
            search_clause = "HAVING ar.type_code LIKE ? OR MAX(ar.manufacturer LIKE ?) = 1"
            like = f"%{search}%"
            params.extend([like, like])

        if group_by == "manufacturer":
            group_expr = "COALESCE(NULLIF(ar.manufacturer, ''), ar.type_code)"
            select_extra = f"GROUP_CONCAT(DISTINCT ar.type_code) AS type_codes, {group_expr} AS group_key"
        else:
            group_expr = "ar.type_code"
            select_extra = "ar.type_code AS type_codes, ar.type_code AS group_key"

        base_sql = f"""
            FROM aircraft_registry ar
            LEFT JOIN (
                SELECT icao, COUNT(*) AS flights FROM visits {visit_since_clause} GROUP BY icao
            ) vc ON vc.icao = ar.icao
            WHERE ar.type_code IS NOT NULL AND ar.type_code != ''
              {mil_clause} {since_clause}
            GROUP BY {group_expr} {search_clause}
        """

        count_params = visit_params + params
        with self._connect() as conn:
            total = conn.execute(
                f"SELECT COUNT(*) FROM (SELECT {group_expr} AS gk {base_sql})", count_params
            ).fetchone()[0]

            rows = conn.execute(f"""
                SELECT
                    {select_extra},
                    COUNT(DISTINCT ar.icao)         AS airframes,
                    COALESCE(SUM(vc.flights), 0)    AS flights,
                    MAX(ar.last_seen)               AS last_seen,
                    ar.manufacturer                 AS sample_manufacturer
                {base_sql}
                ORDER BY {sort_expr} {direction}, group_key ASC
                LIMIT ? OFFSET ?
            """, visit_params + params + [limit, offset]).fetchall()

        items = []
        for r in rows:
            items.append({
                "group_key":          r["group_key"],
                "type_codes":         r["type_codes"] or "",
                "airframes":          r["airframes"],
                "flights":            r["flights"],
                "last_seen":          r["last_seen"],
                "sample_manufacturer": r["sample_manufacturer"],
            })
        return items, total

    def query_fleet_type_airframes(
        self,
        type_codes: list[str],
        since_ts: int | None = None,
        military: int | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict]:
        if not type_codes:
            return []
        placeholders = ",".join("?" * len(type_codes))
        mil_clause = "" if military is None else f"AND ar.military = {int(military)}"
        cutoff = [] if since_ts is None else [since_ts]
        visit_since_clause = "AND start_ts >= ?" if cutoff else ""
        since_clause = "AND ar.last_seen >= ?" if cutoff else ""
        # The three SELECT subqueries precede the type list and registry cutoff.
        params = cutoff * 3 + list(type_codes) + cutoff + [limit, offset]

        with self._connect() as conn:
            rows = conn.execute(f"""
                SELECT
                    ar.icao, ar.registration, ar.operator, ar.country, ar.year,
                    ar.military, ar.sighting_count, ar.last_seen, ar.type_code,
                    (SELECT COUNT(*) FROM visits v WHERE v.icao = ar.icao {visit_since_clause}) AS visit_count,
                    (SELECT MAX(v.max_altitude) FROM visits v WHERE v.icao = ar.icao {visit_since_clause}) AS max_altitude,
                    (SELECT SUM(v.msg_count) FROM visits v WHERE v.icao = ar.icao {visit_since_clause}) AS total_messages
                FROM aircraft_registry ar
                WHERE ar.type_code IN ({placeholders})
                  {mil_clause} {since_clause}
                ORDER BY visit_count DESC, ar.icao
                LIMIT ? OFFSET ?
            """, params).fetchall()

        icaos = [r["icao"] for r in rows]
        routes_by_icao: dict[str, list[str]] = {icao: [] for icao in icaos}
        if icaos:
            route_placeholders = ",".join("?" * len(icaos))
            route_params: list = list(icaos)
            route_since_clause = ""
            if since_ts is not None:
                route_since_clause = "AND start_ts >= ?"
                route_params.append(since_ts)
            with self._connect() as conn:
                route_rows = conn.execute(f"""
                    SELECT icao, origin_icao, dest_icao, COUNT(*) AS cnt
                    FROM visits
                    WHERE icao IN ({route_placeholders})
                      AND origin_icao IS NOT NULL AND origin_icao != ''
                      AND dest_icao IS NOT NULL AND dest_icao != ''
                      {route_since_clause}
                    GROUP BY icao, origin_icao, dest_icao
                    ORDER BY icao, cnt DESC, origin_icao, dest_icao
                """, route_params).fetchall()
            for rr in route_rows:
                lst = routes_by_icao.setdefault(rr["icao"], [])
                if len(lst) < 3:
                    lst.append(f"{rr['origin_icao']} → {rr['dest_icao']} ({rr['cnt']})")

        return [
            {
                "icao":           r["icao"],
                "registration":   r["registration"],
                "operator":       r["operator"],
                "country":        r["country"],
                "year":           r["year"],
                "military":       r["military"],
                "type_code":      r["type_code"],
                "sighting_count": r["sighting_count"],
                "visit_count":    r["visit_count"] or 0,
                "last_seen":      r["last_seen"],
                "max_altitude":   r["max_altitude"],
                "total_messages": r["total_messages"] or 0,
                "top_routes":     routes_by_icao.get(r["icao"], []),
            }
            for r in rows
        ]

    _NOTABLE_SORT_MAP = {
        "icao": "ar.icao",
        "registration": "ar.registration COLLATE NOCASE",
        "type_code": "ar.type_code",
        "operator": "ar.operator COLLATE NOCASE",
        "year": "CAST(ar.year AS INTEGER)",
        "country": "ar.country COLLATE NOCASE",
        "flags": "(ar.military * 8 + ar.interesting * 4 + ar.rare * 2 + ar.first_seen_flag)",
        "first_seen": "ar.first_seen",
        "last_seen": "ar.last_seen",
        "sighting_count": "ar.sighting_count",
        "absence_seconds": "absence_seconds",
    }
    _NOTABLE_FLAGS = {
        "all": "(ar.military OR ar.interesting OR ar.rare OR ar.first_seen_flag)",
        "all_aircraft": "1",
        "foreign_military": "ar.military_origin = 'foreign'",
        "home_military": "ar.military_origin = 'home'",
        "unknown_military": "ar.military_origin = 'unknown'",
        "military": "ar.military",
        "interesting": "ar.interesting",
        "rare": "ar.rare",
        "unique_sighting": "ar.first_seen_flag",
        "first_seen_flag": "ar.first_seen_flag",
        "registered": "NULLIF(TRIM(ar.registration), '') IS NOT NULL",
        "unregistered": "NULLIF(TRIM(ar.registration), '') IS NULL",
        "watchlist": "ar.icao IN (SELECT icao FROM notify_watchlist)",
        "new": "ar.first_seen >= :since",
        "visited": "1",  # restricted to matching visits below
        "returning": "absence_seconds > 3600",
    }

    def _notable_order(self, flag: str, sort_col: str | None, sort_dir: str) -> str:
        expr = self._NOTABLE_SORT_MAP.get(sort_col)
        if expr:
            direction = "DESC" if sort_dir == "desc" else "ASC"
            return f"{expr} {direction} NULLS LAST, ar.last_seen DESC, ar.icao"
        if flag in ("all_aircraft", "unique_sighting"):
            return "ar.last_seen DESC, ar.icao"
        return "ar.type_rarity DESC, ar.last_seen DESC, ar.icao"

    def query_notable(
        self, flag: str, limit: int = 100, offset: int = 0,
        days: int | None = None, type_code: str | None = None,
        sort_col: str | None = None, sort_dir: str = "desc", *,
        search: str | None = None, military: int | None = None,
        operator: str | None = None, country: str | None = None,
        type_category: str | None = None, year: str | None = None,
        origin: str | None = None, dest: str | None = None,
    ) -> tuple[list[dict], int]:
        """One row per registry aircraft. Session and type totals cover all time."""
        params = self._classification_params()
        params["since"] = int(time.time()) - days * 86400 if days else 0
        filters = [self._NOTABLE_FLAGS[flag]]
        if flag == "all":
            # Suppress unidentified singleton decodes in the default view.
            filters.append("""(ar.registration IS NOT NULL OR ar.type_code IS NOT NULL
                              OR ar.operator IS NOT NULL OR ar.military)""")
        if flag == "visited" or origin or dest:
            visit_filters = ["start_ts >= :since"]
            if origin:
                visit_filters.append("origin_icao = :origin")
                params["origin"] = origin
            if dest:
                visit_filters.append("dest_icao = :dest")
                params["dest"] = dest
            filters.append("ar.icao IN (SELECT icao FROM visits WHERE " + " AND ".join(visit_filters) + ")")
        elif days:
            filters.append("ar.last_seen >= :since")
        if flag == "returning":
            filters.append("latest.start_ts >= :since")
        for column, value in (("type_code", type_code), ("type_category", type_category),
                              ("year", year), ("country", country), ("military", military)):
            if value is not None:
                filters.append(f"ar.{column} = :{column}")
                params[column] = value
        if operator:
            expr = self._MILITARY_OPERATOR if military == 1 else "ar.operator"
            filters.append(f"{expr} = :operator")
            params["operator"] = operator
        if search:
            filters.append("""(instr(lower(ar.icao), :search) OR instr(lower(ar.registration), :search)
                               OR instr(lower(ar.operator), :search))""")
            params["search"] = search.strip().lower()

        # Indexed lookups of the latest two records avoid scanning the full
        # visit history for each page. Start ties are resolved by visit ID.
        source = """
            FROM classified ar
            LEFT JOIN visits latest ON latest.id = (
                SELECT id FROM visits WHERE icao = ar.icao ORDER BY start_ts DESC, id DESC LIMIT 1
            )
            LEFT JOIN visits prior ON prior.id = (
                SELECT id FROM visits WHERE icao = ar.icao ORDER BY start_ts DESC, id DESC LIMIT 1 OFFSET 1
            )
        """
        where = " AND ".join(filters)
        order = self._notable_order(flag, sort_col, sort_dir)
        sql = self._CLASSIFIED_AIRCRAFT + f"""
            SELECT ar.*, COALESCE(ar.military_origin = 'foreign', 0) AS foreign_military,
                   MAX(0, latest.start_ts - prior.end_ts) AS absence_seconds,
                   COUNT(*) OVER () AS result_total
            {source}
            WHERE {where}
            ORDER BY {order}
            LIMIT :limit OFFSET :offset
        """
        params.update(limit=limit, offset=offset)
        with self._connect() as conn:
            rows = [dict(row) for row in conn.execute(sql, params)]
            if not rows:
                if offset:
                    params.update(limit=1, offset=0)
                    first = conn.execute(sql, params).fetchone()
                    if first:
                        return [], first["result_total"]
                return [], 0
            total = rows[0]["result_total"]
            # Restrict lifetime visit counts to the type codes on this page.
            codes = sorted({row["type_code"] for row in rows if row["type_code"]})
            counts = {}
            if codes:
                placeholders = ",".join("?" * len(codes))
                counts = dict(conn.execute(f"""
                    SELECT ar.type_code, COUNT(*) FROM aircraft_registry ar
                    JOIN visits v ON v.icao = ar.icao
                    WHERE ar.type_code IN ({placeholders}) GROUP BY ar.type_code
                """, codes))
        for row in rows:
            del row["result_total"]
            row["type_flights_count"] = counts.get(row["type_code"], 0)
        return rows, total

    def query_notable_options(self) -> dict:
        with self._connect() as conn:
            types = [row[0] for row in conn.execute("""
                SELECT DISTINCT type_code FROM aircraft_registry
                WHERE type_code IS NOT NULL AND type_code != '' ORDER BY type_code
            """)]
        return {"types": types, "rare_threshold": config.RARE_THRESHOLD, "home_country": config.HOME_COUNTRY}

    def query_notable_visits(self, icao: str, limit: int, offset: int) -> dict:
        with self._connect() as conn:
            total = conn.execute("SELECT COUNT(*) FROM visits WHERE icao = ?", (icao.upper(),)).fetchone()[0]
        return {"total": total, "items": self.query_visits(icao, limit, offset)}

    def query_calendar_group(
        self, months: int,
        type_codes: list[str] | None = None,
        category_prefix: str | None = None,
    ) -> list[dict]:
        """Daily count of unique aircraft from a type group (by type codes or category prefix)."""
        if category_prefix:
            return self._daily_matching_aircraft(
                months, "ar.type_category LIKE ?", (category_prefix + '%',),
            )
        if type_codes:
            placeholders = ','.join('?' for _ in type_codes)
            return self._daily_matching_aircraft(
                months, f"ar.type_code IN ({placeholders})", tuple(type_codes),
            )
        return []

    def query_polar_bins(self, days: int, bearing_sectors: int = 32) -> dict:
        """Bin coverage samples into a polar grid for heatmap rendering.
        Uses pre-aggregated daily tables for speed; falls back to raw samples for today
        and for non-standard sector counts."""
        band_nm = 25
        utc_day = datetime.now(timezone.utc).date()
        today = utc_day.isoformat()
        cutoff = (utc_day - timedelta(days=days - 1)).isoformat()
        sector_width = 360.0 / bearing_sectors

        with self._connect() as conn:
            if bearing_sectors == 32:
                # Fast path: use pre-aggregated daily table
                past_rows = conn.execute("""
                    SELECT sector AS b, band AS r, SUM(count) AS count
                    FROM coverage_daily_polar
                    WHERE date >= ? AND date < ?
                    GROUP BY sector, band
                """, (cutoff, today)).fetchall()
            else:
                # Fallback for non-standard sector counts
                past_rows = conn.execute("""
                    SELECT CAST(bearing_deg / ? AS INTEGER) AS b,
                           CAST(range_nm    / ? AS INTEGER) AS r,
                           COUNT(*) AS count
                    FROM coverage_samples
                    WHERE ts >= CAST(strftime('%s', ?) AS INTEGER)
                      AND ts < CAST(strftime('%s', ?) AS INTEGER)
                      AND bearing_deg IS NOT NULL AND range_nm IS NOT NULL
                    GROUP BY b, r
                """, (sector_width, band_nm, cutoff, today)).fetchall()

            # Today's data always from raw samples
            today_rows = conn.execute("""
                SELECT CAST(bearing_deg / :sector_width AS INTEGER) AS b,
                       CAST(range_nm    / :band_nm AS INTEGER) AS r,
                       COUNT(*) AS count
                FROM coverage_samples
                WHERE ts >= CAST(strftime('%s', :today) AS INTEGER)
                  AND ts < CAST(strftime('%s', :today, '+1 day') AS INTEGER)
                  AND bearing_deg IS NOT NULL AND range_nm IS NOT NULL
                GROUP BY b, r
            """, {"sector_width": sector_width, "band_nm": band_nm, "today": today}).fetchall()

        bins_dict: dict = {}
        for r in list(past_rows) + list(today_rows):
            key = (r["b"], r["r"])
            bins_dict[key] = bins_dict.get(key, 0) + r["count"]

        if not bins_dict:
            return {"bins": [], "max_range": 0, "band_nm": band_nm,
                    "sectors": bearing_sectors, "bands": 0}

        # Compute 95th-percentile range band to exclude outlier decodes
        band_totals: dict = defaultdict(int)
        for (_, r), c in bins_dict.items():
            band_totals[r] += c
        total = sum(band_totals.values())
        target = math.ceil(0.95 * total)
        cumulative = 0
        cap_band = 0
        for r in sorted(band_totals.keys()):
            cumulative += band_totals[r]
            cap_band = r
            if cumulative >= target:
                break
        max_range = math.ceil((cap_band + 1) * band_nm / band_nm) * band_nm
        range_bands = max_range // band_nm

        # Clip beyond the display radius. Clamping would paint several bins
        # over the same outer cell and misstate its hover count.
        bins = [{"b": b, "r": r, "count": c}
                for (b, r), c in bins_dict.items()
                if 0 <= b < bearing_sectors and 0 <= r < range_bands]
        return {
            "bins": bins,
            "max_range": max_range,
            "band_nm": band_nm,
            "sectors": bearing_sectors,
            "bands": range_bands,
        }

    def query_range_percentiles(self, days: int, sectors: int = 36) -> list[dict]:
        """Range percentiles (p50/p90/p95) per 10° bearing sector.
        Uses pre-aggregated daily histograms for speed; today's data from raw samples.
        Bearing values are sector left-edges (0°, 10°, …, 350°) with 360° appended = wrap."""
        sector_width = 360.0 / sectors  # 10.0 for default 36 sectors
        utc_day = datetime.now(timezone.utc).date()
        today = utc_day.isoformat()
        cutoff = (utc_day - timedelta(days=days - 1)).isoformat()

        with self._connect() as conn:
            # Past days from pre-aggregated histogram (stored at 10° resolution)
            past_rows = conn.execute("""
                SELECT sector, bucket, SUM(count) AS count
                FROM coverage_daily_range_hist
                WHERE date >= ? AND date < ?
                GROUP BY sector, bucket
            """, (cutoff, today)).fetchall()

            # Today from raw samples (use same 10° sector width)
            today_rows = conn.execute("""
                SELECT CAST(bearing_deg / :sector_width AS INTEGER) AS sector,
                       CAST(range_nm    / 5.0 AS INTEGER) AS bucket,
                       COUNT(*) AS count
                FROM coverage_samples
                WHERE ts >= CAST(strftime('%s', :today) AS INTEGER)
                  AND ts < CAST(strftime('%s', :today, '+1 day') AS INTEGER)
                  AND bearing_deg IS NOT NULL AND range_nm > 0
                GROUP BY sector, bucket
            """, {"sector_width": sector_width, "today": today}).fetchall()

        # Merge into {sector: {bucket: count}}
        sector_buckets: dict = defaultdict(lambda: defaultdict(int))
        for r in list(past_rows) + list(today_rows):
            sector_buckets[r["sector"]][r["bucket"]] += r["count"]

        if not sector_buckets:
            return []

        result = []
        for sector_idx in range(sectors):
            buckets = sector_buckets[sector_idx]
            total = sum(buckets.values())
            cumulative = 0
            p50 = p90 = p95 = None
            for bkt in sorted(buckets.keys()):
                cumulative += buckets[bkt]
                nm = bkt * 5 + 2.5  # midpoint of 5 nm bucket
                if p50 is None and cumulative * 100 >= total * 50:
                    p50 = round(nm, 1)
                if p90 is None and cumulative * 100 >= total * 90:
                    p90 = round(nm, 1)
                if p95 is None and cumulative * 100 >= total * 95:
                    p95 = round(nm, 1)
            result.append({
                "bearing": round(sector_idx * sector_width, 1),  # left edge: 0°, 10°, …
                "p50": p50, "p90": p90, "p95": p95,
                "count": total,
            })

        # Append 360° = same as 0° so the area chart closes the loop
        if result and result[0]["bearing"] == 0.0:
            result.append({**result[0], "bearing": 360.0})
        return result

    def query_distributions(self) -> dict:
        """Percentile stats for key metrics across 1d, 7d, 30d, 365d windows.
        Returns p5/p25/p50/p75/p95 + mean + n for each metric/window.
        Signal values are returned as dBFS (negative; 0 = strongest).
        Range uses pre-aggregated daily histograms for speed."""
        now = int(datetime.now(timezone.utc).timestamp())
        cutoffs = {"1d": now - 86400, "7d": now - 7 * 86400, "30d": now - 30 * 86400, "365d": now - 365 * 86400}
        today = utc_today().isoformat()

        def percentiles(values: list[float]) -> dict | None:
            n = len(values)
            if not n:
                return None
            values.sort()
            return {
                "n": n, "mean": round(sum(values) / n, 2),
                **{f"p{p}": round(values[(n * p - 1) // 100], 2) for p in (5, 25, 50, 75, 95)},
            }

        def to_dbfs(d):
            """Convert a percentile dict from raw RSSI bytes to dBFS."""
            if d is None:
                return None
            return {k: (_raw_signal_to_dbfs(v) if k != "n" and v is not None else v)
                    for k, v in d.items()}

        def range_from_hist(conn, cutoff_ts: int, today_raw) -> dict | None:
            """Compute range percentiles from pre-aggregated daily histograms + today's raw data."""
            cutoff_date = datetime.fromtimestamp(cutoff_ts, tz=timezone.utc).date().isoformat()
            past = conn.execute("""
                SELECT bucket, SUM(count) AS count
                FROM coverage_daily_range_hist
                WHERE date >= ? AND date < ?
                GROUP BY bucket
            """, (cutoff_date, today)).fetchall()

            buckets: dict = defaultdict(int)
            for r in past + today_raw:
                buckets[r["bucket"]] += r["count"]
            if not buckets:
                return None

            total = sum(buckets.values())
            cumulative = 0
            mean_sum = 0.0
            p5 = p25 = p50 = p75 = p95 = None
            for bkt in sorted(buckets.keys()):
                cnt = buckets[bkt]
                nm = bkt * 5 + 2.5
                mean_sum += nm * cnt
                cumulative += cnt
                if p5 is None and cumulative * 100 >= total * 5:
                    p5 = round(nm, 2)
                if p25 is None and cumulative * 100 >= total * 25:
                    p25 = round(nm, 2)
                if p50 is None and cumulative * 100 >= total * 50:
                    p50 = round(nm, 2)
                if p75 is None and cumulative * 100 >= total * 75:
                    p75 = round(nm, 2)
                if p95 is None and cumulative * 100 >= total * 95:
                    p95 = round(nm, 2)
            return {"n": total, "mean": round(mean_sum / total, 2),
                    "p5": p5, "p25": p25, "p50": p50, "p75": p75, "p95": p95}

        result: dict = {}
        with self._connect() as conn:
            minute_rows = conn.execute("""
                SELECT ts, msg_mean, ac_total, signal_avg
                FROM minute_stats
                WHERE ts >= ?
            """, (min(cutoffs.values()),)).fetchall()
            today_raw = conn.execute("""
                SELECT CAST(range_nm / 5.0 AS INTEGER) AS bucket, COUNT(*) AS count
                FROM coverage_samples
                WHERE ts >= CAST(strftime('%s', :today) AS INTEGER)
                  AND ts < CAST(strftime('%s', :today, '+1 day') AS INTEGER)
                  AND range_nm > 0
                GROUP BY bucket
            """, {"today": today}).fetchall()
            for window, cutoff in cutoffs.items():
                values = [row for row in minute_rows if row["ts"] >= cutoff]
                msgs = percentiles([row["msg_mean"] for row in values])
                ac   = percentiles([row["ac_total"] for row in values])
                sig  = to_dbfs(percentiles([row["signal_avg"] for row in values if row["signal_avg"] is not None]))
                rng  = range_from_hist(conn, cutoff, today_raw)
                for metric, val in (("msgs", msgs), ("aircraft", ac), ("signal", sig), ("range", rng)):
                    result.setdefault(metric, {})[window] = val
        return result

    def query_unique_aircraft_per_day(self, days: int) -> list[dict]:
        """Daily count of unique aircraft seen, from day_stats."""
        cutoff = (utc_today() - timedelta(days=days)).isoformat()
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT date, unique_aircraft
                FROM day_stats
                WHERE date >= ?
                ORDER BY date
            """, (cutoff,)).fetchall()
        return [{"date": r["date"], "count": r["unique_aircraft"]} for r in rows]

    def query_completeness(self, days: int) -> list[dict]:
        """Fraction of elapsed UTC minutes with messages, including missing days."""
        now = datetime.now(timezone.utc)
        end = int(now.timestamp()) // 60 * 60
        start = end // 86400 * 86400 - (days - 1) * 86400
        with self._connect() as conn:
            rows = conn.execute("""
                WITH minutes AS (
                    SELECT ts, msg_mean AS msgs FROM minute_stats
                    WHERE ts >= :start AND ts < COALESCE((SELECT MIN(ts) FROM receiver_minutes), :end)
                      AND ts < :end
                    UNION ALL
                    SELECT ts, msgs FROM receiver_minutes WHERE ts >= :start AND ts < :end
                )
                SELECT ts / 86400 * 86400, SUM(msgs > 0), COUNT(msgs)
                FROM minutes GROUP BY 1
            """, {"start": start, "end": end}).fetchall()
        observed = {day: (active or 0, n) for day, active, n in rows}
        first = min(observed, default=end)
        result = []
        for day in range(start, start + days * 86400, 86400):
            active, recorded = observed.get(day, (0, 0))
            elapsed = min(1440, (end - day) // 60)
            result.append({
                "date": datetime.fromtimestamp(day, timezone.utc).date().isoformat(),
                "pct": round(100 * active / elapsed, 1) if day >= first and elapsed else None,
                "active": active, "recorded": recorded, "elapsed": elapsed,
            })
        return result

    def query_position_decode_rate(
        self, days: int, *, include_warming: bool = False,
    ) -> list[dict] | tuple[list[dict], bool]:
        """Daily percentages of seen aircraft with ADS-B, MLAT-only, or no position."""
        rows, warming = self._receiver_history_rows(days, ranges=False)

        def _rounded_pct_parts(adsb_count: int, mlat_count: int, no_pos_count: int, total: int) -> tuple[float, float, float]:
            if total <= 0:
                return 0.0, 0.0, 0.0
            raw = [
                adsb_count * 100.0 / total,
                mlat_count * 100.0 / total,
                no_pos_count * 100.0 / total,
            ]
            rounded = [int(v * 10) / 10 for v in raw]
            remainder = int(round(1000 - sum(rounded) * 10))
            if remainder > 0:
                order = sorted(
                    range(3),
                    key=lambda i: (raw[i] - rounded[i], raw[i]),
                    reverse=True,
                )
                for i in range(remainder):
                    rounded[order[i % 3]] += 0.1
            return tuple(round(v, 1) for v in rounded)

        result = []
        for r in rows:
            adsb_pct, mlat_pct, no_pos_pct = _rounded_pct_parts(
                r["adsb_count"], r["mlat_count"], r["no_pos_count"], r["total"]
            )
            result.append({
                "date":       r["date"],
                "adsb_pct":   adsb_pct,
                "mlat_pct":   mlat_pct,
                "no_pos_pct": no_pos_pct,
            })
        return (result, warming) if include_warming else result

    def query_military_icaos(self) -> list[str]:
        """Return all ICAO addresses flagged military in the registry."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT icao FROM aircraft_registry WHERE military = 1"
            ).fetchall()
            return [r["icao"] for r in rows]

    def fix_military_countries(self, corrections: dict, home_country: str) -> None:
        """Bulk-update country and foreign_military for military aircraft using ICAO block data.
        Called at startup to repair entries written before the registration-prefix bug was fixed."""
        home = (home_country or "").lower()
        with self._connect() as conn:
            for icao, country in corrections.items():
                foreign_mil = int(bool(home and country and country.lower() != home))
                conn.execute(
                    "UPDATE aircraft_registry SET country = ?, foreign_military = ? WHERE icao = ?",
                    (country, foreign_mil, icao),
                )
        log.info("DB: corrected country/foreign_military for %d military aircraft", len(corrections))

    def fix_emitter_categories(self, type_info) -> int:
        """Replace ADS-B emitter categories (A3), once stored in readsb and hybrid modes, with the
        ICAO type description (L2J) from type_info(type_code), or nothing if the type is unknown."""
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT icao, type_code FROM aircraft_registry WHERE type_category GLOB '[A-D][0-7]'
            """).fetchall()
            conn.executemany(
                "UPDATE aircraft_registry SET type_category = ? WHERE icao = ?",
                [((type_info(row["type_code"]) or {}).get("desc") or None, row["icao"]) for row in rows])
        if rows:
            log.info("DB: corrected the type category of %d aircraft", len(rows))
        return len(rows)

    def fix_registration_countries(self, country_of) -> int:
        """Correct countries once taken from the first letter of a longer registration prefix
        (CN-ROH, Morocco, was stored as Canada). country_of(icao, registration) gives the right one."""
        with self._connect() as conn:
            rows = conn.execute(f"""
                SELECT icao, registration, country FROM aircraft_registry
                WHERE military = 0 AND registration LIKE '__-%'
                  AND country IN ({",".join("?" * len(ONE_LETTER_COUNTRIES))})
            """, ONE_LETTER_COUNTRIES).fetchall()
            wrong = [(country, row["icao"]) for row in rows
                     if (country := country_of(row["icao"], row["registration"])) and country != row["country"]]
            conn.executemany("UPDATE aircraft_registry SET country = ? WHERE icao = ?", wrong)
        if wrong:
            log.info("DB: corrected the country of %d civil aircraft", len(wrong))
        return len(wrong)

    def update_aircraft_enrichment(
        self, icao: str,
        registration: str | None,
        type_code: str | None,
        type_category: str | None,
        operator: str | None,
        manufacturer: str | None,
    ) -> None:
        """Write hexdb-sourced enrichment to registry, only filling NULL columns.
        Called for both live and offline aircraft after a hexdb lookup completes."""
        with self._connect() as conn:
            conn.execute("""
                UPDATE aircraft_registry SET
                    registration  = COALESCE(registration, ?),
                    type_code     = COALESCE(type_code, ?),
                    type_category = COALESCE(type_category, ?),
                    operator      = COALESCE(operator, ?),
                    manufacturer  = COALESCE(manufacturer, ?)
                WHERE icao = ?
            """, (registration, type_code, type_category, operator, manufacturer, icao))

    def force_update_aircraft_enrichment(
        self, icao: str,
        registration: str | None,
        type_code: str | None,
        type_category: str | None,
        operator: str | None,
        manufacturer: str | None,
        year: str | None,
        country: str | None,
    ) -> None:
        """Overwrite enrichment fields unconditionally (used by manual refresh)."""
        with self._connect() as conn:
            conn.execute("""
                UPDATE aircraft_registry SET
                    registration  = COALESCE(?, registration),
                    type_code     = COALESCE(?, type_code),
                    type_category = COALESCE(?, type_category),
                    operator      = COALESCE(?, operator),
                    manufacturer  = COALESCE(?, manufacturer),
                    year          = COALESCE(?, year),
                    country       = COALESCE(?, country)
                WHERE icao = ?
            """, (registration, type_code, type_category, operator,
                  manufacturer, year, country, icao))

    def query_top_aircraft(self, limit: int = 20, since_ts: int | None = None, military: int | None = None) -> list[dict]:
        """Rank by recorded visit starts in the period, retaining lifetime sessions."""
        clauses = []
        params = []
        if since_ts is not None:
            clauses.append("v.start_ts >= ?")
            params.append(since_ts)
        if military is not None:
            clauses.append("ar.military = ?")
            params.append(military)
        where = "WHERE " + " AND ".join(clauses) if clauses else ""
        with self._connect() as conn:
            rows = conn.execute(f"""
                SELECT ar.icao, ar.registration, ar.type_code, ar.operator, ar.country, ar.military,
                       ar.sighting_count, ar.first_seen, ar.last_seen, COUNT(*) AS visit_count
                FROM visits v JOIN aircraft_registry ar ON ar.icao = v.icao
                {where}
                GROUP BY ar.icao
                ORDER BY visit_count DESC, ar.icao
                LIMIT ?
            """, params + [limit]).fetchall()
        return [dict(r) for r in rows]

    def query_azimuth_elevation(self, days: int, max_points: int = 4000) -> list[dict]:
        """Bearing vs elevation angle scatter, coloured by range.
        Elevation computed from altitude and slant range. Downsampled to max_points."""
        cutoff = int((datetime.now(timezone.utc) - timedelta(days=days)).timestamp())
        with self._connect() as conn:
            total = conn.execute("""
                SELECT COUNT(*) FROM coverage_samples
                WHERE ts >= ? AND range_nm > 0 AND altitude IS NOT NULL AND altitude > 0
            """, (cutoff,)).fetchone()[0]
            stride = max(1, -(-total // max_points))  # ceiling division → result ≤ max_points
            rows = conn.execute("""
                SELECT bearing_deg, range_nm, altitude
                FROM (SELECT *, ROW_NUMBER() OVER (ORDER BY ts, icao) AS n
                      FROM coverage_samples
                      WHERE ts >= ? AND range_nm > 0 AND altitude IS NOT NULL AND altitude > 0)
                WHERE n % ? = 0
            """, (cutoff, stride)).fetchall()
        result = []
        for r in rows:
            alt_m   = r["altitude"] * 0.3048
            range_m = r["range_nm"] * 1852.0
            el = math.degrees(math.atan2(alt_m, range_m))
            result.append({
                "bearing":   round(r["bearing_deg"], 1),
                "elevation": round(el, 1),
                "range":     round(r["range_nm"], 1),
            })
        return result

    # ------------------------------------------------------------------
    # Type group lookup — mirrors src/utils/typeGroups.js for coverage points
    # ------------------------------------------------------------------
    _TYPE_GROUP_BY_CODE: dict[str, int] = {}
    for _idx, _codes in [
        (0, ['B744','B748','B763','B764','B772','B773','B77W','B77L','B788','B789','B78X',
              'A332','A333','A342','A343','A359','A35K','A388']),                            # widebody
        (1, ['A318','A319','A320','A321','A20N','A21N','B735','B736','B737','B738','B739',
              'B38M','B39M','B752','B753','B757','E195','E290']),                            # narrowbody
        (2, ['CRJ2','CRJ7','CRJ9','CRJX','E170','E175','E190','AT72','AT75','AT76',
              'DH8A','DH8B','DH8C','DH8D','SF34','J328','E120']),                           # regional
        (3, ['C25A','C25B','C25C','C510','C525','C550','C560','C56X','C650','C680','C68A',
              'C700','C750','GL5T','GLEX','GLF4','GLF5','GLF6','E55P','PC24','F2TH','F900',
              'FA7X','F7X','LJ35','LJ40','LJ45','LJ55','LJ60']),                            # bizjet
        (4, ['C172','C152','C182','C206','C208','PA28','PA32','PA34','PA44','DA40','DA42',
              'SR20','SR22','C150','BE36','BE58','M20P','M20T','M20J','C210','C421','C441',
              'C340','PA31','PA46','BE99','BE20','P180','TBM7','TBM8','TBM9','PC12']),      # GA
        # index 5 = rotary (matched by type_category prefix 'H')
        (6, ['F16','FA18','F18','EF18','F15','F35','EUFI','RFAL','GRIF','HAWK','MB339',
              'L39','PC21','PC9','T38','F86','TFAL','SU27','SU30','SU35','MIG2','MIG3',
              'JAS3','A10','AV8B','HAR2','HUNT','TPHR']),                                    # fast jet
        (7, ['C17','C5M','C130','C30J','C27J','CN35','C295','A400','AN12','AN22','AN26',
              'AN72','AN32','IL76','IL78','L382','CL44','Y20','A124','A225',
              'K35R','K35E','KC10','KC46','KDC1']),                                          # cargo
    ]:
        for _code in _codes:
            _TYPE_GROUP_BY_CODE[_code] = _idx

    @staticmethod
    def _get_type_group_idx(type_code: str | None, type_category: str | None) -> int:
        """Return type group index 0–7, or 8 for other/unknown. Matches typeGroups.js."""
        if type_category and type_category.upper().startswith('H'):
            return 5  # rotary
        if type_code:
            return StatsDB._TYPE_GROUP_BY_CODE.get(type_code.upper(), 8)
        return 8

    def query_coverage_points(
        self, days: int = 30, max_points: int = 40000,
        military: bool | None = None,
        operator: str | None = None,
        type_codes: list[str] | None = None,
        type_category_prefix: str | None = None,
        mlat: bool = False,
        icao: str | None = None,
        *,
        direct: bool = False,
        min_alt: int | None = None, max_alt: int | None = None,
        min_range: float | None = None, max_range: float | None = None,
        bearing_from: float | None = None, bearing_to: float | None = None,
        offset_days: int = 0, anchor_ts: int | None = None,
        sectors: bool = False,
    ) -> dict:
        """Sample matching positions across time, keeping the full matching count.

        Points contain bearing, range, feet, military, interesting, operator index,
        type group, type code index, MLAT and aircraft index. Name index 10 is outside either top ten.
        They come as an iterator, to be encoded a part at a time.

        With ``sectors``, also counts and furthest ranges of every match, not just the sample:
        [10-degree sector, MLAT, height band, count, furthest nm]. Bands split at 3,000 and 10,000 ft.
        """
        if anchor_ts is None:
            anchor_ts = int(time.time())
        end = anchor_ts - offset_days * 86400
        start = end - days * 86400
        filters = ["cs.ts > ?", "cs.ts <= ?", "cs.altitude > 0", "cs.range_nm > 0"]
        params: list = [start, end]
        if military:
            filters.append("ar.military = 1")
        if mlat:
            filters.append("cs.mlat = 1")
        if direct:
            filters.append("cs.mlat = 0")
        if bearing_from is not None or bearing_to is not None:
            lower = 0 if bearing_from is None else bearing_from
            upper = 360 if bearing_to is None else bearing_to
            if lower > upper:
                filters.append("(cs.bearing_deg >= ? OR cs.bearing_deg <= ?)")
            else:
                filters.append("cs.bearing_deg BETWEEN ? AND ?")
            params.extend([lower, upper])
        if type_codes:
            filters.append(f"ar.type_code IN ({','.join('?' * len(type_codes))})")
            params.extend(type_codes)
        elif type_category_prefix:
            filters.append("ar.type_category LIKE ?")
            params.append(type_category_prefix + "%")
        for clause, value in (
            ("ar.operator = ?", operator or None),
            ("cs.icao = ?", icao.upper() if icao else None),
            ("cs.altitude >= ?", min_alt), ("cs.altitude <= ?", max_alt),
            ("cs.range_nm >= ?", min_range), ("cs.range_nm <= ?", max_range),
        ):
            if value is not None:
                filters.append(clause)
                params.append(value)

        # Avoid a registry lookup for every position unless filtering by metadata.
        registry = "LEFT JOIN aircraft_registry ar ON cs.icao = ar.icao"
        join = registry if military or operator or type_codes or type_category_prefix else ""
        matches = f"FROM coverage_samples cs {join} WHERE {' AND '.join(filters)}"
        with self._connect() as conn:
            # Both queries must see the same snapshot even during ingestion.
            conn.execute("BEGIN")
            extremes = None
            if sectors:
                extremes = [list(row) for row in conn.execute(f"""
                    SELECT CAST(cs.bearing_deg / 10 AS INTEGER) % 36, COALESCE(cs.mlat, 0),
                           (cs.altitude >= 3000) + (cs.altitude >= 10000), COUNT(*), MAX(cs.range_nm)
                    {matches} GROUP BY 1, 2, 3
                """, params)]
                total = sum(row[3] for row in extremes)
            else:
                total = conn.execute(f"SELECT COUNT(*) {matches}", params).fetchone()[0]
            if total > max_points:
                # One deterministic pick per time-ordered bucket. Vary its
                # offset so repeated aircraft order cannot alias a fixed stride.
                # Only IDs pass through the window. No full-sized Python list.
                source = f"""
                    FROM (
                        WITH ranked AS (
                            SELECT cs.ts, cs.icao, ROW_NUMBER() OVER (ORDER BY cs.ts, cs.icao) - 1 AS n
                            {matches}
                        ), buckets AS (
                            SELECT ts, icao, n, n * ? / ? AS bucket FROM ranked
                        )
                        SELECT ts, icao, n, bucket,
                               (bucket * ? + ? - 1) / ? AS lo,
                               ((bucket + 1) * ? + ? - 1) / ? AS hi
                        FROM buckets
                    ) sample
                    JOIN coverage_samples cs ON cs.ts = sample.ts AND cs.icao = sample.icao
                    {registry}
                    WHERE n = lo + ((bucket * 2654435761) >> 16) % (hi - lo)
                """
                params.extend([max_points, total, total, max_points, max_points,
                               total, max_points, max_points])
            else:
                source = f"FROM coverage_samples cs {registry} WHERE {' AND '.join(filters)}"
            cursor = conn.cursor()
            cursor.row_factory = None
            # Packed as they are read: as Python objects they take ten times the finished answer.
            packed = array("d")                 # bearing, range, feet, MLAT, aircraft index
            aircraft: dict[str, int] = {}
            about: list[tuple] = []             # by aircraft index: military, interesting, operator, type, type group
            for icao_, bearing, distance, altitude, from_mlat, *kind, category in cursor.execute(f"""
                SELECT cs.icao, cs.bearing_deg, cs.range_nm, cs.altitude, cs.mlat,
                       COALESCE(ar.military, 0) AS military,
                       COALESCE(ar.interesting, 0) AS interesting,
                       ar.operator, ar.type_code, ar.type_category
                {source}
                LIMIT ?
            """, [*params, max_points]):
                index = aircraft.setdefault(icao_, len(aircraft))
                if index == len(about):
                    about.append((*kind, self._get_type_group_idx(kind[3], category)))
                packed.extend((round(bearing, 1), round(distance, 1), int(altitude), int(from_mlat), index))

        seen = Counter(packed[4::5])
        top_ops, top_tcs, op_idx_map, tc_idx_map = _build_coverage_top10_indices(
            (operator_, type_code, seen[index]) for index, (_, _, operator_, type_code, _) in enumerate(about))

        def points() -> Iterator[list]:
            for bearing, distance, altitude, from_mlat, index in zip(*(packed[i::5] for i in range(5))):
                index = int(index)
                is_military, is_interesting, operator_, type_code, group = about[index]
                yield [bearing, distance, int(altitude), int(is_military), int(is_interesting),
                       op_idx_map.get(operator_, 10), group, tc_idx_map.get(type_code, 10), int(from_mlat), index]

        TYPE_GROUP_LABELS = [
            'Widebody', 'Narrowbody', 'Regional', 'Biz Jet',
            'GA', 'Rotary', 'Fast Jet', 'Cargo',
        ]

        return {
            "count":       len(packed) // 5,
            "total":       total,
            "anchor_ts":   anchor_ts,
            "operators":   top_ops,
            "type_codes":  top_tcs,
            "type_groups": TYPE_GROUP_LABELS,
            "sectors":     extremes,
            "points":      points(),
            "aircraft":    list(aircraft),
        }

    def query_timelapse_tracks(self, start_ts: int, end_ts: int) -> dict:
        """Per-aircraft position tracks for the timelapse player.

        Returns {start_ts, end_ts, tracks: [{icao, military, interesting, tg_idx, callsigns,
                 points: [[dt_s, bearing, range, alt, mlat], ...]}, ...]}
        dt_s is seconds since start_ts.  Only tracks with >= 2 points are included.
        tracks is an iterator: a day of points as Python objects takes ten times the finished answer.
        callsigns is [[dt_s, callsign], ...]: the one in use from each visit's start.
        """
        raw: dict[str, array] = defaultdict(lambda: array("d"))   # five numbers a point
        with self._connect() as conn:
            cursor = conn.cursor()
            cursor.row_factory = None   # plain tuples: a day is ~200k rows
            # Time order follows the primary key, so each track needs no sort.
            for ts, icao, bearing, range_nm, altitude, mlat in cursor.execute("""
                SELECT ts, icao, bearing_deg, range_nm, altitude, COALESCE(mlat, 0)
                FROM coverage_samples
                WHERE ts >= ? AND ts <= ? AND range_nm > 0 AND altitude > 0
                ORDER BY ts
            """, (start_ts, end_ts)):
                raw[icao].extend((ts - start_ts, round(bearing, 1), round(range_nm, 1), int(altitude), int(mlat)))
            # Look up each aircraft once, not once per position.
            registry = {row[0]: row[1:] for row in cursor.execute("""
                SELECT icao, military, interesting, type_code, type_category, operator
                FROM aircraft_registry WHERE icao IN (SELECT value FROM json_each(?))
            """, (json.dumps(list(raw)),))}
            # A visit in the window can have begun earlier; none that matters is longer than a day.
            callsigns: dict[str, list] = defaultdict(list)
            for icao, visit_start, callsign in cursor.execute("""
                SELECT icao, start_ts, callsign FROM visits
                WHERE start_ts BETWEEN ? AND ? AND end_ts >= ? AND callsign IS NOT NULL
                ORDER BY start_ts
            """, (start_ts - 86400, end_ts, start_ts)):
                callsigns[icao].append([visit_start - start_ts, callsign])

        return {"start_ts": start_ts, "end_ts": end_ts, "tracks": self._timelapse_tracks(raw, registry, callsigns)}

    def _timelapse_tracks(self, raw: dict[str, array], registry: dict, callsigns: dict) -> Iterator[dict]:
        for icao in sorted(raw):
            packed = raw.pop(icao)
            if len(packed) < 10:
                continue
            ts, bearing, range_nm, altitude, mlat = (packed[i::5] for i in range(5))
            points = [list(point) for point in zip(map(int, ts), bearing, range_nm, map(int, altitude), map(int, mlat))]
            military, interesting, type_code, type_category, operator = registry.get(icao, (0, 0, None, None, None))
            yield {
                "icao":        icao,
                "military":    bool(military),
                "interesting": bool(interesting),
                "tg_idx":      self._get_type_group_idx(type_code, type_category),
                "type_code":   type_code,
                "operator":    operator,
                "callsigns":   callsigns.get(icao, []),
                "mlat":        bool(points[0][4]),
                "points":      points,
            }

    def query_coverage_range_trend(
        self, days: int = 90, *, include_warming: bool = False, include_counts: bool = False,
    ) -> list[dict] | tuple[list[dict], bool]:
        """Daily 95th-percentile and mean range from positive coverage samples."""
        rows, warming = self._receiver_history_rows(days, ranges=True)
        result = [{"date": r["date"], "max_nm": r["max_nm"], "avg_nm": r["avg_nm"]} for r in rows]
        if include_counts:
            # max_nm is a legacy alias of the percentile, never a raw maximum.
            for entry, row in zip(result, rows):
                entry.update(p95_nm=row["max_nm"], p99_nm=row["p99_nm"], count=row["range_count"],
                             local_max_nm=row["local_max_nm"])
        return (result, warming) if include_warming else result

    def query_coverage_flow(self, days: int = 7, grid_deg: float = 0.05) -> dict:
        """Reconstruct lat/lon from bearing+range, bin to a grid, return cell counts.

        Returns {cells: [[lat, lon, count], ...], max_count, grid_deg,
                 receiver_lat, receiver_lon}
        Requires RECEIVER_LAT / RECEIVER_LON to be configured.
        """
        if config.RECEIVER_LAT is None or config.RECEIVER_LON is None:
            return {"error": "receiver_location_not_configured", "cells": [],
                    "max_count": 0, "grid_deg": grid_deg,
                    "receiver_lat": None, "receiver_lon": None}

        rlat, rlon = config.RECEIVER_LAT, config.RECEIVER_LON
        now = int(datetime.now(timezone.utc).timestamp())
        rows, columns, total = coverage_days.flow_cells(self._connect(), now - days * 86400, now, grid_deg)
        cells = [
            [round(row * grid_deg, 5), round(column * grid_deg, 5), count]
            for row, column, count in zip(rows.tolist(), columns.tolist(), total.tolist())
        ]
        return {
            "cells": cells,
            "max_count": max((count for _, _, count in cells), default=0),
            "grid_deg": grid_deg,
            "receiver_lat": rlat,
            "receiver_lon": rlon,
        }

    def _coverage_heatmap_rows(
        self, bucket_sql: str, filter_sql: str, min_ts: int, current_hour: int,
    ) -> np.ndarray:
        """Rows of minute, bucket and number of aircraft, in order. Recent complete hours are
        reused, and the moving edges read from the source table."""
        first_hour = max(
            -(-min_ts // _HEATMAP_HOUR_S) * _HEATMAP_HOUR_S,
            current_hour - _HEATMAP_CACHE_HOURS * _HEATMAP_HOUR_S,
        )
        previous = self._coverage_heatmap_cache.get(bucket_sql, {})
        cache: dict[int, tuple[int, np.ndarray]] = {}
        rows: list[np.ndarray] = [np.empty((0, 3), np.uint32)]

        with self._connect() as conn:
            # Revisions and raw rows must come from the same WAL snapshot when
            # an ingest worker commits a late sample during this read.
            if not conn.in_transaction:
                conn.execute("BEGIN")
            revisions = dict(conn.execute("""
                SELECT hour_ts, revision FROM coverage_heatmap_revisions
                WHERE hour_ts >= ? AND hour_ts < ?
            """, (first_hour, current_hour)).fetchall())

            def read_range(start: int, end: int | None) -> None:
                bounds = "ts >= ?" if end is None else "ts >= ? AND ts < ?"
                params = (start,) if end is None else (start, end)
                cursor = conn.cursor()
                cursor.row_factory = None
                cursor.execute(f"""
                    SELECT (ts / 60) * 60 AS minute_ts,
                           {bucket_sql} AS bucket, COUNT(DISTINCT icao) AS cnt
                    FROM coverage_samples
                    WHERE {bounds} AND {filter_sql}
                    GROUP BY minute_ts, bucket
                    ORDER BY minute_ts, bucket
                """, params)
                blocks = [rows[0]]
                while block := cursor.fetchmany(10_000):
                    blocks.append(np.array(block, np.uint32))   # 12 bytes a row, 200 as Python objects
                fetched = np.concatenate(blocks)
                rows.append(fetched)

                # Only complete hours within the recent, bounded cache window
                # are reusable on the next request.
                start_hour = max(first_hour, -(-start // _HEATMAP_HOUR_S) * _HEATMAP_HOUR_S)
                end_hour = min(current_hour, end) if end is not None else current_hour
                for hour in range(start_hour, end_hour, _HEATMAP_HOUR_S):
                    first, last = np.searchsorted(fetched[:, 0], (hour, hour + _HEATMAP_HOUR_S))
                    cache[hour] = (revisions.get(hour, 0), fetched[first:last].copy())

            next_ts = min_ts
            for hour in range(first_hour, current_hour, _HEATMAP_HOUR_S):
                cached = previous.get(hour)
                if cached is None or cached[0] != revisions.get(hour, 0):
                    continue
                if next_ts < hour:
                    read_range(next_ts, hour)
                rows.append(cached[1])
                cache[hour] = cached
                next_ts = hour + _HEATMAP_HOUR_S
            read_range(next_ts, None)

        self._coverage_heatmap_cache[bucket_sql] = cache
        return np.concatenate(rows)

    @staticmethod
    def _heatmap_cells(rows: np.ndarray, min_ts: int) -> tuple[int, list[list[int]], int]:
        """How many minutes, the cells [minute index, bucket, count], and the largest bucket."""
        cells = np.column_stack(((rows[:, 0].astype(np.int64) - min_ts) // 60, rows[:, 1:]))
        return int(cells[-1, 0]) + 1, cells.tolist(), int(rows[:, 1].max())

    def query_alt_heatmap(self, hours: int = 24) -> dict:
        """Return altitude-time heatmap data from coverage_samples.

        Each cell: [minute_index, alt_ft_bucket, distinct_aircraft_count].
        Altitude is bucketed to 100ft (matching ADS-B Mode C resolution).
        minute_index is relative to min_ts so the frontend needs no timestamp arithmetic.
        """
        now = int(datetime.now(timezone.utc).timestamp())
        cutoff = now - hours * _HEATMAP_HOUR_S
        # Align cutoff to the nearest minute boundary
        min_ts = (cutoff // 60) * 60

        rows = self._coverage_heatmap_rows(
            "(altitude / 100) * 100", "altitude BETWEEN 0 AND 60000",
            min_ts, now // _HEATMAP_HOUR_S * _HEATMAP_HOUR_S,
        )

        if not len(rows):
            return {"min_ts": min_ts, "minutes": hours * 60, "cells": [], "max_alt_observed": 0}

        minutes, cells, max_alt_observed = self._heatmap_cells(rows, min_ts)
        return {"min_ts": min_ts, "minutes": minutes, "cells": cells, "max_alt_observed": max_alt_observed}

    def query_range_heatmap(self, hours: int = 24) -> dict:
        """Return range-time heatmap data from coverage_samples.

        Each cell: [minute_index, range_nm_bucket, distinct_aircraft_count].
        Range is bucketed to 1 nm. minute_index is relative to min_ts.
        """
        now = int(datetime.now(timezone.utc).timestamp())
        cutoff = now - hours * _HEATMAP_HOUR_S
        min_ts = (cutoff // 60) * 60

        rows = self._coverage_heatmap_rows(
            "CAST(range_nm AS INTEGER)", "range_nm BETWEEN 0 AND 500",
            min_ts, now // _HEATMAP_HOUR_S * _HEATMAP_HOUR_S,
        )

        if not len(rows):
            return {"min_ts": min_ts, "minutes": hours * 60, "cells": [], "max_range_observed": 0}

        minutes, cells, max_range_observed = self._heatmap_cells(rows, min_ts)
        return {"min_ts": min_ts, "minutes": minutes, "cells": cells, "max_range_observed": max_range_observed}

    def query_signal_heatmap(self, hours: int = 24) -> dict:
        """Return signal-time heatmap data from coverage_samples.

        Each cell: [minute_index, dbfs_bucket, distinct_aircraft_count].
        dbfs_bucket is the positive magnitude of readsb dBFS, where
        0 = 0 dBFS (strongest) and larger buckets are weaker. minute_index is
        relative to min_ts.
        """
        now = int(datetime.now(timezone.utc).timestamp())
        cutoff = now - hours * _HEATMAP_HOUR_S
        min_ts = (cutoff // 60) * 60

        rows = self._coverage_heatmap_rows(
            "signal", "signal IS NOT NULL",
            min_ts, now // _HEATMAP_HOUR_S * _HEATMAP_HOUR_S,
        )

        if not len(rows):
            return {"min_ts": min_ts, "minutes": hours * 60, "cells": [], "max_dbfs_bucket": 0}

        heatmap: dict[tuple[int, int], int] = defaultdict(int)
        max_ts = int(rows[-1, 0])
        max_dbfs_bucket = 0
        for minute_ts, raw, count in rows.tolist():
            bucket = _raw_signal_to_dbfs_bucket(raw)
            if bucket is None:
                continue
            heatmap[(minute_ts, bucket)] += count
            max_dbfs_bucket = max(max_dbfs_bucket, bucket)

        minutes = (max_ts - min_ts) // 60 + 1

        cells = [
            [(minute_ts - min_ts) // 60, bucket, cnt]
            for (minute_ts, bucket), cnt in sorted(heatmap.items())
        ]
        return {"min_ts": min_ts, "minutes": minutes, "cells": cells, "max_dbfs_bucket": max_dbfs_bucket}

    def query_skyview_history(self, hours: int = 24) -> dict:
        """Aggregate coverage_samples into azimuth × elevation bins for the Sky View heatmap.

        Returns cells as [az_bin_deg, el_bin_deg, count, avg_signal_raw] sorted by az then el.
        az_bin is the start of a 2° azimuth sector (0–358).
        el_bin is the integer elevation degree (derived from altitude and range).
        """
        import math
        FEET_PER_NM = 6076.115
        cutoff = int((datetime.now(timezone.utc) - timedelta(hours=hours)).timestamp())
        with self._connect() as conn:
            # Pre-aggregate in SQL to avoid fetching millions of individual rows.
            # Group by 2° azimuth bins and coarse altitude/range buckets first.
            rows = conn.execute("""
                SELECT
                    CAST(bearing_deg / 2 AS INTEGER) * 2 AS az_bin,
                    CAST(COALESCE(altitude, 0) / 1000 AS INTEGER) * 1000 AS alt_bin,
                    CAST(range_nm / 5 AS INTEGER) * 5 AS range_bin,
                    AVG(signal) AS avg_signal,
                    COUNT(*) AS cnt
                FROM coverage_samples
                WHERE ts >= ?
                  AND bearing_deg IS NOT NULL
                  AND range_nm IS NOT NULL
                  AND altitude IS NOT NULL
                  AND altitude > 0
                  AND range_nm > 0
                GROUP BY az_bin, alt_bin, range_bin
            """, (cutoff,)).fetchall()

        bins: dict[tuple[int, int], list[int, float]] = {}
        for row in rows:
            az_bin = int(row["az_bin"])
            alt_ft = float(row["alt_bin"])
            range_nm = float(row["range_bin"]) + 2.5   # use midpoint of range bucket
            elev_deg = math.degrees(math.atan2(alt_ft, range_nm * FEET_PER_NM))
            if elev_deg < 0:
                continue
            el_bin = int(elev_deg)
            key = (az_bin, el_bin)
            cnt = int(row["cnt"])
            sig = float(row["avg_signal"]) if row["avg_signal"] is not None else 128.0
            if key in bins:
                prev_cnt, prev_sig = bins[key]
                bins[key] = [prev_cnt + cnt, prev_sig + sig * cnt]
            else:
                bins[key] = [cnt, sig * cnt]

        cells = [
            [az, el, data[0], round(data[1] / data[0]) if data[0] else 128]
            for (az, el), data in sorted(bins.items())
        ]
        return {"hours": hours, "cells": cells}

    def query_skyview_points(self, hours: int = 24) -> dict:
        """Sample across the requested hours, including sparse traffic periods."""
        end = int(datetime.now(timezone.utc).timestamp())
        start = end - hours * 3600
        limit = 20_000
        eligible = """
            FROM coverage_samples WHERE ts BETWEEN ? AND ?
              AND altitude > 0 AND range_nm > 0 AND bearing_deg IS NOT NULL
        """
        fields = "bearing_deg, range_nm, altitude, signal"
        rows = []
        with self._connect() as conn:
            # Keep counts and samples consistent while the writer appends new fixes.
            conn.execute("BEGIN")
            buckets = []
            for hour in range(hours):
                lo = start + hour * 3600
                hi = lo + 3599 if hour < hours - 1 else end
                count, first, last = conn.execute(
                    f"SELECT COUNT(*), MIN(ts), MAX(ts) {eligible}", (lo, hi)
                ).fetchone()
                if count:
                    buckets.append((count, first, last))

            total = sum(bucket[0] for bucket in buckets)
            remaining = limit
            quotas = {}
            # Allocate sparse hours first, sharing unused places among busier hours.
            for index, (count, first, _) in enumerate(sorted(buckets)):
                quota = min(count, remaining // (len(buckets) - index))
                quotas[first] = quota
                remaining -= quota

            for count, first, last in reversed(buckets):
                quota = quotas[first]
                if count <= quota:
                    rows.extend(conn.execute(
                        f"SELECT {fields} {eligible} ORDER BY ts DESC", (first, last)
                    ))
                    continue
                # Keep both time boundaries. Hash the place of the rest in time for a
                # repeatable sample that avoids favouring the same aircraft in
                # repeated bulk writes. LIMIT bounds the sort heap to one quota.
                newest = conn.execute(
                    f"SELECT {fields} {eligible} ORDER BY ts DESC, icao DESC LIMIT 1", (first, last)
                ).fetchone()
                oldest = conn.execute(
                    f"SELECT {fields} {eligible} ORDER BY ts, icao LIMIT 1", (first, last)
                ).fetchone()
                rows.append(newest)
                rows.extend(conn.execute(f"""
                    SELECT {fields}
                    FROM (SELECT {fields}, ROW_NUMBER() OVER (ORDER BY ts, icao) AS n {eligible})
                    WHERE n NOT IN (1, ?)
                    ORDER BY (n * 1103515245) & 2147483647
                    LIMIT ?
                """, (first, last, count, quota - 2)))
                rows.append(oldest)
        points = [[
            round(float(r["bearing_deg"]), 1),
            round(float(r["range_nm"]), 2),
            int(r["altitude"]),
            _raw_signal_to_dbfs(r["signal"]) if r["signal"] is not None else None,
        ] for r in rows]
        return {
            "hours": hours, "points": points, "total": total, "sampled": total > limit,
            "observed_hours": len(buckets),
            "start_ts": start, "end_ts": end,
            "first_ts": buckets[0][1] if buckets else None,
            "last_ts": buckets[-1][2] if buckets else None,
            "receiver_alt_ft": config.RECEIVER_ALT_FT,
        }

    def backup(self, dest_dir: "Path", retain: int) -> "Path":
        """Hot-backup the database to dest_dir/adsb_backup_YYYY-MM-DD.db.

        Uses SQLite's native backup API — safe while the DB is live, and slowed to _BACKUP_BYTES_PER_S.
        Written beside its place and then moved, so a failure leaves the last good file alone.
        Returns the path of the written file.
        Prunes all but the newest `retain` backups; 0 keeps every one.
        """
        with self._backup_lock:
            dest_dir.mkdir(parents=True, exist_ok=True)
            for left in dest_dir.glob("adsb_backup_*.db.part*"):
                left.unlink()  # from a backup that was cut short
            dest_path = dest_dir / f"adsb_backup_{date.today().isoformat()}.db"
            part = dest_path.with_name(dest_path.name + ".part")
            try:
                src  = sqlite3.connect(str(config.DB_PATH))
                try:
                    # One view of the database throughout: without it, every write by the dashboard
                    # between two steps would start the copy again from the first page.
                    src.execute("BEGIN")
                    page_bytes = src.execute("PRAGMA page_size").fetchone()[0]
                    src.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
                    dest = sqlite3.connect(str(part))
                    try:
                        pages = max(1, _BACKUP_STEP_BYTES // page_bytes)
                        src.backup(dest, pages=pages, progress=_paced(part, pages * page_bytes))
                        from mode_ac.backup import include_catalog
                        include_catalog(dest, config.DATA_DIR)
                    finally:
                        dest.close()
                finally:
                    src.close()
                part.replace(dest_path)
            except BaseException:
                part.unlink(missing_ok=True)
                raise

            # Prune: keep only the N most-recent backup files
            backups = sorted(dest_dir.glob("adsb_backup_*.db"))
            for old in backups[:-retain] if retain > 0 else []:
                try:
                    old.unlink()
                except OSError:
                    pass

        log.info("DB backup written to %s", dest_path)
        return dest_path

    def run_backup(self) -> "Path | None":
        """Back up as set in Settings, and note a failure for the Settings page. None when off."""
        dest_dir, retain = self.get_effective_backup_config()
        if dest_dir is None:
            return None
        try:
            written = self.backup(dest_dir, retain)
        except (OSError, sqlite3.Error) as exc:
            reason = f"Cannot write to {dest_dir}: {getattr(exc, 'strerror', None) or exc}"
            self.set_notify_pref("backup_error", json.dumps({"ts": int(time.time()), "reason": reason}))
            raise BackupError(reason) from exc
        self.set_notify_pref("backup_error", "")
        return written

    def set_backup_config(self, path: str, retain: int) -> None:
        """Save where backups go, once the folder has been shown to take a file. Blank turns them off."""
        path = path.strip()
        if path:
            folder = Path(path)
            if not folder.is_absolute():
                raise BackupError("Enter the full path of the folder, starting with /")
            try:
                folder.mkdir(parents=True, exist_ok=True)
                with tempfile.TemporaryFile(dir=folder):
                    pass
            except (FileExistsError, NotADirectoryError) as exc:
                raise BackupError(f"{path} is not a folder") from exc
            except OSError as exc:
                raise BackupError(f"Cannot write to {path}: {exc.strerror or exc}") from exc
        with self._connect() as conn:
            conn.executemany(
                "INSERT INTO notify_prefs (key, value) VALUES (?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                # A failure noted for the old folder says nothing about this one.
                [("backup_path", path), ("backup_retain", str(retain)), ("backup_error", "")],
            )

    def query_needs_enrichment(self, limit: int = 500) -> list[str]:
        """ICAOs with missing operator/registration/type, ordered by most recently seen."""
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT icao FROM aircraft_registry
                WHERE operator IS NULL OR registration IS NULL OR type_code IS NULL
                ORDER BY last_seen DESC
                LIMIT ?
            """, (limit,)).fetchall()
        return [r["icao"] for r in rows]

    def query_all_sighting_counts(self) -> dict[str, int]:
        """Return {icao: sighting_count} for all aircraft in the registry."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT icao, sighting_count FROM aircraft_registry"
            ).fetchall()
        return {r["icao"]: r["sighting_count"] for r in rows}

    def query_sighting_counts_recent(self, days: int = 90) -> dict[str, int]:
        """Return {icao: sighting_count} for aircraft seen in the last N days.
        Much smaller result set than query_all_sighting_counts on mature installs."""
        cutoff = int(time.time()) - days * 86400
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT icao, sighting_count FROM aircraft_registry WHERE last_seen >= ?",
                (cutoff,),
            ).fetchall()
        return {r["icao"]: r["sighting_count"] for r in rows}

    def query_sighting_counts_for_icaos(self, icaos: list[str]) -> dict[str, int]:
        """Return {icao: sighting_count} for the given ICAO list."""
        if not icaos:
            return {}
        placeholders = ','.join('?' * len(icaos))
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT icao, sighting_count FROM aircraft_registry WHERE icao IN ({placeholders})",
                icaos,
            ).fetchall()
        return {r["icao"]: r["sighting_count"] for r in rows}

    def query_status_notifications(self) -> dict:
        """Which alert channels are set up — fast, no table scans.

        Never their addresses: anyone who knows an ntfy topic can read and send its alerts.
        """
        with self._connect() as conn:
            wl_count = conn.execute("SELECT COUNT(*) FROM notify_watchlist").fetchone()[0]
        return {
            "ntfy_enabled":    bool(config.NTFY_URL),
            "email_enabled":   bool(config.NOTIFY_EMAIL_TO),
            "watchlist_count": wl_count,
        }

    @staticmethod
    def _file_bytes(conn: sqlite3.Connection) -> tuple[int, int]:
        """(in use, free) in the database file, which keeps the room of deleted rows for new ones."""
        pages, free, size = (conn.execute(f"PRAGMA {name}").fetchone()[0]
                             for name in ("page_count", "freelist_count", "page_size"))
        return (pages - free) * size, free * size

    def query_status_database(self) -> dict:
        """Size, free room in it, growth and number of aircraft. No scan of the whole file.

        growth: bytes added since a day at most 30 days ago, None until there is one to compare with.
        """
        size = 0
        for suffix in ("", "-wal"):
            try:
                size += os.path.getsize(f"{config.DB_PATH}{suffix}")
            except FileNotFoundError:
                pass
        today = utc_today()
        with self._connect() as conn:
            aircraft = conn.execute("SELECT COUNT(*) FROM aircraft_registry").fetchone()[0]
            used, free = self._file_bytes(conn)
            first = conn.execute(
                "SELECT date, bytes FROM database_sizes WHERE date >= ? AND date < ? ORDER BY date LIMIT 1",
                ((today - timedelta(days=30)).isoformat(), today.isoformat()),
            ).fetchone()
        return {
            "size_bytes": size,
            "free_bytes": free,
            "aircraft": aircraft,
            "growth": first and {
                "bytes": used - first["bytes"],
                "days": (today - date.fromisoformat(first["date"])).days,
            },
        }

    def query_status_storage(self) -> dict:
        """Bytes used by each kind of data, indexes included. Reads every page of the file.

        kinds is None where this SQLite cannot measure tables.
        """
        with self._connect() as conn:
            owners = dict(conn.execute("SELECT name, tbl_name FROM sqlite_schema WHERE type IN ('table', 'index')"))
            try:
                sizes = conn.execute("SELECT name, SUM(pgsize) FROM dbstat GROUP BY name").fetchall()
            except sqlite3.OperationalError as exc:
                if "dbstat" not in str(exc):
                    raise
                return {"kinds": None}
        kinds = dict.fromkeys((*_STORAGE_KINDS, "other"), 0)
        for name, size in sizes:
            kinds[_storage_kind(owners.get(name, name))] += size
        return {"kinds": kinds}

    def query_backup_status(self) -> dict:
        """The backup settings in use, the backups there, and the last failure if none has worked since."""
        backup_path, backup_retain = self.get_effective_backup_config()
        if not backup_path:
            return {"enabled": False, "path": None, "retain": backup_retain, "files": [], "last_error": None}

        files = []
        for backup in sorted(backup_path.glob("adsb_backup_*.db"), reverse=True):
            try:
                info = backup.stat()
            except OSError:
                continue  # A concurrent backup can prune the file.
            files.append({
                "name": backup.name,
                "size_bytes": info.st_size,
                "date": backup.name[12:22],  # YYYY-MM-DD from filename
                "ts": int(info.st_mtime),
            })
        with self._connect() as conn:
            row = conn.execute("SELECT value FROM notify_prefs WHERE key = 'backup_error'").fetchone()
        return {"enabled": True, "path": str(backup_path), "retain": backup_retain, "files": files,
                "last_error": json.loads(row["value"]) if row and row["value"] else None}

    # ------------------------------------------------------------------
    # Notification prefs and watchlist
    # ------------------------------------------------------------------

    def get_notify_prefs(self) -> dict:
        """Return all notification preferences as a dict. Missing keys get defaults."""
        with self._connect() as conn:
            rows = conn.execute("SELECT key, value FROM notify_prefs").fetchall()
        prefs = {r["key"]: r["value"] for r in rows}
        switches = {
            "notify_emergency":   config.NOTIFY_EMERGENCY,
            "notify_acas":        config.NOTIFY_ACAS,
            "notify_military":    config.NOTIFY_MILITARY,
            "notify_interesting": config.NOTIFY_INTERESTING,
        }
        return {
            **{key: prefs.get(key, "true" if on else "false") for key, on in switches.items()},
            "military_max_range_nm":    prefs.get("military_max_range_nm",    ""),
            "interesting_max_range_nm": prefs.get("interesting_max_range_nm", ""),
            "acas_max_range_nm":        prefs.get("acas_max_range_nm",        ""),
            "backup_path":   prefs.get("backup_path",   str(config.BACKUP_PATH) if config.BACKUP_PATH else ""),
            "backup_retain": prefs.get("backup_retain", str(config.BACKUP_RETAIN)),
        }

    def get_effective_backup_config(self) -> "tuple[Path | None, int]":
        """Return (folder, number to keep). What is saved in Settings goes before the env vars,
        so a blank folder saved there turns backups off."""
        prefs = self.get_notify_prefs()
        path_str = prefs.get("backup_path", "").strip()
        retain_str = prefs.get("backup_retain", "").strip()
        path = Path(path_str) if path_str else None
        try:
            retain = int(retain_str) if retain_str else config.BACKUP_RETAIN
        except ValueError:
            retain = config.BACKUP_RETAIN
        return path, retain

    def get_radar_fit_as_soon_as_eligible(self) -> bool:
        """Saved opt-in; a missing or invalid stored preference defaults off."""
        with self._connect() as conn:
            row = conn.execute("SELECT value FROM notify_prefs WHERE key = ?", ("radar_fit_as_soon_as_eligible",)).fetchone()
        return row is not None and row["value"] == "true"

    def set_radar_fit_as_soon_as_eligible(self, enabled: bool) -> None:
        self.set_notify_pref("radar_fit_as_soon_as_eligible", "true" if enabled else "false")

    def get_saved_setting(self, key: str) -> "str | None":
        """What Settings saved under this key; None if it never did."""
        with self._connect() as conn:
            row = conn.execute("SELECT value FROM notify_prefs WHERE key = ?", (key,)).fetchone()
        return row["value"] if row else None

    def get_localise_enabled(self) -> bool:
        """The switch in Settings. Aircraft location is on until it is switched off there."""
        return self.get_saved_setting("localise_enabled") in (None, "true")

    def set_localise_enabled(self, enabled: bool) -> None:
        self.set_notify_pref("localise_enabled", "true" if enabled else "false")

    def get_pulse_places_enabled(self) -> bool:
        """The switch in Settings: radars without a pin stand where their pulses put them. On until switched off there."""
        return self.get_saved_setting("pulse_places_enabled") in (None, "true")

    def set_pulse_places_enabled(self, enabled: bool) -> None:
        self.set_notify_pref("pulse_places_enabled", "true" if enabled else "false")

    def save_settings(self, values: dict[str, str]) -> None:
        """Save several settings, all or none."""
        with self._connect() as conn:
            conn.executemany(
                "INSERT INTO notify_prefs (key, value) VALUES (?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value", list(values.items()))

    def delete_setting(self, key: str) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM notify_prefs WHERE key = ?", (key,))

    def has_aircraft(self) -> bool:
        with self._connect() as conn:
            return conn.execute("SELECT 1 FROM aircraft_registry LIMIT 1").fetchone() is not None

    def can_write(self) -> bool:
        """Whether the database takes writes now. Leaves nothing behind."""
        try:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute("INSERT OR REPLACE INTO notify_prefs (key, value) VALUES ('ready_check', '')")
                conn.rollback()
            return True
        except sqlite3.Error:
            return False

    def set_notify_pref(self, key: str, value: str) -> None:
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO notify_prefs (key, value) VALUES (?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, value),
            )

    def get_notify_watchlist(self) -> list[dict]:
        """Return watchlist joined with aircraft_registry for display."""
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT w.icao, w.label, w.max_range_nm, w.added_ts,
                       r.registration, r.type_code, r.operator, r.country
                FROM notify_watchlist w
                LEFT JOIN aircraft_registry r ON w.icao = r.icao
                ORDER BY w.added_ts DESC
            """).fetchall()
        return [dict(r) for r in rows]

    def is_watched(self, icao: str) -> bool:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM notify_watchlist WHERE icao=?", (icao,)
            ).fetchone()
        return row is not None

    def add_to_watchlist(self, icao: str, label: str | None,
                         max_range_nm: float | None) -> None:
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO notify_watchlist (icao, label, max_range_nm, added_ts) "
                "VALUES (?,?,?,?) ON CONFLICT(icao) DO UPDATE SET "
                "label=excluded.label, max_range_nm=excluded.max_range_nm",
                (icao, label, max_range_nm, int(__import__('time').time())),
            )

    def remove_from_watchlist(self, icao: str) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM notify_watchlist WHERE icao=?", (icao,))

    # ------------------------------------------------------------------
    # Cast config + rules
    # ------------------------------------------------------------------

    def get_cast_config(self) -> dict:
        with self._connect() as conn:
            rows = conn.execute("SELECT key, value FROM cast_config").fetchall()
        return {r["key"]: r["value"] for r in rows}

    def set_cast_config(self, key: str, value: str) -> None:
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO cast_config (key, value) VALUES (?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, value),
            )

    def get_cast_rules(self) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT id, match_type, match_value, max_range_nm, max_altitude_ft, enabled "
                "FROM cast_rules ORDER BY id"
            ).fetchall()
        return [dict(r) for r in rows]

    def add_cast_rule(self, match_type: str, match_value: str | None,
                      max_range_nm: float | None,
                      max_altitude_ft: int | None) -> int:
        with self._connect() as conn:
            cur = conn.execute(
                "INSERT INTO cast_rules (match_type, match_value, max_range_nm, max_altitude_ft) "
                "VALUES (?,?,?,?)",
                (match_type, match_value, max_range_nm, max_altitude_ft),
            )
        return cur.lastrowid

    def update_cast_rule(self, rule_id: int, match_type: str,
                         match_value: str | None, max_range_nm: float | None,
                         max_altitude_ft: int | None, enabled: bool) -> None:
        with self._connect() as conn:
            conn.execute(
                "UPDATE cast_rules SET match_type=?, match_value=?, "
                "max_range_nm=?, max_altitude_ft=?, enabled=? WHERE id=?",
                (match_type, match_value, max_range_nm, max_altitude_ft, int(enabled), rule_id),
            )

    def delete_cast_rule(self, rule_id: int) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM cast_rules WHERE id=?", (rule_id,))

    # ------------------------------------------------------------------
    # Visit log
    # ------------------------------------------------------------------

    def write_visits(self, visits: list[tuple]) -> list[int]:
        """Insert completed visit records. Each tuple: (icao, start_ts, end_ts,
        callsign, squawk, max_altitude, msg_count). Returns inserted row IDs."""
        def _write() -> list[int]:
            with self._connect() as conn:
                conn.executemany(
                    "INSERT INTO visits "
                    "(icao, start_ts, end_ts, callsign, squawk, max_altitude, msg_count) "
                    "VALUES (?,?,?,?,?,?,?)",
                    visits,
                )
                last_id = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
                conn.executemany("DELETE FROM open_visits WHERE icao = ? AND start_ts = ?", (v[:2] for v in visits))
                if last_id is None:
                    return []
                first_id = last_id - len(visits) + 1
                return list(range(first_id, last_id + 1))

        return self._run_with_lock_retry("write_visits", _write)

    def save_open_visits(self, visits: list[tuple]) -> None:
        """Replace the saved visits under way; rows as for write_visits."""
        with self._connect() as conn:
            conn.execute("DELETE FROM open_visits")
            conn.executemany("INSERT OR REPLACE INTO open_visits VALUES (?,?,?,?,?,?,?)", visits)

    def recover_open_visits(self) -> int:
        """Turn visits that were under way when the last run was cut off into ordinary ones. Returns how many.

        One that ended just before the cut can be in both tables, and is then left out.
        Only for the start, before new ones are saved.
        """
        with self._connect() as conn:
            found = conn.execute("""
                INSERT INTO visits (icao, start_ts, end_ts, callsign, squawk, max_altitude, msg_count)
                SELECT icao, start_ts, end_ts, callsign, squawk, max_altitude, msg_count FROM open_visits AS o
                WHERE NOT EXISTS (SELECT 1 FROM visits AS v
                                  WHERE v.icao = o.icao AND v.start_ts <= o.start_ts AND v.end_ts >= o.end_ts)
                ORDER BY start_ts
            """).rowcount
            conn.execute("DELETE FROM open_visits")
        return found

    def update_visit_route(self, visit_id: int, origin_icao: str | None,
                           dest_icao: str | None) -> None:
        def _write() -> None:
            with self._connect() as conn:
                conn.execute(
                    "UPDATE visits SET origin_icao=?, dest_icao=? WHERE id=?",
                    (origin_icao, dest_icao, visit_id),
                )

        self._run_with_lock_retry("update_visit_route", _write)

    def visits_without_route(self, since_ts: int) -> list[tuple[int, str]]:
        """(id, callsign) of visits begun since then that have no route, newest first."""
        return [tuple(r) for r in self._connect().execute("""
            SELECT id, callsign FROM visits
            WHERE start_ts >= ? AND callsign IS NOT NULL
              AND origin_icao IS NULL AND dest_icao IS NULL ORDER BY id DESC
        """, (since_ts,))]

    def merge_short_visits(self, max_gap_secs: int = 600) -> int:
        """Merge adjacent visits for the same ICAO that were likely split by a backend
        restart or brief signal loss.

        Two visits are merged when:
        - Same ICAO
        - Gap between end_ts and next start_ts < max_gap_secs
        - Callsigns are compatible: same value, or at least one is null/empty

        Merged record keeps: earliest start_ts, latest end_ts, non-null callsign,
        summed msg_count, highest max_altitude, origin_icao from the earlier visit,
        dest_icao from the later visit.

        Returns the number of rows deleted (absorbed into their predecessor).
        """
        with self._connect() as conn:
            # Visits are kept for ever, so pick out the few aircraft with two visits this
            # close first; the index on (icao, start_ts, id, end_ts) answers that alone.
            icaos = [r[0] for r in conn.execute("""
                SELECT DISTINCT icao FROM (
                    SELECT icao, start_ts,
                           LAG(end_ts) OVER (PARTITION BY icao ORDER BY start_ts, id) AS previous_end
                    FROM visits
                ) WHERE start_ts - previous_end < ?
            """, (max_gap_secs,))]
        if not icaos:
            return 0

        with self._connect() as conn:
            # Read and write under one lock, so a route saved meanwhile is not lost.
            conn.execute("BEGIN IMMEDIATE")
            by_icao = {
                icao: [dict(row) for row in conn.execute("""
                    SELECT id, icao, start_ts, end_ts, callsign, squawk,
                           max_altitude, msg_count, origin_icao, dest_icao
                    FROM visits WHERE icao = ? ORDER BY start_ts, id
                """, (icao,))]
                for icao in icaos
            }
            updates, deletes = _collect_visit_merges(by_icao, max_gap_secs)
            conn.executemany("""
                UPDATE visits
                SET end_ts=?, callsign=?, squawk=?, max_altitude=?,
                    msg_count=?, origin_icao=?, dest_icao=?
                WHERE id=?
            """, updates)
            conn.executemany("DELETE FROM visits WHERE id = ?", ((i,) for i in deletes))

        return len(deletes)

    def query_visits(self, icao: str, limit: int = 20, offset: int = 0) -> list[dict]:
        """Return visit records for an aircraft, newest first."""
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT id, icao, start_ts, end_ts, callsign, squawk,
                       max_altitude, msg_count, origin_icao, dest_icao
                FROM visits
                WHERE icao = ?
                ORDER BY start_ts DESC, id DESC
                LIMIT ? OFFSET ?
            """, (icao.upper(), limit, offset)).fetchall()
        return [dict(r) for r in rows]

    def query_visit(self, icao: str, visit_id: int) -> dict | None:
        with self._connect() as conn:
            row = conn.execute("SELECT id, start_ts, end_ts FROM visits WHERE id = ? AND icao = ?",
                               (visit_id, icao.upper())).fetchone()
        return dict(row) if row else None

    def query_visit_track(self, icao: str, start_ts: int, end_ts: int,
                          receiver_lat: float, receiver_lon: float) -> list[dict]:
        """Return lat/lon track points reconstructed from coverage_samples bearing/range."""
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT ts, bearing_deg, range_nm, altitude
                FROM coverage_samples
                WHERE icao = ? AND ts BETWEEN ? AND ?
                  AND bearing_deg IS NOT NULL AND range_nm IS NOT NULL AND range_nm > 0
                ORDER BY ts
            """, (icao.upper(), start_ts, end_ts)).fetchall()

        R = 6371.0  # km
        lat1 = math.radians(receiver_lat)
        lon1 = math.radians(receiver_lon)
        points = []
        for row in rows:
            bearing = math.radians(row["bearing_deg"])
            d = row["range_nm"] * 1.852 / R  # nm → km → radians
            lat2 = math.asin(
                math.sin(lat1) * math.cos(d)
                + math.cos(lat1) * math.sin(d) * math.cos(bearing)
            )
            lon2 = lon1 + math.atan2(
                math.sin(bearing) * math.sin(d) * math.cos(lat1),
                math.cos(d) - math.sin(lat1) * math.sin(lat2),
            )
            points.append({
                "ts":       row["ts"],
                "lat":      round(math.degrees(lat2), 5),
                "lon":      round(math.degrees(lon2), 5),
                "altitude": row["altitude"],
            })
        return points


    # ------------------------------------------------------------------
    # Radar IID persistence
    # ------------------------------------------------------------------

    def set_radar_iid_pin(self, iid: int, lat: float | None, lon: float | None, note: str | None,
                          updated_ts: float | None) -> None:
        """Set or clear (lat None) a code's copy of its radar's pin, touching only those columns. The
        copy is what _adopt_code_pins reads at start, so it must follow the radars' pins."""
        def _write() -> None:
            with self._connect() as conn:
                conn.execute(
                    """
                    INSERT INTO radar_iids (iid, manual_lat, manual_lon, manual_note, manual_updated_ts)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(iid) DO UPDATE SET
                        manual_lat = excluded.manual_lat,
                        manual_lon = excluded.manual_lon,
                        manual_note = excluded.manual_note,
                        manual_updated_ts = excluded.manual_updated_ts
                    """,
                    (iid, lat, lon, note, updated_ts),
                )

        self._run_with_lock_retry("set_radar_iid_pin", _write)

    def load_radar_iids(self) -> list[dict]:
        """Load all persisted RadarIID rows."""
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM radar_iids").fetchall()
        return [dict(r) for r in rows]

    _RADAR_TRACK_COLUMNS = (
        "iid", "number", "period_s", "lat", "lon", "spread_km", "fits", "first_seen", "last_seen", "recent_fits",
        "pin_lat", "pin_lon", "pin_note", "fingerprint", "pattern", "place_history",
    )

    def save_radar_tracks(self, rows: list[dict], dropped_ids: list[int]) -> list[int]:
        """Insert or update radars and delete dropped ones together. Returns each row's id."""
        columns = self._RADAR_TRACK_COLUMNS
        insert = f"INSERT INTO radar_tracks ({', '.join(columns)}) VALUES ({', '.join('?' * len(columns))})"
        update = f"UPDATE radar_tracks SET {', '.join(f'{c} = ?' for c in columns)} WHERE id = ?"

        def _write() -> list[int]:
            ids = []
            with self._connect() as conn:
                for row in rows:
                    values = [row.get(c) if c == "place_history" else row[c] for c in columns]
                    if row["id"] is None:
                        ids.append(conn.execute(insert, values).lastrowid)
                    else:
                        conn.execute(update, [*values, row["id"]])
                        ids.append(row["id"])
                    fit_comparison.record(conn, ids[-1], row.get("comparison", ()))
                    if joined := row.get("joined"):
                        for gone, samples in joined:
                            fit_comparison.record(conn, gone, samples)
                        fit_comparison.join(conn, ids[-1], [gone for gone, _ in joined], row["fits"])
                conn.executemany("DELETE FROM radar_tracks WHERE id = ?", [(i,) for i in dropped_ids])
                fit_comparison.drop(conn, dropped_ids)
            return ids
        ids = self._run_with_lock_retry("save_radar_tracks", _write)
        # The authoritative save is complete. Expensive estimates run outside
        # the transaction, and unfinished prefixes can resume on the next save.
        try:
            stale = {*dropped_ids, *(row["id"] for row in rows if row.get("joined"))}
            for key in [key for key in self._fit_series if key[0] in stale]:
                del self._fit_series[key]
            fit_comparison.advance(self._connect(), self._fit_series)
        except Exception:
            log.exception("Radar fit comparison deferred until the next save")
        return ids

    def save_locate_checks(self, rows: list[dict]) -> None:
        with self._connect() as conn:
            locate_record.save(conn, rows)

    def save_pulse_sequences(self, rows: list[dict], without=()) -> None:
        with self._connect() as conn:
            pulse_record.save(conn, rows, without)

    def pulse_sequences(self) -> list[dict]:
        return pulse_record.load(self._connect())

    def save_radar_pulse_blocks(self, rows: list[dict]) -> None:
        with self._connect() as conn:
            pulse_place_record.save(conn, rows)

    def radar_pulse_blocks(self, receiver: tuple[float, float]) -> list[dict]:
        return pulse_place_record.load(self._connect(), receiver)

    def radar_pulse_places(self, receiver: tuple[float, float]) -> dict[int, dict]:
        """Where each radar's pulses put it, or why nowhere (pulse_place.places). A quarter of a second for 30 radars."""
        return pulse_place.places(self.radar_pulse_blocks(receiver))[0]

    def save_radar_pair_blocks(self, rows: list[dict]) -> None:
        with self._connect() as conn:
            pair_place_record.save(conn, rows)

    def radar_pair_places(self, receiver: tuple[float, float]) -> dict[int, dict]:
        """Where the pulses it shares put each radar, or why nowhere (pair_place.places), with ``day_before``: what its
        blocks at least a day older than the newest of all said, and ``day_since``: what those since then say alone. Each only
        if they gave a place. None at all while too few radars tell where the receiver is:
        one entered wrongly would move them all."""
        blocks = pair_place_record.load(self._connect(), receiver)
        answers, off = pair_place.places(blocks)
        if not off["radars"]:
            return {}
        cut = blocks[-1]["ts"] - 86400
        before, off = pair_place.places([b for b in blocks if b["ts"] <= cut])
        since, now_off = pair_place.places([b for b in blocks if b["ts"] > cut])
        for radar_id, answer in answers.items():
            if "lat" in answer:
                both = before.get(radar_id, {}), since.get(radar_id, {})
                a_day = (off["radars"] and now_off["radars"] and all("lat" in a for a in both)
                         and both[1]["ts"] - both[0]["ts"] >= 86400)
                for name, a in zip(("day_before", "day_since"), both):
                    answer[name] = {k: a[k] for k in ("lat", "lon", "error_km")} if a_day else None
        return answers

    def save_wind(self, ts: int, cells: list[tuple], model) -> None:
        with self._connect() as conn:
            wind_record.save(conn, ts, cells, model)

    def load_wind_model(self):
        return wind_record.load(self._connect())

    def clear_wind_model(self) -> None:
        with self._connect() as conn:
            wind_record.clear_learned(conn)

    def wind_times(self) -> list[int]:
        return wind_record.times(self._connect())

    def wind_cells(self, ts: int | None) -> tuple[int | None, list[dict]]:
        return wind_record.cells(self._connect(), ts)

    def save_gps(self, drops: list[tuple], hours: list[tuple]) -> None:
        with self._connect() as conn:
            gps_record.save(conn, drops, hours)

    def load_gps(self, now: float) -> tuple:
        return gps_record.load(self._connect(), now)

    def gps_events(self, start: float, end: float) -> tuple[int | None, list[dict]]:
        return gps_record.events(self._connect(), start, end)

    def save_mlat_delays(self, delays: dict[str, tuple[float, float]]) -> None:
        with self._connect() as conn:
            mlat_delay_record.save(conn, delays)

    def load_mlat_delays(self) -> dict[str, tuple[float, float]]:
        return mlat_delay_record.load(self._connect())

    def locate_accuracy(self, source: str, hours: int, height: str | None, latest_version: bool) -> dict:
        return locate_record.accuracy(self._connect(), source, hours, height, latest_version)

    def radar_fit_comparison(self, track_id: int, hours: int, reference: tuple | None,
                             recent: bool = False) -> dict:
        return fit_comparison.history(self._connect(), track_id, hours, reference, recent)

    def radar_estimated_positions(self) -> list[dict]:
        return fit_comparison.latest_positions(self._connect())

    def insert_radar_events(self, events: list[dict]) -> None:
        """Store radar change-history events (radar/history.py); detail is kept as JSON."""
        if not events:
            return
        rows = [(e["ts"], e["radar_id"], e["iid"], e["number"], e["kind"], json.dumps(e["detail"])) for e in events]

        def _write() -> None:
            with self._connect() as conn:
                conn.executemany(
                    "INSERT INTO radar_events (ts, radar_id, iid, number, kind, detail) VALUES (?, ?, ?, ?, ?, ?)", rows,
                )
        self._run_with_lock_retry("insert_radar_events", _write)

    def load_radar_events(self, since: float | None = None, radar_id: int | None = None, limit: int = 200) -> list[dict]:
        """Radar change-history events, newest first. With radar_id, that radar's own only."""
        where, args = [], []
        if since is not None:
            where.append("ts >= ?")
            args.append(since)
        if radar_id is not None:
            where.append("radar_id = ?")
            args.append(radar_id)
        clause = f"WHERE {' AND '.join(where)}" if where else ""
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT id, ts, radar_id, iid, number, kind, detail FROM radar_events {clause} ORDER BY ts DESC, id DESC LIMIT ?",
                [*args, limit],
            ).fetchall()
        return [{**dict(row), "detail": json.loads(row["detail"])} for row in rows]

    def load_radar_tracks(self) -> list[dict]:
        """The saved radars, each with the times it was found (``found``)."""
        with self._connect() as conn:
            found = fit_comparison.found_times(conn)
            return [{**dict(row), "found": found.get(row["id"], [])}
                    for row in conn.execute("SELECT * FROM radar_tracks ORDER BY id")]


# Module-level singleton. A new version's first start copies the database before it changes it.
pre_update.before_open()
startup_phase.report("Preparing the database")
stats_db = StatsDB()
startup_phase.report("Loading")

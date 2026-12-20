"""Sparse localiser survey counts. Only the offline importer reads aircraft identifiers.

Exposure belongs to a run and UTC minute, regardless of how many strata were
sampled. One cell counts aircraft-windows, never individual replies as attempts.
A missing stratum is unsupported. It is not a cell with zero successes.
"""
import csv
import json
import math
import sqlite3
from bisect import bisect_left
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo


SPAN_SECONDS = (1, 2, 5, 10)
ERROR_BOUNDS_M = (100, 250, 500, 1000, 2000, 5000, 10000, 20000, 50000)
_REASONS = frozenset({
    "unlisted", "no_spacing", "sole_listing", "missing_pattern", "lookalike",
    "no_clear_match", "period_conflict", "truncated", "no_recent_sample",
    "no_usable_phase", "used", "candidate_limit", "too_many_candidates",
    "invalid_burst", "duplicate_identity", "late_or_duplicate", "rotation_conflict",
    "tentative_competitor", "no_lane", "no_sync", "holdover", "strict_gate_failed",
    "stale_sync", "residual", "quality_below_threshold", "rejects_most_frames",
    "refinement_out_of_bounds", "origin_changed", "no_geographic_phase",
    "period_disagrees_with_df",
})


def ensure_survey_schema(conn: sqlite3.Connection) -> None:
    """Add tables without committing the caller's migration or touching old calibration."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS localise_runs (
            id INTEGER PRIMARY KEY, accounting_version INTEGER NOT NULL,
            catalogue TEXT NOT NULL, algorithm TEXT NOT NULL, policy TEXT NOT NULL,
            population TEXT NOT NULL, timezone TEXT NOT NULL, error_bounds_m TEXT NOT NULL,
            start_utc REAL NOT NULL, end_utc REAL NOT NULL, distinct_aircraft INTEGER NOT NULL
        )""")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS localise_exposure (
            run_id INTEGER NOT NULL REFERENCES localise_runs(id),
            minute_utc INTEGER NOT NULL, duration_s REAL NOT NULL,
            local_hour INTEGER NOT NULL, offset_s INTEGER NOT NULL,
            received_replies INTEGER, targets INTEGER NOT NULL, skipped INTEGER NOT NULL,
            status TEXT NOT NULL, active_aircraft INTEGER, positioned_aircraft INTEGER,
            active_radars INTEGER, synced_radars INTEGER, independent_sites INTEGER,
            median_sync_age_s REAL, received_bursts INTEGER, dropped INTEGER,
            PRIMARY KEY (run_id, minute_utc)
        ) WITHOUT ROWID""")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS localise_cells (
            run_id INTEGER NOT NULL, minute_utc INTEGER NOT NULL,
            region INTEGER NOT NULL, altitude_band INTEGER NOT NULL,
            range_band INTEGER NOT NULL, traffic_band INTEGER NOT NULL,
            counts TEXT NOT NULL, error_histogram TEXT NOT NULL,
            FOREIGN KEY (run_id, minute_utc) REFERENCES localise_exposure(run_id, minute_utc),
            PRIMARY KEY (run_id, minute_utc, region, altitude_band, range_band, traffic_band)
        ) WITHOUT ROWID""")


@dataclass(frozen=True)
class SurveyRun:
    catalogue: str
    algorithm: str
    policy: str
    population: str
    timezone: str = "Europe/London"


@dataclass(frozen=True)
class Conditions:
    """Independent receiver telemetry. Missing values are unknown, never derived from target rows."""
    active_aircraft: int | None = None
    positioned_aircraft: int | None = None
    active_radars: int | None = None
    synced_radars: int | None = None
    independent_sites: int | None = None
    median_sync_age_s: float | None = None
    received_bursts: int | None = None
    dropped: int | None = None


@dataclass(frozen=True)
class Stratum:
    """Coarse bucket indices only. -1 denotes unavailable input, including Phase 2 geography."""
    region: int = -1
    altitude_band: int = -1
    range_band: int = -1
    traffic_band: int = -1


class SurveyCounts:
    """Mergeable integer counts. Bin upper edges are inclusive, last bin overflows."""

    def __init__(self):
        self.counts = Counter()
        self.errors = [0] * (len(ERROR_BOUNDS_M) + 1)

    def observation(self, replies: int, reasons: dict[str, int], span2: float | None,
                    span3: float | None) -> None:
        """Legacy Phase 2 CSVs reported attribution via two specific phase failures."""
        used = reasons.get("used", 0)
        attributed = used + reasons.get("no_recent_sample", 0) + reasons.get("no_usable_phase", 0)
        self.decision_window(replies=replies, attributed=attributed, used=used,
                             rejections={k: n for k, n in reasons.items() if k != "used"},
                             span2=span2, span3=span3)

    def decision_window(self, *, replies: int, attributed: int, used: int,
                        rejections: dict[str, int], span2: float | None = None,
                        span3: float | None = None) -> None:
        """Add a reduced aircraft-window. Count radar_id > 0 independently of usable.

        Each rejected burst contributes one reason, including post-attribution
        failures. Unknown worker labels cannot become unbounded or identifying keys.
        """
        if ("used" in rejections or any(type(n) is not int or n < 0
                for n in (replies, attributed, used, *rejections.values()))):
            raise ValueError("invalid survey counters")
        bursts = used + sum(rejections.values())
        if replies < 1 or not used <= attributed <= bursts:
            raise ValueError("invalid survey counters")
        if any(s is not None and (not math.isfinite(s) or s < 0) for s in (span2, span3)):
            raise ValueError("invalid observation span")
        for n, span in ((2, span2), (3, span3)):
            if span is not None:
                for seconds in SPAN_SECONDS:
                    self.counts[f"{n}_sites_{seconds}s"] += span <= seconds
        self.counts.update(heard=1, replies=replies, bursts=bursts, closed=int(bursts > 0),
                           attributed=int(attributed > 0), attributed_bursts=attributed,
                           one_site=int(used > 0), used_bursts=used)
        for reason, count in rejections.items():
            self.counts[reason if reason in _REASONS else "other_rejection"] += count

    def outcome(self, *, fixed: bool, error_m: float | None = None) -> None:
        """Count a scored or unscorable attempt separately from observation availability."""
        if error_m is not None:
            if not fixed or not math.isfinite(error_m) or error_m < 0:
                raise ValueError("invalid position error")
            self.errors[bisect_left(ERROR_BOUNDS_M, error_m)] += 1
        self.counts.update(attempted=1, fixed=int(fixed), unscorable=int(fixed and error_m is None))

    def merge(self, other: "SurveyCounts") -> None:
        self.errors = [a + b for a, b in zip(self.errors, other.errors, strict=True)]
        self.counts.update(other.counts)

    def rates(self, minimum: int) -> dict:
        if minimum < 1:
            raise ValueError("minimum support must be positive")
        n = self.counts["heard"]
        attempted = self.counts["attempted"]
        return {
            "windows": n, "attempts": attempted, "scored": sum(self.errors),
            "bearing_rate": self.counts["one_site"] / n if n >= minimum else None,
            "fix_rate": self.counts["fixed"] / attempted if attempted >= minimum else None,
            "error_bins": list(self.errors) if sum(self.errors) >= minimum else None,
        }


def save_run(conn: sqlite3.Connection, run: SurveyRun, start: float, end: float,
             distinct_aircraft: int, cells: dict[tuple[int, Stratum], SurveyCounts],
             received: dict[int, int], *, skipped: dict[int, int] | None = None,
             offline: set[int] | None = None, conditions: dict[int, Conditions] | None = None) -> int:
    """Persist one run atomically. All minute keys are Unix seconds at UTC minute start.

    Missing receiver evidence is unknown. Only explicit health evidence marks an outage.
    A time bin can contain some attempts alongside budget skips.
    """
    tz = ZoneInfo(run.timezone)
    skipped, offline = skipped or {}, offline or set()
    conditions = conditions or {}
    if not start < end or distinct_aircraft < 0:
        raise ValueError("invalid run bounds")
    minutes = range(math.floor(start / 60) * 60, math.ceil(end / 60) * 60, 60)
    targets = Counter()
    for (minute, _), cell in cells.items():
        targets[minute] += cell.counts["heard"]
    for minute in targets.keys() | received.keys() | skipped.keys() | offline | conditions.keys():
        if minute not in minutes or received.get(minute, 0) < 0 or skipped.get(minute, 0) < 0:
            raise ValueError("invalid exposure")
        if (targets[minute] or skipped.get(minute) or received.get(minute)) and minute in offline:
            raise ValueError("offline interval has activity")
        if targets[minute] and not received.get(minute):
            raise ValueError("target without receiver exposure")
    with conn:
        run_id = conn.execute("""
            INSERT INTO localise_runs
            (accounting_version,catalogue,algorithm,policy,population,timezone,error_bounds_m,
             start_utc,end_utc,distinct_aircraft) VALUES(1,?,?,?,?,?,?,?,?,?)""",
            (run.catalogue, run.algorithm, run.policy, run.population, run.timezone,
             json.dumps(ERROR_BOUNDS_M), start, end, distinct_aircraft)).lastrowid
        for minute in minutes:
            local = datetime.fromtimestamp(minute, tz)
            duration = min(end, minute + 60) - max(start, minute)
            skip = skipped.get(minute, 0)
            if minute in offline:
                status = "offline"
            elif targets[minute]:
                status = "sampled"
            elif skip:
                status = "budget_skip"
            elif minute in received:
                status = "no_targets"
            else:
                status = "no_input"
            state = conditions.get(minute, Conditions())
            metrics = (state.active_aircraft, state.positioned_aircraft, state.active_radars,
                       state.synced_radars, state.independent_sites, state.median_sync_age_s,
                       state.received_bursts, state.dropped)
            if any(v is not None and (not math.isfinite(v) or v < 0) for v in metrics):
                raise ValueError("invalid receiver telemetry")
            conn.execute("INSERT INTO localise_exposure VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                         (run_id, minute, duration, local.hour, int(local.utcoffset().total_seconds()),
                          received.get(minute), targets[minute], skip, status, *metrics))
        conn.executemany("INSERT INTO localise_cells VALUES (?,?,?,?,?,?,?,?)", (
            (run_id, minute, key.region, key.altitude_band, key.range_band, key.traffic_band,
             json.dumps(cell.counts), json.dumps(cell.errors))
            for (minute, key), cell in cells.items()
        ))
    return run_id


def rollup(conn: sqlite3.Connection, run_ids: list[int]) -> dict[tuple[int, int, Stratum], SurveyCounts]:
    """Combine compatible sessions by local hour, UTC offset and observed strata only."""
    result = defaultdict(SurveyCounts)
    signature = None
    for run_id in set(run_ids):
        metadata = conn.execute("""
            SELECT accounting_version,catalogue,algorithm,policy,population,timezone,error_bounds_m
            FROM localise_runs WHERE id=?""", (run_id,)).fetchone()
        if metadata is None:
            raise ValueError("unknown run")
        if (metadata[0] != 1 or tuple(json.loads(metadata[6])) != ERROR_BOUNDS_M or
                signature is not None and tuple(metadata) != signature):
            raise ValueError("incompatible survey runs")
        signature = tuple(metadata)
        for hour, offset, region, altitude, distance, traffic, counts, errors in conn.execute("""
            SELECT local_hour,offset_s,region,altitude_band,range_band,traffic_band,counts,error_histogram
            FROM localise_cells JOIN localise_exposure USING(run_id,minute_utc)
            WHERE run_id=?""", (run_id,)):
            cell = SurveyCounts()
            cell.counts.update(json.loads(counts))
            cell.errors = json.loads(errors)
            result[hour, offset, Stratum(region, altitude, distance, traffic)].merge(cell)
    return dict(result)


def import_phase2(conn: sqlite3.Connection, run: SurveyRun, report: Path, replay: Path) -> int:
    """Reconstruct quiet minutes from DF11 timestamps. Never load raw truth or save addresses."""
    meta = json.loads(report.read_text())
    start, end = (datetime.fromisoformat(meta[key]).timestamp() for key in ("start_utc", "last_reply_utc"))
    received = Counter()
    with replay.open() as stream:
        for line in stream:
            if line.startswith("r,"):
                wall = float(line.split(",", 2)[1])
                if start <= wall <= end:
                    received[int(wall // 60) * 60] += 1
    cells = defaultdict(SurveyCounts)
    seen = set()
    with report.with_suffix(".windows.csv").open() as stream:
        for row in csv.DictReader(stream):
            minute = int(datetime.fromisoformat(row["utc_minute"]).timestamp())
            seen.add(row["icao"])
            traffic = row["median_positioned"]
            band = sum(float(traffic) >= n for n in (25, 50, 100, 150)) if traffic else -1
            cells[minute, Stratum(traffic_band=band)].observation(
                int(row["replies"]), json.loads(row["reasons"]),
                *(float(row[k]) if row[k] else None for k in ("min_2_site_span_s", "min_3_site_span_s")))
    total = SurveyCounts()
    for cell in cells.values():
        total.merge(cell)
    expected = meta["session"]
    checks = {**expected["windows"], **expected["rejections"]}
    for key in ("replies", "bursts", "attributed_bursts", "used_bursts"):
        checks[key] = expected[key]
    if len(seen) != expected["aircraft"]["heard"] or any(total.counts[k] != v for k, v in checks.items()):
        raise ValueError("window rows disagree with survey summary")
    return save_run(conn, run, start, end, len(seen), cells, received)

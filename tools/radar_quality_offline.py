#!/usr/bin/env python3
"""Summarise normalized, offline civilian cooperative ADS-B quality evidence."""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from itertools import pairwise
import json
import math
import re
from statistics import median
import sys
from typing import Any


SCHEMA = 1
MAX_LINE = 16_384
MAX_ROWS = 100_000
MAX_RADAR_SESSIONS = 256
MAX_SERIES = 1_024
ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}")
COMMON = {"schema", "kind", "radar_id", "receiver_session"}
CLOCK = {"clock_source", "clock_epoch", "series_revision"}
BLOCK = "validation_block"
AGE_LIMITS = (0, 5, 15, 30, math.inf)
AGE_BANDS = ("0-<5s", "5-<15s", "15-<30s", "30s+", "unknown")
TRANSITION_MODES = ("acquisition", "reacquisition")
TRANSITION_RESULTS = ("locked", "right_censored", "unknown")
LOCK_RESULTS = ("correct", "false", "unknown")
BANDS = ("0", "1-2", "3-5", "6-10", "11+", "unknown")
STATES = (
    "receiver_unknown", "receiver_down", "missing_sync", "unknown_eligibility",
    "ineligible", "unlocked", "locked", "holdover",
)
ELIGIBLE_OBSERVED = ("locked", "holdover", "unlocked")
FIELDS = {
    "window": (
        {"start_s", "duration_s", "receiver", "eligibility"},
        {"sync", "sync_max_age_s", "positioned_aircraft", "holdover_start_age_s"},
    ),
    "period": (
        CLOCK | {"at_s", "period_s", "period_kind"}, {BLOCK},
    ),
    "bearing": (
        CLOCK | {"opportunity_id", "outcome", "holdout_verified"},
        {"signed_error_deg", "lane_mode", "positioned_aircraft", "holdover_age_s", BLOCK},
    ),
    "fit": (
        {"attempt_id", "model", "outcome"},
        {"reason", "fit_east_m", "fit_north_m", "loss_ms", "halves_m",
         "pin_id", "pin_kind", "pin_distance_m", "cohort_span_s",
         "ready_s", "published_s", "offset_frame_id", "offset_revision", "fit_revision", "pin_revision", BLOCK},
    ),
    "transition": (
        CLOCK | {BLOCK, "attempt_id", "transition", "outcome", "start_s"},
        {"end_s"},
    ),
    "lock_check": (
        CLOCK | {BLOCK, "episode_id", "outcome"}, set(),
    ),
    "restart_monitor": (
        {BLOCK, "monitor_id", "resource", "start_s", "duration_s", "monitoring"},
        {"confirmed_restarts"},
    ),
}


class EvidenceError(ValueError):
    pass


def fail(detail: str) -> None:
    raise EvidenceError(detail)


def number(value: Any, field: str, lo: float = 0, hi: float = 1e12) -> float:
    if type(value) not in (int, float) or not lo <= value <= hi or not math.isfinite(value):
        fail(f"invalid {field}")
    return float(value)


def integer(value: Any, field: str, hi: int = (1 << 64) - 1) -> None:
    if type(value) is not int or not 0 <= value <= hi:
        fail(f"invalid {field}")


def identity(value: Any, field: str) -> None:
    if not isinstance(value, str) or not ID.fullmatch(value):
        fail(f"invalid {field}")


def choice(value: Any, field: str, options: tuple[str, ...]) -> None:
    if value not in options:
        fail(f"invalid {field}")


def validate(row: Any) -> dict:
    if not isinstance(row, dict):
        fail("record must be an object")
    kind = row.get("kind")
    if not isinstance(kind, str) or kind not in FIELDS:
        fail("unknown record kind")
    required, optional = FIELDS[kind]
    if not (required | COMMON) <= row.keys() or row.keys() - required - optional - COMMON:
        fail("unexpected or missing fields")
    if type(row["schema"]) is not int or row["schema"] != SCHEMA:
        fail("unsupported schema")
    for field in ("radar_id", "receiver_session"):
        identity(row[field], field)
    if kind in ("period", "bearing", "transition", "lock_check"):
        for field in ("clock_source", "series_revision"):
            identity(row[field], field)
        integer(row["clock_epoch"], "clock_epoch")
    if BLOCK in row:
        identity(row[BLOCK], BLOCK)
    if "positioned_aircraft" in row:
        integer(row["positioned_aircraft"], "positioned_aircraft", 1_000_000)

    if kind == "window":
        number(row["start_s"], "start_s", hi=1e9)
        number(row["duration_s"], "duration_s", lo=0.001, hi=60)
        choice(row["receiver"], "receiver", ("up", "down", "unknown"))
        choice(row["eligibility"], "eligibility", ("eligible", "ineligible", "unknown"))
        if "sync" in row or "sync_max_age_s" in row:
            choice(row.get("sync"), "sync", ELIGIBLE_OBSERVED)
            number(row.get("sync_max_age_s"), "sync_max_age_s", hi=1e9)
        if "holdover_start_age_s" in row:
            if row.get("sync") != "holdover":
                fail("holdover age requires a holdover window")
            number(row["holdover_start_age_s"], "holdover_start_age_s", hi=1e9)
        if row["receiver"] != "up" and (
            row["eligibility"] != "unknown" or "sync" in row or "positioned_aircraft" in row
        ):
            fail("receiver-down/unknown cannot establish traffic, eligibility, or sync")
    elif kind == "period":
        choice(row["period_kind"], "period_kind", ("lane", "site_fit"))
        number(row["at_s"], "at_s", hi=1e9)
        number(row["period_s"], "period_s", lo=0.001, hi=86_400)
    elif kind == "bearing":
        identity(row["opportunity_id"], "opportunity_id")
        choice(row["outcome"], "outcome", ("compared", "no_prediction", "no_truth", "ambiguous"))
        if type(row["holdout_verified"]) is not bool:
            fail("holdout_verified must be boolean")
        if row["outcome"] == "compared":
            if number(row.get("signed_error_deg"), "signed_error_deg", -180, 180) == -180:
                fail("signed_error_deg must be in (-180, 180]")
            choice(row.get("lane_mode"), "lane_mode", ("locked", "holdover"))
        elif "signed_error_deg" in row or "lane_mode" in row:
            fail("uncompared opportunity cannot supply error or lane mode")
        if "holdover_age_s" in row:
            if row.get("lane_mode") != "holdover":
                fail("holdover age requires a compared holdover bearing")
            number(row["holdover_age_s"], "holdover_age_s", hi=1e9)
    elif kind == "fit":
        identity(row["attempt_id"], "attempt_id")
        identity(row["model"], "model")
        choice(row["outcome"], "outcome", ("accepted", "refused", "not_evaluated"))
        if "fit_revision" in row:
            identity(row["fit_revision"], "fit_revision")
        if "offset_frame_id" in row or "offset_revision" in row:
            identity(row.get("offset_frame_id"), "offset_frame_id")
            identity(row.get("offset_revision"), "offset_revision")
            if "fit_east_m" not in row or "fit_north_m" not in row:
                fail("offset frame metadata requires both coordinates")
        if "reason" in row:
            identity(row["reason"], "reason")
        if row["outcome"] == "accepted":
            if "fit_east_m" in row or "fit_north_m" in row:
                number(row.get("fit_east_m"), "fit_east_m", -1e7, 1e7)
                number(row.get("fit_north_m"), "fit_north_m", -1e7, 1e7)
        elif any(k in row for k in ("fit_east_m", "fit_north_m", "pin_distance_m")):
            fail("an unaccepted fit cannot establish position or pin mismatch")
        for field in ("loss_ms", "halves_m", "cohort_span_s", "ready_s", "published_s"):
            if field in row:
                number(row[field], field)
        if "ready_s" in row and "published_s" in row and row["published_s"] < row["ready_s"]:
            fail("fit published before ready on the session timeline")
        if "pin_revision" in row:
            identity(row["pin_revision"], "pin_revision")
        if any(k in row for k in ("pin_id", "pin_kind", "pin_distance_m", "pin_revision")):
            identity(row.get("pin_id"), "pin_id")
            choice(row.get("pin_kind"), "pin_kind", ("verified_independent", "unverified", "fit_derived"))
            number(row.get("pin_distance_m"), "pin_distance_m")
    elif kind == "transition":
        identity(row["attempt_id"], "attempt_id")
        choice(row["transition"], "transition", TRANSITION_MODES)
        choice(row["outcome"], "outcome", TRANSITION_RESULTS)
        start = number(row["start_s"], "start_s", hi=1e9)
        if row["outcome"] == "unknown":
            if "end_s" in row:
                fail("unknown transition cannot establish an end timestamp")
        else:
            number(row.get("end_s"), "end_s", lo=start, hi=1e9)
    elif kind == "lock_check":
        identity(row["episode_id"], "episode_id")
        choice(row["outcome"], "outcome", LOCK_RESULTS)
    else:
        identity(row["monitor_id"], "monitor_id")
        choice(row["resource"], "resource", ("receiver", "worker"))
        choice(row["monitoring"], "monitoring", ("complete", "unknown"))
        number(row["start_s"], "start_s", hi=1e9)
        number(row["duration_s"], "duration_s", lo=0.001, hi=1e9)
        if row["monitoring"] == "complete":
            integer(row.get("confirmed_restarts"), "confirmed_restarts", 1_000_000)
        elif "confirmed_restarts" in row:
            fail("unknown restart monitoring cannot establish a restart count")
    return row


def unique_json(pairs: list[tuple]) -> dict:
    result: dict = {}
    for key, value in pairs:
        if key in result:
            fail("duplicate JSON field")
        result[key] = value
    return result


def read_rows(stream):
    n = 0
    for lineno in range(1, MAX_ROWS + 2):
        line = stream.readline(MAX_LINE + 1)
        if not line:
            return
        try:
            if len(line) > MAX_LINE:
                fail("record too long")
            if not line.strip():
                continue
            n += 1
            if n > MAX_ROWS:
                fail("record limit exceeded")
            yield validate(json.loads(line, object_pairs_hook=unique_json, parse_constant=lambda _: fail("non-finite JSON")))
        except (ValueError, RecursionError) as exc:
            reason = str(exc) if isinstance(exc, EvidenceError) else "invalid JSON"
            raise EvidenceError(f"line {lineno}: {reason}") from None
    if stream.read(1):
        fail("line limit exceeded")


def band(value: int | None) -> str:
    if value is None:
        return "unknown"
    if value == 0:
        return "0"
    if value <= 2:
        return "1-2"
    if value <= 5:
        return "3-5"
    if value <= 10:
        return "6-10"
    return "11+"


def ratio(top: float, bottom: float) -> float | None:
    return top / bottom if bottom else None


def distribution(values: list[float]) -> dict:
    seq = sorted(values)
    return {
        "n": len(seq), "median": median(seq) if seq else None,
        "p90": seq[math.ceil(0.9 * len(seq)) - 1] if seq else None,
        "p95": seq[math.ceil(0.95 * len(seq)) - 1] if seq else None,
    }


def age_band(age: float | None) -> str:
    if age is None:
        return "unknown"
    return next(b for b, high in zip(AGE_BANDS, AGE_LIMITS[1:]) if age < high)


def sum_exposure(items: list[dict], max_age: float) -> dict:
    holdover_age_seconds: Counter[str] = Counter()
    seconds: Counter[str] = Counter()
    for row in items:
        dt = row["duration_s"]
        receiver, eligible = row["receiver"], row["eligibility"]
        if receiver != "up":
            seconds[f"receiver_{receiver}"] += dt
            continue
        seconds["receiver_up"] += dt
        seconds[f"receiver_up_{eligible}"] += dt
        valid = "sync" in row and row["sync_max_age_s"] <= max_age
        if valid:
            seconds[f"reported_{row['sync']}"] += dt
        if eligible == "eligible":
            if not valid:
                seconds["eligible_missing_sync"] += dt
        if not valid:
            seconds["missing_sync"] += dt
        elif eligible == "unknown":
            seconds["unknown_eligibility"] += dt
        elif eligible == "ineligible":
            seconds["ineligible"] += dt
        else:
            seconds[row["sync"]] += dt
            if row["sync"] == "holdover":
                age = row.get("holdover_start_age_s")
                if age is None:
                    holdover_age_seconds["unknown"] += dt
                else:
                    # Divide a corroborated continuous holdover interval at
                    # descriptive bucket boundaries, not by its ending age.
                    for b, lo, hi in zip(AGE_BANDS, AGE_LIMITS, AGE_LIMITS[1:]):
                        holdover_age_seconds[b] += max(0.0, min(age + dt, hi) - max(age, lo))
    observed = sum(seconds[state] for state in ELIGIBLE_OBSERVED)
    return {
        "planned_s": sum(row["duration_s"] for row in items),
        "receiver_up_s": seconds["receiver_up"],
        "eligibility_on_receiver_up_s": {k: seconds[f"receiver_up_{k}"] for k in ("eligible", "ineligible", "unknown")},
        "reported_lane_state_on_receiver_up_s": {k: seconds[f"reported_{k}"] for k in ELIGIBLE_OBSERVED},
        "eligible_missing_sync_s": seconds["eligible_missing_sync"],
        "eligible_observed_s": observed,
        "eligible_observed_holdover_age_s": {b: holdover_age_seconds[b] for b in AGE_BANDS},
        "states_s": {state: seconds[state] for state in STATES},
        "eligible_sync_coverage": ratio(observed, seconds["receiver_up_eligible"]),
        "locked_fraction_observed_eligible": ratio(seconds["locked"], observed),
        "locked_or_holdover_fraction_observed_eligible": ratio(seconds["locked"] + seconds["holdover"], observed),
    }


def exposure(rows: list[dict], max_age: float) -> dict:
    seq = sorted(rows, key=lambda r: r["start_s"])
    gaps = 0.0
    for a, b in pairwise(seq):
        gap = b["start_s"] - (a["start_s"] + a["duration_s"])
        if gap < -1e-6:  # wall-neutral decimal times; tolerate only float noise
            fail("overlapping exposure windows for one radar/session")
        gaps += max(0.0, gap)
    by_traffic: dict[str, list] = defaultdict(list)
    for row in seq:
        by_traffic[band(row.get("positioned_aircraft"))].append(row)
    whole = sum_exposure(seq, max_age)
    whole["unspecified_internal_gap_s"] = gaps
    whole["by_traffic"] = {b: sum_exposure(by_traffic[b], max_age) for b in BANDS}
    return whole


def scope(row: dict) -> tuple[str, int, str, str]:
    return row["clock_source"], row["clock_epoch"], row["series_revision"], row.get(BLOCK, "")


def scope_fields(key: tuple[str, int, str, str]) -> dict:
    return dict(zip(("clock_source", "clock_epoch", "series_revision", BLOCK), (*key[:3], key[3] or None)))


def periods(rows: list[dict]) -> list[dict]:
    groups: dict[tuple, dict] = defaultdict(dict)
    for row in rows:
        key = scope(row) + (row["period_kind"],)
        samples = groups[key]
        if row["at_s"] in samples:
            fail("duplicate period timestamp in one series")
        samples[row["at_s"]] = row["period_s"]
    result = []
    for key, samples in sorted(groups.items()):
        values = list(samples.values())
        centre = median(values)
        deviations = distribution([abs(x - centre) for x in values])
        show = len(values) >= 2
        result.append({
            **scope_fields(key[:4]), "period_kind": key[4], "n": len(values),
            "span_s": max(samples) - min(samples), "median_period_s": centre,
            "mad_ms": deviations["median"] * 1e3 if show else None,
            "mad_ppm": deviations["median"] / centre * 1e6 if show else None,
            "p90_deviation_ms": deviations["p90"] * 1e3 if show else None,
            "p95_deviation_ms": deviations["p95"] * 1e3 if show else None,
        })
    return result


def unique_rows(rows: list[dict], field: str) -> None:
    if len({row[field] for row in rows}) != len(rows):
        fail(f"duplicate {field} for one radar/session")


def error_distribution(values: list[float]) -> dict:
    if not values:
        return {"n": 0, "median_abs_deg": None, "p90_abs_deg": None, "p95_abs_deg": None, "signed_circular_mean_deg": None, "signed_resultant_length": None}
    phase = [(math.cos(math.radians(e)), math.sin(math.radians(e))) for e in values]
    x = math.fsum(p[0] for p in phase) / len(values)
    y = math.fsum(p[1] for p in phase) / len(values)
    resultant = min(1.0, math.hypot(x, y))
    abs_values = distribution([abs(e) for e in values])
    direction = math.degrees(math.atan2(y, x)) if resultant > 8 * math.ulp(1.0) else None
    return {
        "n": len(values), "median_abs_deg": abs_values["median"], "p90_abs_deg": abs_values["p90"],
        "p95_abs_deg": abs_values["p95"],
        "signed_circular_mean_deg": 180.0 if direction == -180 else direction,
        "signed_resultant_length": resultant,
    }


def bear_group(rows: list[dict]) -> dict:
    selected = [r for r in rows if r["holdout_verified"]]
    by_outcome = Counter(r["outcome"] for r in selected)
    modes = ("locked", "holdover")
    comp = [r for r in selected if r["outcome"] == "compared"]
    holdover = [r for r in comp if r["lane_mode"] == "holdover"]
    return {
        "opportunities": len(rows),
        "holdout_verified": len(selected),
        "holdout_unverified": len(rows) - len(selected),
        "verified_by_outcome": {k: by_outcome[k] for k in ("compared", "no_prediction", "no_truth", "ambiguous")},
        "truth_eligible_n": len(comp) + by_outcome["no_prediction"],
        "compared_fraction_verified": ratio(len(comp), len(selected)),
        "compared_fraction_truth_eligible": ratio(len(comp), len(comp) + by_outcome["no_prediction"]),
        "error_by_lane_mode": {
            mode: error_distribution([r["signed_error_deg"] for r in comp if r["lane_mode"] == mode])
            for mode in modes
        },
        "holdover_error_by_age": {
            b: error_distribution([r["signed_error_deg"] for r in holdover if age_band(r.get("holdover_age_s")) == b])
            for b in AGE_BANDS
        },
    }


def bearings(rows: list[dict]) -> list[dict]:
    unique_rows(rows, "opportunity_id")
    groups: dict[tuple, list] = defaultdict(list)
    for row in rows:
        groups[scope(row)].append(row)
    return [
        {
            **scope_fields(key), **bear_group(group),
            "by_traffic": {
                b: bear_group([r for r in group if band(r.get("positioned_aircraft")) == b]) for b in BANDS
            },
        }
        for key, group in sorted(groups.items())
    ]


def fit_scope(row: dict) -> tuple[str, str, str]:
    return row["model"], row.get("fit_revision", ""), row.get(BLOCK, "")


def fits(rows: list[dict]) -> list[dict]:
    unique_rows(rows, "attempt_id")
    groups: dict[tuple, list] = defaultdict(list)
    for row in rows:
        groups[fit_scope(row)].append(row)
    result = []
    for (model, revision, block), group in sorted(groups.items()):
        accepted = [r for r in group if r["outcome"] == "accepted"]
        refused = [r for r in group if r["outcome"] == "refused"]
        offsets = [r for r in accepted if "fit_east_m" in r]
        frames = {(r["offset_frame_id"], r["offset_revision"]) for r in offsets if "offset_frame_id" in r}
        if len(frames) > 1:
            fail("mixed offset frame or revision in one fit series")
        frame_id, frame_revision = next(iter(frames), (None, None))
        coords = [(r["fit_east_m"], r["fit_north_m"]) for r in offsets if "offset_frame_id" in r]
        radii = []
        if len(coords) >= 2:
            east, north = (median(axis) for axis in zip(*coords))
            radii = [math.hypot(x - east, y - north) for x, y in coords]
        verified: dict[tuple, list] = defaultdict(list)
        pin_kinds: Counter[str] = Counter()
        declared_kinds = {}
        for row in accepted:
            if "pin_kind" in row:
                pin_kind = row["pin_kind"]
                key = row["pin_id"], row.get("pin_revision", "")
                if declared_kinds.setdefault(key, pin_kind) != pin_kind:
                    fail("inconsistent pin evidence kind for one pin revision")
                pin_kinds[pin_kind] += 1
                if pin_kind == "verified_independent":
                    verified[key].append(row["pin_distance_m"])
        pin_series = [
            {"pin_id": name, "pin_revision": rev or None, **distribution(values)}
            for (name, rev), values in sorted(verified.items())
        ]
        revisions_by_pin = Counter(name for name, _ in declared_kinds)
        result.append({
            "model": model, "fit_revision": revision or None, BLOCK: block or None,
            "opportunities": len(group), "evaluated": len(accepted) + len(refused),
            "accepted": len(accepted), "refused": len(refused), "not_evaluated": len(group) - len(accepted) - len(refused),
            "accepted_fraction_evaluated": ratio(len(accepted), len(accepted) + len(refused)),
            "refusal_reasons": dict(Counter(r.get("reason", "unknown") for r in refused)),
            "accepted_loss_ms": distribution([r["loss_ms"] for r in accepted if "loss_ms" in r]),
            "accepted_halves_m": distribution([r["halves_m"] for r in accepted if "halves_m" in r]),
            "cohort_span_s": distribution([r["cohort_span_s"] for r in group if "cohort_span_s" in r]),
            "ready_to_published_s": distribution([
                r["published_s"] - r["ready_s"] for r in group if "ready_s" in r and "published_s" in r
            ]),
            "accepted_with_offsets": len(offsets),
            "accepted_with_framed_offsets": len(coords),
            "accepted_with_unframed_offsets": len(offsets) - len(coords),
            "offset_frame_id": frame_id, "offset_revision": frame_revision,
            "fit_repeatability_radial_m": distribution(radii),
            "pin_evidence_counts": {k: pin_kinds[k] for k in ("verified_independent", "unverified", "fit_derived")},
            "verified_pin_mismatch_m": {
                name: distribution(values) for (name, _), values in sorted(verified.items())
                if revisions_by_pin[name] == 1
            },
            "verified_pin_mismatch_by_revision": pin_series,
        })
    return result


def timed_groups(rows: list[dict], identity_field: str) -> dict[tuple, list]:
    unique_rows(rows, identity_field)
    groups: dict[tuple, list] = defaultdict(list)
    for row in rows:
        groups[scope(row)].append(row)
    return groups


def transitions(rows: list[dict]) -> list[dict]:
    result = []
    for key, group in sorted(timed_groups(rows, "attempt_id").items()):
        prev_start, prev_end = -1.0, -1.0
        for row in sorted(group, key=lambda r: r["start_s"]):
            if row["start_s"] <= prev_start or row["start_s"] < prev_end:
                fail("overlapping or duplicate transition start in one series")
            prev_start = row["start_s"]
            prev_end = row.get("end_s", row["start_s"])
        by_transition = {}
        for mode in TRANSITION_MODES:
            relevant = [r for r in group if r["transition"] == mode]
            counts = Counter(r["outcome"] for r in relevant)
            by_transition[mode] = {
                "attempts": len(relevant),
                "outcomes": {k: counts[k] for k in TRANSITION_RESULTS},
                "to_confirmed_lock_s": distribution([
                    r["end_s"] - r["start_s"] for r in relevant if r["outcome"] == "locked"
                ]),
                "observed_until_right_censor_s": distribution([
                    r["end_s"] - r["start_s"] for r in relevant if r["outcome"] == "right_censored"
                ]),
            }
        result.append({**scope_fields(key), "by_transition": by_transition})
    return result


def lock_checks(rows: list[dict]) -> list[dict]:
    result = []
    for key, group in sorted(timed_groups(rows, "episode_id").items()):
        counts = Counter(r["outcome"] for r in group)
        known = counts["correct"] + counts["false"]
        result.append({
            **scope_fields(key), "episodes": len(group), "known_episodes": known,
            "outcomes": {k: counts[k] for k in LOCK_RESULTS},
            "truth_coverage": ratio(known, len(group)),
            "false_lock_fraction_known": ratio(counts["false"], known),
        })
    return result


def restart_scope(row: dict) -> tuple[str, str, str]:
    return row["resource"], row["monitor_id"], row[BLOCK]


def restart_monitoring(rows: list[dict]) -> list[dict]:
    monitors: dict[tuple, list] = defaultdict(list)
    group: dict[tuple, list] = defaultdict(list)
    for row in rows:
        key = restart_scope(row)
        monitors[key[:2]].append(row)
        group[key].append(row)
    for intervals in monitors.values():
        seq = sorted(intervals, key=lambda r: r["start_s"])
        for a, b in pairwise(seq):
            if b["start_s"] < a["start_s"] + a["duration_s"] - 1e-6:
                fail("overlapping restart-monitor windows")
    result = []
    for (resource, monitor, block), cohort in sorted(group.items()):
        observed = [r for r in cohort if r["monitoring"] == "complete"]
        observed_s = sum(r["duration_s"] for r in observed)
        unknown_s = sum(r["duration_s"] for r in cohort if r["monitoring"] == "unknown")
        count = sum(r["confirmed_restarts"] for r in observed)
        result.append({
            "resource": resource, "monitor_id": monitor, BLOCK: block,
            "complete_windows": len(observed), "unknown_windows": len(cohort) - len(observed),
            "completely_monitored_s": observed_s, "explicit_unknown_s": unknown_s,
            "confirmed_restarts": count if observed else None,
            "confirmed_restarts_per_monitored_hour": ratio(count * 3600, observed_s),
        })
    return result


def report(rows, max_age: float) -> dict:
    groups: dict[tuple, dict[str, list]] = defaultdict(lambda: defaultdict(list))
    series: set[tuple] = set()
    for row in rows:
        key = row["radar_id"], row["receiver_session"]
        kind = row["kind"]
        groups[key][kind].append(row)
        if len(groups) > MAX_RADAR_SESSIONS:
            fail("radar/session limit exceeded; split independent reports")
        if kind == "period":
            partition = scope(row) + (row["period_kind"],)
        elif kind in ("bearing", "transition", "lock_check"):
            partition = scope(row)
        elif kind == "fit":
            partition = fit_scope(row)
            if "pin_id" in row:
                series.add(key + ("pin",) + partition + (row["pin_id"], row.get("pin_revision", "")))
        elif kind == "restart_monitor":
            partition = restart_scope(row)
        else:
            continue
        series.add(key + (kind,) + partition)
        if len(series) > MAX_SERIES:
            fail("series limit exceeded; split independent reports")
    return {
        "schema": SCHEMA, "mode": "offline_quality_only", "sync_freshness_limit_s": max_age,
        "radars": [{
            "radar_id": rid, "receiver_session": session,
            "exposure": exposure(kinds["window"], max_age),
            "period_series": periods(kinds["period"]),
            "bearing_series": bearings(kinds["bearing"]),
            "fit_models": fits(kinds["fit"]),
            "transition_series": transitions(kinds["transition"]),
            "lock_check_series": lock_checks(kinds["lock_check"]),
            "restart_monitor_series": restart_monitoring(kinds["restart_monitor"]),
        } for (rid, session), kinds in sorted(groups.items())],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", help="normalized UTF-8 JSONL file, or - for stdin")
    parser.add_argument("--max-sync-age-s", type=float, default=15.0, help="offline policy; default 15 s")
    args = parser.parse_args(argv)
    try:
        age = number(args.max_sync_age_s, "max-sync-age-s", lo=0.001, hi=60)
        if args.input == "-":
            result = report(read_rows(sys.stdin.buffer), age)
        else:
            with open(args.input, "rb") as source:
                result = report(read_rows(source), age)
        json.dump(result, sys.stdout, indent=2, sort_keys=True, allow_nan=False)
        print()
    except (EvidenceError, OSError) as exc:
        print(f"radar-quality: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""Score precomputed offline aircraft fixes; does not run a localiser."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from hashlib import sha256
import json
import math
from pathlib import Path
import re
from statistics import median
import sys


MAX_BYTES = 32 * 1024 * 1024  # offline file safety cap, not a model threshold
MAX_TIME = 2**53 - 1  # exact when inputs are handled by JSON/JS exporters
EARTH_RADIUS_M = 6_371_008.8
OPAQUE_ID = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,79}")
HEX_SHA256 = re.compile(r"[a-f0-9]{64}")
NO_FIX_REASONS = {
    "no_burst", "no_independent_attribution", "insufficient_sites",
    "unsafe_sync", "degenerate_geometry", "expired", "other",
}
NO_TRUTH_REASONS = {"no_exact_sample", "position_unusable", "clock_mismatch", "redacted"}
TRUTH_SOURCES = {"synthetic": "independent_synthetic", "consented_civilian": "cooperative_adsb"}


class InvalidInput(ValueError):
    """A schema or join error; messages never include an input value."""


def require(condition, where, message):
    if not condition:
        raise InvalidInput(f"{where}: {message}")


def fields(obj, where, *expected):
    require(isinstance(obj, dict) and obj.keys() == set(expected), where, "unexpected or missing fields")


def ident(value, where):
    require(isinstance(value, str) and OPAQUE_ID.fullmatch(value), where, "expected an opaque token")
    return value


def uint(value, where):
    require(type(value) is int and 0 <= value <= MAX_TIME, where, "expected a nonnegative exact integer")
    return value


def scalar(value, where, low, high):
    require(type(value) in (int, float) and low <= value <= high, where, "invalid numeric range")
    return float(value)


def array(value, where):
    require(isinstance(value, list), where, "expected an array")
    return value


def enum(value, choices, where):
    require(isinstance(value, str) and value in choices, where, "unknown category")
    return value


def version(value, where):
    require(type(value) is int and value == 1, where, "unsupported schema version")


def clock(obj, where):
    fields(obj, where, "receiver_session", "source", "epoch")
    ident(obj["receiver_session"], where)
    ident(obj["source"], where)
    uint(obj["epoch"], where)
    return obj


def latlon(obj, where):
    return scalar(obj["lat"], where, -90, 90), scalar(obj["lon"], where, -180, 180)


def unique_json(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def invalid_constant(_):
    raise ValueError("non-finite literal")


def read_input(path, label):
    try:
        with Path(path).open("rb") as file:
            raw = file.read(MAX_BYTES + 1)
    except OSError:
        raise InvalidInput(f"{label}: cannot open input") from None
    require(len(raw) <= MAX_BYTES, label, "input exceeds byte limit")
    try:
        data = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_json,
                          parse_constant=invalid_constant)
    except (ValueError, RecursionError):
        raise InvalidInput(f"{label}: invalid JSON") from None
    return data, sha256(raw).hexdigest()


def parse_manifest(doc):
    label = "manifest"
    fields(doc, label, "schema_version", "scope", "clock", "encounters", "opportunities")
    version(doc["schema_version"], label)
    enum(doc["scope"], TRUTH_SOURCES, label)
    clock(doc["clock"], label)
    encounters, opportunities = {}, {}
    for n, row in enumerate(array(doc["encounters"], label), start=1):
        label = f"manifest encounter {n}"
        fields(row, label, "id", "start_us", "end_us")
        key = ident(row["id"], label)
        start, end = uint(row["start_us"], label), uint(row["end_us"], label)
        require(key not in encounters and start < end, label, "duplicate encounter or empty time window")
        encounters[key] = (start, end)
    observed = set()
    for n, row in enumerate(array(doc["opportunities"], "manifest"), start=1):
        label = f"manifest opportunity {n}"
        fields(row, label, "id", "encounter", "at_us")
        key, episode = ident(row["id"], label), ident(row["encounter"], label)
        at = uint(row["at_us"], label)
        require(episode in encounters and key not in opportunities, label, "unknown encounter or duplicate opportunity")
        lo, hi = encounters[episode]
        require(lo <= at <= hi and (episode, at) not in observed, label, "out-of-window or duplicate opportunity time")
        opportunities[key] = (episode, at, hi)
        observed.add((episode, at))
    # Encounters with zero planned opportunities stay in time-to-fix coverage.
    return encounters, opportunities


def joined_rows(doc, label, manifest_sha, receiver_clock, opportunities, *extras):
    fields(doc, label, "schema_version", "manifest_sha256", "clock", "rows", *extras)
    version(doc["schema_version"], label)
    require(doc["manifest_sha256"] == manifest_sha, label, "different frozen manifest")
    require(clock(doc["clock"], label) == receiver_clock, label, "different receiver clock generation")
    seen = set()
    for n, row in enumerate(array(doc["rows"], label), start=1):
        where = f"{label} row {n}"
        require(isinstance(row, dict), where, "expected an object")
        key = ident(row.get("opportunity_id"), where)
        require(key in opportunities and key not in seen, where, "unknown or duplicate opportunity")
        episode, at, end = opportunities[key]
        require(uint(row.get("at_us"), where) == at, where, "does not match opportunity time exactly")
        seen.add(key)
        yield key, episode, at, end, row, where


def candidate_rows(doc, fingerprint, manifest, opportunities):
    result = {}
    for key, episode, at, end, row, where in joined_rows(
        doc, "candidate", fingerprint, manifest["clock"], opportunities,
        "target_positions", "candidate_build", "candidate_config_sha256",
    ):
        status = enum(row.get("status"), ("fix", "no_fix"), where)
        if status == "no_fix":
            fields(row, where, "opportunity_id", "at_us", "status", "reason")
            result[key] = (status, enum(row["reason"], NO_FIX_REASONS, where))
            continue
        fields(row, where, "opportunity_id", "at_us", "status", "available_us", "lat", "lon", "physical_sites")
        available = uint(row["available_us"], where)
        require(at <= available <= end, where, "fix availability is outside the evaluation window")
        sites = [ident(x, where) for x in array(row["physical_sites"], where)]
        require(len(sites) >= 2 and len(sites) == len(set(sites)), where, "requires at least two distinct physical sites")
        group = "two_site_tentative" if len(sites) == 2 else "three_plus_sites"
        result[key] = (status, (episode, available, group, latlon(row, where)))
    require(doc["target_positions"] == "withheld", "candidate", "must declare target positions withheld")
    ident(doc["candidate_build"], "candidate")
    digest = doc["candidate_config_sha256"]
    require(isinstance(digest, str) and HEX_SHA256.fullmatch(digest), "candidate", "invalid configuration fingerprint")
    return result


def truth_rows(doc, fingerprint, manifest, opportunities):
    result = {}
    for key, _, _, _, row, where in joined_rows(doc, "truth", fingerprint, manifest["clock"], opportunities, "source"):
        status = enum(row.get("status"), ("position", "unavailable"), where)
        if status == "unavailable":
            fields(row, where, "opportunity_id", "at_us", "status", "reason")
            result[key] = (status, enum(row["reason"], NO_TRUTH_REASONS, where))
        else:
            fields(row, where, "opportunity_id", "at_us", "status", "lat", "lon")
            result[key] = (status, latlon(row, where))
    require(doc["source"] == TRUTH_SOURCES[manifest["scope"]], "truth", "unsupported truth source for this scope")
    return result


def horizontal_error_m(truth, estimate):
    """Great-circle magnitude and signed tangent displacement at the truth."""
    phi, lam = map(math.radians, truth)
    q, mu = map(math.radians, estimate)
    d = math.remainder(mu - lam, math.tau)
    sp, cp, sq, cq = math.sin(phi), math.cos(phi), math.sin(q), math.cos(q)
    # Half-angle forms retain small discrepancies and handle the dateline.
    east = cq * math.sin(d)
    north = math.sin(q - phi) + 2 * sp * cq * math.sin(d / 2) ** 2
    forward = sp * sq + cp * cq * math.cos(d)
    tangent = math.hypot(east, north)
    radial = EARTH_RADIUS_M * math.atan2(tangent, forward)
    if abs(truth[0]) == 90 or (tangent <= 1e-14 and forward < 0):
        return radial, None, None  # undefined local axes or antipodal direction
    if tangent == 0:
        return radial, 0.0, 0.0
    return radial, radial * east / tangent, radial * north / tangent


def distribution(values):
    if not values:
        return {"n": 0, "median": None, "p90": None}
    ordered = sorted(values)
    return {"n": len(ordered), "median": median(ordered),
            "p90": ordered[math.ceil(0.9 * len(ordered)) - 1]}


def accuracy(errors):
    east = [row[1] for row in errors if row[1] is not None]
    north = [row[2] for row in errors if row[2] is not None]
    return {
        "horizontal_error_m": distribution([row[0] for row in errors]),
        "signed_direction_samples": len(east),
        "median_estimate_east_of_truth_m": median(east) if east else None,
        "median_estimate_north_of_truth_m": median(north) if north else None,
        "abs_east_error_m": distribution([abs(value) for value in east]),
        "abs_north_error_m": distribution([abs(value) for value in north]),
    }


def score(manifest, fingerprint, raw_candidate, raw_truth):
    encounters, opportunities = parse_manifest(manifest)
    candidate = candidate_rows(raw_candidate, fingerprint, manifest, opportunities)
    truth = truth_rows(raw_truth, fingerprint, manifest, opportunities)
    cohort_names = ("all_fixes", "two_site_tentative", "three_plus_sites")
    fixed, truth_pair = Counter(), Counter()
    errors, first_available = defaultdict(list), defaultdict(dict)
    no_fix, truth_unavailable, fixed_truth_unavailable = Counter(), Counter(), Counter()
    truth_available = truth_available_without_fix = 0
    for key in opportunities:
        ts, reference = truth.get(key, ("unavailable", "missing_truth_row"))
        cs, decision = candidate.get(key, ("no_fix", "missing_candidate_row"))
        if ts == "position":
            truth_available += 1
        else:
            truth_unavailable[reference] += 1
        if cs != "fix":
            no_fix[decision] += 1
            truth_available_without_fix += ts == "position"
            continue
        event, available, group, estimate = decision
        if ts != "position":
            fixed_truth_unavailable[reference] += 1
        for name in ("all_fixes", group):
            fixed[name] += 1
            first = first_available[name]
            first[event] = min(first.get(event, available), available)
            if ts == "position":
                truth_pair[name] += 1
                errors[name].append(horizontal_error_m(reference, estimate))
    return {
        "schema_version": 1, "scope": manifest["scope"],
        "mask_assurance": "declared_withheld_not_verified_by_scorer",
        "opportunities": {
            "total": len(opportunities),
            "fixes": fixed["all_fixes"],
            "fix_fraction": fixed["all_fixes"] / len(opportunities) if opportunities else None,
            "explicit_no_fix": sum(no_fix.values()) - no_fix["missing_candidate_row"],
            "missing_candidate_rows": no_fix["missing_candidate_row"],
            "no_fix_by_reason": dict(sorted(no_fix.items())),
            "truth_available": truth_available,
            "truth_available_without_fix": truth_available_without_fix,
            "truth_unavailable_by_reason": dict(sorted(truth_unavailable.items())),
            "fix_truth_unavailable_by_reason": dict(sorted(fixed_truth_unavailable.items())),
        },
        "fix_cohorts": {
            name: {
                "fixes": fixed[name],
                "truth_matched": truth_pair[name],
                "truth_unavailable": fixed[name] - truth_pair[name],
                "accuracy": accuracy(errors[name]),
                "encounters": len(encounters),
                "encounters_with_fix": len(first_available[name]),
                "encounters_without_fix_in_window": len(encounters) - len(first_available[name]),
                "elapsed_to_first_available_fix_s": distribution([
                    (available - encounters[event][0]) / 1e6
                    for event, available in first_available[name].items()
                ]),
            }
            for name in cohort_names
        },
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, help="frozen opportunity manifest JSON")
    parser.add_argument("--candidate", required=True, help="offline candidate decisions JSON")
    parser.add_argument("--truth", required=True, help="separately withheld scoring truth JSON")
    args = parser.parse_args(argv)
    try:
        manifest, fingerprint = read_input(args.manifest, "manifest")
        candidate, _ = read_input(args.candidate, "candidate")
        truth, _ = read_input(args.truth, "truth")
        report = score(manifest, fingerprint, candidate, truth)
    except InvalidInput as exc:
        print(f"invalid offline evaluation: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(report, indent=2, sort_keys=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

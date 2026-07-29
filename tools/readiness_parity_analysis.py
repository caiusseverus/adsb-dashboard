#!/usr/bin/env python3
from __future__ import annotations

from collections import Counter
from typing import Iterable


def _s(value: object) -> str:
    return "" if value is None else str(value)


def readiness_pair(row: dict) -> tuple[str, str, str, str]:
    python_state = _s(row.get("python_readiness_state") or row.get("readiness_state"))
    python_reason = _s(row.get("python_readiness_reason") or row.get("readiness_reason"))
    go_state = _s(row.get("go_readiness_state"))
    go_reason = _s(row.get("go_readiness_reason"))
    return python_state, python_reason, go_state, go_reason


def is_readiness_match(row: dict) -> bool:
    if "readiness_source_mismatch" in row:
        return not bool(row.get("readiness_source_mismatch"))
    python_state, python_reason, go_state, go_reason = readiness_pair(row)
    return (python_state, python_reason) == (go_state, go_reason)


def classify_readiness_mismatch(row: dict) -> str:
    python_state, python_reason, go_state, go_reason = readiness_pair(row)
    text = " ".join(
        _s(v)
        for v in (
            python_state,
            python_reason,
            go_state,
            go_reason,
            row.get("readiness_source_mismatch_reason"),
            row.get("go_readiness_blocking_gate"),
        )
    )
    if (
        not go_state
        or go_state in {"unavailable", "missing", "unknown"}
        or "go_readiness_fields_absent" in text
        or python_state == "unknown"
        or "synthesized" in text
        or "fallback" in text
    ):
        return "python_synthesized_sync_state_path"
    if python_state == "sync_unusable" and go_state == "holdover":
        return "python_synthesized_sync_state_path"
    if (
        python_state == "holdover"
        and go_state == "holdover"
        and (
            python_reason.startswith("reacquire_")
            or go_reason.startswith("reacquire_")
            or row.get("holdover_reason_source_mismatch")
            or row.get("reacquire_gate_source_mismatch")
        )
    ):
        return "go_missing_holdover_reacquire_reason_detail"
    if "hysteresis" in text or go_state == "not_go_owned_yet":
        return "go_missing_hysteresis_state"
    if "slope" in text:
        return "go_missing_slope_subreason_mapping"
    if "refinement_history" in text:
        return "go_missing_refinement_history_gate"
    return "different_authority_source"


def summarize_readiness_rows(rows: Iterable[dict]) -> dict:
    total = 0
    matched = 0
    categories: Counter[str] = Counter()
    hysteresis_source_mismatch = 0
    for row in rows:
        total += 1
        if row.get("hysteresis_source_mismatch"):
            hysteresis_source_mismatch += 1
        if is_readiness_match(row):
            matched += 1
            continue
        categories[classify_readiness_mismatch(row)] += 1
    return {
        "total_rows": total,
        "matched": matched,
        "mismatched": total - matched,
        "categories": dict(categories),
        "unknown": categories.get("unknown", 0),
        "hysteresis_source_mismatch": hysteresis_source_mismatch,
    }

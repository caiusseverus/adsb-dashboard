"""One summary row per code: what it hears, which radars it has, and the state of its timing.

A code has no place of its own; only its radars have. So this says how well the data on a code
is understood, not where anything is.
"""

from __future__ import annotations


def _timing_state(sync: dict | None) -> str:
    if not sync or sync.get("present") is False:
        return "none"
    if sync.get("usable"):
        return "synced"
    if sync.get("holdover"):
        return "holdover"
    return "not_synced"


def _radar_sync(radar: dict) -> dict:
    sync = radar.get("sync") or {}
    return {
        "id": radar["id"], "number": radar["number"], "state": _timing_state(radar.get("sync")),
        "main": bool(sync.get("main")), "sync_frames": sync.get("sync_frames"),
        "rejected_frames": sync.get("rejected_frames"), "bursts": sync.get("bursts"),
    }


def summarise_codes(
    activity: dict[int, dict], radars: list[dict], live_rows: list[dict], search: dict[int, dict] | None = None,
) -> list[dict]:
    """Join the reply counts, the radar list (with ``timing`` marked), the live timing rows and the
    radar search's state by code."""
    search = search or {}
    live = {row["iid"]: row for row in live_rows}
    by_code: dict[int, list[dict]] = {}
    for radar in radars:
        by_code.setdefault(radar["iid"], []).append(radar)
    rows = []
    for iid in sorted(set(activity) | set(by_code) | set(live) | set(search)):
        heard = activity.get(iid, {})
        mine = by_code.get(iid, [])
        confirmed = [radar for radar in mine if radar["confirmed"]]
        timed = next((radar for radar in mine if radar.get("timing")), None)
        row = live.get(iid, {})
        rows.append({
            "iid": iid,
            "replies_per_min": heard.get("replies_per_min"),
            "aircraft": heard.get("aircraft", 0),
            "last_heard": heard.get("last_heard"),
            "radars": len(confirmed),
            "tentative": len(mine) - len(confirmed),
            "pinned": sum(1 for radar in confirmed if radar["pin"]),
            "pin_checked": sum(1 for radar in confirmed if radar["pin"] and radar["pin"]["agrees"]),
            "last_fit": max((radar["last_seen"] for radar in mine), default=None),
            "timing_follows": None if timed is None else {"id": timed["id"], "number": timed["number"]},
            # The code's own timing state. It follows one of its radars only when the code's
            # period matches one; each radar's own sync is in ``radar_syncs``.
            "timing": _timing_state(row.get("sync")),
            # With the counts behind each state, from the same report, so a badge never joins
            # one poll's state to another's counts.
            "radar_syncs": [_radar_sync(radar) for radar in confirmed],
            "unresolvable_reason": row.get("unresolvable_reason"),
            "search": search.get(iid),
            # Each confirmed radar's pulse spacing, which tells radars on one code apart.
            "spacings": [
                {"id": radar["id"], "number": radar["number"], "spacing_ms": radar["fingerprint"]["spacing_ms"]}
                for radar in confirmed if radar.get("fingerprint")
            ],
        })
    return rows

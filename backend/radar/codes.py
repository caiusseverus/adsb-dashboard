"""One summary row per code: what it hears, which radars it has, and each radar's own sync.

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
        "sync_frames": sync.get("sync_frames"),
        "rejected_frames": sync.get("rejected_frames"), "bursts": sync.get("bursts"),
        # "disciplined" when the state is the disciplined model's; the counts are always the lane sync's.
        "sync_model": sync.get("sync_model"),
    }


def summarise_codes(
    activity: dict[int, dict], radars: list[dict], unresolvable: dict[int, str], search: dict[int, dict] | None = None,
) -> list[dict]:
    """Join the reply counts, the radar list, the codes marked unresolvable (code -> reason) and the
    radar search's state by code. Until 15 Dec 2026 (stage 4b-4b) the reasons came with the code-level
    live rows, which also added any code with a live sync state of its own.

    A code has no sync of its own: each confirmed radar has its own, in ``radar_syncs``, and a code
    with none has nothing to sync to (stage 4 of retiring the code-level sync, 15 Dec 2026; the
    code's own ``timing`` state and ``timing_follows`` went with it)."""
    search = search or {}
    by_code: dict[int, list[dict]] = {}
    for radar in radars:
        by_code.setdefault(radar["iid"], []).append(radar)
    rows = []
    for iid in sorted(set(activity) | set(by_code) | set(unresolvable) | set(search)):
        heard = activity.get(iid, {})
        mine = by_code.get(iid, [])
        confirmed = [radar for radar in mine if radar["confirmed"]]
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
            # Each confirmed radar's own sync, with the counts behind its state, from the same
            # report, so a badge never joins one poll's state to another's counts.
            "radar_syncs": [_radar_sync(radar) for radar in confirmed],
            "unresolvable_reason": unresolvable.get(iid),
            "search": search.get(iid),
            # Each confirmed radar's pulse spacing, which tells radars on one code apart.
            "spacings": [
                {"id": radar["id"], "number": radar["number"], "spacing_ms": radar["fingerprint"]["spacing_ms"]}
                for radar in confirmed if radar.get("fingerprint")
            ],
        })
    return rows

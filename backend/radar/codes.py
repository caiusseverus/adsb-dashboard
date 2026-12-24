"""One summary row per code: what it hears, and which radars it has.

A code has no place of its own; only its radars have. So this says how well the data on a code
is understood, not where anything is.
"""

from __future__ import annotations


def summarise_codes(activity: dict[int, dict], radars: list[dict], search: dict[int, dict] | None = None) -> list[dict]:
    """Join the reply counts, the radar list and the radar search's state by code.

    Neither a code nor its row has a sync: each confirmed radar has its own, and the page reads that
    from the radar list everywhere, so that one radar never shows two states."""
    search = search or {}
    by_code: dict[int, list[dict]] = {}
    for radar in radars:
        by_code.setdefault(radar["iid"], []).append(radar)
    rows = []
    for iid in sorted(set(activity) | set(by_code) | set(search)):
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
            "search": search.get(iid),
            # Each confirmed radar's pulse spacing, which tells radars on one code apart.
            "spacings": [
                {"id": radar["id"], "number": radar["number"], "spacing_ms": radar["fingerprint"]["spacing_ms"]}
                for radar in confirmed if radar.get("fingerprint")
            ],
        })
    return rows

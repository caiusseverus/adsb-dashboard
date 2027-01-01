"""Warnings about the receiver's signal, worked out from the recorded minutes when a page asks.

The limits lie beyond anything seen on ordinary days: 20 days at home, a week each in Germany and
San Francisco. "Usual" is the same time of day on earlier days, since the last receiver note: a note
means that something was changed, and what came before it is no longer the usual.
"""
from statistics import median

_HOUR = 3600
_DAY = 86400

LEVELS_MIN = 10                 # minutes the levels must look wrong for
LEVELS_READINGS = 1000          # a minute with fewer says too little
SAME_PCT = 50                   # readings with the one most frequent value; ordinary minutes reach 14
MISSING_PCT = 10                # readings without a level; ordinarily none
STRONG_PCT = 15                 # messages over -3 dBFS in an hour; ordinary hours reach 8
HOURS = 3                       # hours in a row that must each be beyond a limit below
USUAL_DAYS = 14
USUAL_MIN_DAYS = 3
# What is compared with the usual: how far below it, whether as a share of it, and how many aircraft
# there usually are at that time. Fewer make the figure jump about. The number now does not count:
# a broken antenna leaves hardly any.
BELOW = {
    "signal": (4, False, 10),           # dB; ordinary days reach 2.5
    "per_aircraft": (25, True, 50),     # %; 12
    "range": (15, True, 50),            # %; 8. With 5 aircraft on New Year's morning it fell 16
}


def _mean(conn, start: int, end: int):
    """Means over a stretch of minutes, or None if over half of it is missing."""
    row = conn.execute("""
        SELECT COUNT(*) AS n, AVG(signal) AS signal, AVG(msgs) / NULLIF(AVG(aircraft), 0) AS per_aircraft,
               AVG(range) AS range, AVG(aircraft) AS aircraft, AVG(strong_pct) AS strong_pct
        FROM receiver_minutes WHERE ts >= ? AND ts < ? AND msgs IS NOT NULL
    """, (start, end)).fetchone()
    return row if row["n"] * 120 >= end - start else None


def _levels(conn, end: int) -> list[dict]:
    rows = conn.execute("""
        SELECT signal_measured AS measured, signal_missing AS missing, signal_dominant AS same
        FROM receiver_minutes WHERE ts >= ? AND ts < ? AND signal_measured + signal_missing >= ?
    """, (end - LEVELS_MIN * 60, end, LEVELS_READINGS)).fetchall()
    if len(rows) < LEVELS_MIN - 2:  # a minute or two may be lost
        return []
    missing = [100 * r["missing"] / (r["measured"] + r["missing"]) for r in rows]
    if min(missing) >= MISSING_PCT:
        return [{"kind": "missing", "value": round(median(missing), 1)}]
    same = [100 * r["same"] / r["measured"] if r["measured"] else 0 for r in rows]
    return [{"kind": "same", "value": round(median(same), 1)}] if min(same) >= SAME_PCT else []


def _below_usual(conn, end: int, since: int) -> tuple[list[dict], int]:
    now, usual, days = [], [], USUAL_DAYS
    for back in range(HOURS):
        at = end - (back + 1) * _HOUR
        hour = _mean(conn, at, at + _HOUR)
        # Each day counts once, an hour more on either side: one odd day then changes little.
        earlier = [m for d in range(1, USUAL_DAYS + 1)
                   if (start := at - d * _DAY - _HOUR) >= since and (m := _mean(conn, start, start + 3 * _HOUR))]
        days = min(days, len(earlier))
        if hour is None or days < USUAL_MIN_DAYS:
            return [], days
        now.append(hour)
        usual.append({name: median(v) if len(v := [m[name] for m in earlier if m[name] is not None]) >= USUAL_MIN_DAYS
                      else None for name in ("aircraft", *BELOW)})
    found = []
    for name, (limit, share, aircraft) in BELOW.items():
        pairs = [(n[name], u[name]) for n, u in zip(now, usual)
                 if n[name] is not None and u[name] is not None and (u["aircraft"] or 0) >= aircraft]
        if len(pairs) == HOURS and all(
                u - n >= (u * limit / 100 if share else limit) for n, u in pairs):
            found.append({"kind": name, "value": round(sum(n for n, _ in pairs) / HOURS, 1),
                          "usual": round(sum(u for _, u in pairs) / HOURS, 1)})
    return found, days


def find(db, now: int) -> dict:
    """What is wrong at the moment; ``usual_days`` tells how many days the comparison rests on."""
    with db._connect() as conn:
        last = conn.execute("SELECT MAX(ts) FROM receiver_minutes WHERE ts <= ?", (now,)).fetchone()[0]
        if last is None or now - last > 600:  # no recent minutes: the page says that there is no data
            return {"warnings": [], "usual_days": None}
        end = last + 60
        note = conn.execute("SELECT MAX(ts) FROM receiver_annotations WHERE ts <= ?", (now,)).fetchone()[0]
        warnings = _levels(conn, end)
        hour = _mean(conn, end - _HOUR, end)
        if hour and (hour["strong_pct"] or 0) > STRONG_PCT and hour["aircraft"] >= 10:
            warnings.append({"kind": "strong", "value": round(hour["strong_pct"], 1)})
        below, days = _below_usual(conn, end, note or 0)
    return {"warnings": warnings + below, "usual_days": days}

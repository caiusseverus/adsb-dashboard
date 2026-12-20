"""Take a short consistent snapshot. Run once per new output directory."""

import hashlib
import json
import os
import sqlite3
import sys
import time
from pathlib import Path

os.umask(0o077)
out = Path(sys.argv[1])
out.mkdir()
db = sqlite3.connect(Path(sys.argv[2]).resolve().as_uri() + "?mode=ro", uri=True)
db.row_factory = sqlite3.Row
db.execute("begin")


def query(sql, *params):
    return [dict(r) for r in db.execute(sql, params)]


fits = query("""select track_id,model,seq,n,ts,lat,lon,base_lat,base_lon,evidence,result
              from radar_fit_comparison order by track_id,model,seq""")
stamp = time.time()
minutes = query(
    "select ts,fresh_adsb from receiver_minutes where ts>=? order by ts",
    min(r["ts"] for r in fits) - 1800,
)
catalogue = query(
    "select id,iid,number,pin_lat,pin_lon,pin_note from radar_tracks order by iid,number,id"
)
merges = query(
    "select ts,json_extract(detail,'$.into') as track from radar_events where kind='merged' order by ts"
)
db.close()
saved = []
for r in fits:
    results = json.loads(r.pop("result") or "null")
    p = dict(roll20=[r.pop("base_lat"), r.pop("base_lon")])
    if results:
        p.update({k: results[k] for k in ("roll100", "geomed", "kalman", "hourly")})
    saved.append(p)
    e = json.loads(r.pop("evidence") or "null")
    r["ev"] = (
        {
            k: e.get(k)
            for k in (
                "v",
                "clock",
                "search_s",
                "sweeps",
                "occurrences",
                "weak_us_m",
                "halves_km",
            )
        }
        if e
        else {}
    )
with (out / "inputs.sha256").open("x") as lock:
    for k, v in [
        ("fits", fits),
        ("saved", saved),
        ("traffic", minutes),
        ("scoring", catalogue),
        ("taken", stamp),
        ("merges", merges),
    ]:
        path = out / (k + ".json")
        path.write_text(json.dumps(v, allow_nan=False))
        print(hashlib.sha256(path.read_bytes()).hexdigest(), " " + path.name, file=lock)
        print(k, len(v) if isinstance(v, list) else v)

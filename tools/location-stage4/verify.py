"""Run independently of the pin catalogue."""

import json
import sys
from collections import Counter
from itertools import groupby
from pathlib import Path
from statistics import median

import numpy as np
from radar.fit_estimators import estimate
from radar.hourly_medians import HourlyMedians

root = Path(sys.argv[1])
fits = json.loads((root / "fits.json").read_text())
saved = json.loads((root / "saved.json").read_text())
rows = [json.loads(x) for x in (root / "predictions.jsonl").open()]
index = {(p["i"], p["m"], p["s"], p["mode"]): p for p in rows}
assert len(index) == len(rows) == len(fits) + sum(f["ev"].get("v") == 1 for f in fits)
count = Counter()
for key, g in groupby(
    zip(fits, saved, strict=True), lambda v: (v[0]["track_id"], v[0]["model"])
):
    a = list(g)
    for mode in ["native", "recorded"]:
        chosen = []
        last = {}
        prev = None
        pts = []
        buckets = HourlyMedians()
        pr = None
        recent = []
        for r, z in a:
            if mode == "native" and r["ev"].get("v") != 1:
                continue
            p = index[*key, r["seq"], mode]
            pts.append([r["lat"], r["lon"]])
            recent.append(r)
            assert p["n"] == len(pts)
            assert p["ts"] == r["ts"]
            w = [t for t in recent if 0 <= r["ts"] - t["ts"] < 10800]
            assert [median(t[k] for t in w) for k in ("lat", "lon")] == p["est"][
                "three_hour"
            ]
            if mode == "recorded":
                if len(w) < 20:
                    count["short_three_hour"] += 1
                if len(pts) >= 20:
                    calculated = np.median(pts[-20:], axis=0)
                    if not np.allclose(calculated, z["roll20"], rtol=0, atol=1e-9):
                        count["roll20_mismatch"] += 1
                count["saved"] += 1
            else:
                buckets.add(r["ts"], *pts[-1])
                assert p["est"]["hourly"] == buckets.position()
                assert np.allclose(p["est"]["roll20"], np.median(pts[-20:], axis=0))
                if len(pts) == 1 or len(pts) % 13 == 0:
                    cold = estimate(pts)
                    for k in ("geomed", "kalman", "roll100"):
                        assert np.allclose(cold[k], p["est"][k], atol=1e-10, rtol=0)
                count["native"] += 1
            ev = r["ev"]
            if ev:
                c = ev["clock"]
                clock = (c["src"], c["epoch"])
                lo, hi = ev["search_s"]
                assert lo < hi and ev["sweeps"] and ev["occurrences"] >= ev["sweeps"]
                assert p["new"] == (lo > last.get(clock, -float("inf")))
                if p["new"]:
                    last[clock] = hi
                    chosen.append(r)
                    if mode == "native":
                        count["disjoint"] += 1
                else:
                    assert p["est"]["disjoint"] == pr["est"]["disjoint"]
                assert p["retained"] == len(chosen)
                assert all(np.isfinite(x).all() for x in p["est"].values())
                if mode == "recorded":
                    assert (
                        p["est"]["disjoint"]
                        == index[*key, r["seq"], "native"]["est"]["disjoint"]
                    )
            pr = p
print(count)

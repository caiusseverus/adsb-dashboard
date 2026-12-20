"""References are opened only after freezing predictions."""

import csv
import hashlib
import json
import math
import sys
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median

import numpy as np

out = Path(sys.argv[1])
for name in ("inputs", "predictions"):
    for line in (out / (name + ".sha256")).read_text().splitlines():
        h, f = line.split()
        assert hashlib.sha256((out / f).read_bytes()).hexdigest() == h


def load(k):
    return json.loads((out / (k + ".json")).read_text())


def write(name, rows):
    if not rows:
        raise SystemExit(
            f"No eligible rows for {name}. Check scoring references and traffic coverage."
        )
    with (out / (name + ".csv")).open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=rows[0])
        w.writeheader()
        w.writerows(rows)


def distance(a, b):
    p, q = map(math.radians, a)
    x, y = map(math.radians, b)
    return 12742000 * math.asin(
        math.sqrt(
            math.sin((p - x) / 2) ** 2
            + math.cos(x) * math.cos(p) * math.sin((q - y) / 2) ** 2
        )
    )


def regime(v):
    if len(v) < 24:
        return "missing"
    return "quiet" if median(v) < 50 else "busy" if median(v) >= 150 else "middle"


def aggregate(a, key):
    return median(r[key] for r in a)


traffic = {r["ts"]: r["fresh_adsb"] for r in load("traffic")}
pins = {
    r["id"]: r
    for r in load("scoring")
    if r["pin_lat"] is not None and r["pin_lon"] is not None
}
flags = out / "uncertain.txt"
uncertain = {int(x) for x in flags.read_text().split()} if flags.exists() else set()
merged = {r["track"] for r in load("merges")}
methods = [
    "roll20",
    "roll100",
    "geomed",
    "kalman",
    "hourly",
    "three_hour",
    "disjoint",
    "quality_hourly",
]
saved = {}
recent = defaultdict(list)
for r, z in zip(load("fits"), load("saved"), strict=True):
    key = (r["track_id"], r["model"])
    recent[key].append([r["lat"], r["lon"], r["seq"]])
    w = recent[key][-20:]
    same = (
        len(w) == 20
        and w[-1][2] - w[0][2] == 19
        and distance([median(x) for x in list(zip(*w))[:2]], z["roll20"]) < 0.01
    )
    saved[key + (r["seq"],)] = (z, same)
pred = []
prior = {}
for line in (out / "predictions.jsonl").open():
    r = json.loads(line)
    i = r["i"]
    key = (i, r["m"], r["mode"])
    if i not in pins:
        continue
    t = pins[i]
    ref = (t["pin_lat"], t["pin_lon"])
    assert r["m"] == 2
    z, r["same"] = saved[i, r["m"], r["s"]]
    if r["mode"] == "recorded":
        r["est"].update(z)
    end = int(r["ts"] // 60) * 60
    v = [traffic[k] for k in range(end - 1800, end, 60) if traffic.get(k) is not None]
    r["traffic"] = regime(v)
    r["nonzero"] = regime([x for x in v if x > 0])
    r["bin"] = int(r["ts"] // 1800)
    r["err"] = {k: distance(p, ref) for k, p in r["est"].items() if p is not None}
    r["step"] = {
        k: distance(p, prior[key][k])
        for k, p in r["est"].items()
        if p is not None and prior.get(key, {}).get(k) is not None
    }
    prior[key] = r["est"]
    pred.append(r)
print(
    "pinned",
    len(pins),
    "with fits",
    len(set(r["i"] for r in pred)),
    "native",
    len(set(r["i"] for r in pred if r["native"])),
)
groups = defaultdict(lambda: defaultdict(list))
counts = Counter()
for r in pred:
    cold = r["mode"] == "native"
    valid = r["n"] > 20 and (cold or r["same"])
    if cold:
        modes = ["native_all", "native_post20" if valid else "native_start"]
        if valid and r["new"]:
            modes.append("new_only")
        if valid and r["ts"] - r["origin"] >= 10800:
            modes.append("warmed_3h")
    elif valid:
        modes = ["full_history"]
        if r["native"]:
            modes.append("operational")
    else:
        continue
    if cold or valid:
        counts[r["mode"], r["traffic"]] += 1
    for mode in modes:
        for period in ("both", r["traffic"]):
            if period in ("quiet", "busy", "both"):
                groups[mode, period, r["i"]][r["bin"]].append(r)
        if mode == "native_post20" and r["nonzero"] in ("quiet", "busy"):
            groups["no_zeros", r["nonzero"], r["i"]][r["bin"]].append(r)
print(counts)
rows = []
for (mode, period, i), bins in sorted(groups.items()):
    t = pins[i]
    iid = t["iid"]
    label = (f"II-{iid}" if iid < 16 else f"SI-{iid - 16}") + (
        f"/{t['number']}" if t["number"] is not None else ""
    )
    a = [r for g in bins.values() for r in g]
    names = methods[:6] if mode == "full_history" else methods
    assert all(all(k in r["err"] for k in names) for r in a)
    for k in names:
        block = [median(r["err"][k] for r in g) for g in bins.values()]
        moves = [
            median(r["step"][k] for r in g if k in r["step"])
            for g in bins.values()
            if any(k in r["step"] for r in g)
        ]
        ages = [r["age_min"] for r in a if r["age_min"] is not None]
        rows.append(
            dict(
                mode=mode,
                period=period,
                iid=iid,
                radar=label,
                track=i,
                uncertain=i in uncertain,
                site=t["pin_note"] or "",
                method=k,
                blocks=len(bins),
                updates=len(a),
                p50=median(block),
                p90=np.percentile(block, 90),
                final=a[-1]["err"][k],
                step=median(moves) if moves else None,
                withheld=0,
                admissions=sum(r["new"] for r in a) if k == "disjoint" else None,
                age_min=median(ages) if k == "disjoint" and ages else None,
                three_hour_fits=median(r["count3"] for r in a)
                if k == "three_hour"
                else None,
            )
        )
index = {(r["mode"], r["period"], r["track"], r["method"]): r for r in rows}
summary = []
for r in rows:
    mode, p, i = r["mode"], r["period"], r["track"]
    r["matched"] = all(
        index.get((mode, t, i, "roll20"), {}).get("blocks", 0) >= 3
        for t in ("busy", "quiet")
    )
    for base in ("roll20", "hourly"):
        r["vs_" + base] = r["p50"] - index[mode, p, i, base]["p50"]
write("tracks", rows)
for selection in ("matched", "period_only", "no_uncertain", "no_merges"):
    if selection == "no_uncertain" and not uncertain:
        continue
    cohort = defaultdict(list)
    for r in rows:
        if r["blocks"] < 3 or (selection != "period_only" and not r["matched"]):
            continue
        if selection == "no_uncertain" and r["uncertain"]:
            continue
        if selection == "no_merges" and r["track"] in merged:
            continue
        cohort[r["mode"], r["period"], r["method"]].append(r)
    for (mode, p, k), a in cohort.items():
        u = dict(
            cohort=selection,
            mode=mode,
            period=p,
            method=k,
            tracks=len(a),
            updates=sum(r["updates"] for r in a),
            blocks=sum(r["blocks"] for r in a),
        )
        for f in ("p50", "p90", "final", "step", "vs_roll20", "vs_hourly"):
            values = [r[f] for r in a if r[f] is not None]
            u[f] = median(values) if values else None
        for f in ("vs_roll20", "vs_hourly"):
            u["win_" + f] = sum(r[f] < -0.01 for r in a)
            u["loss_" + f] = sum(r[f] > 0.01 for r in a)
        summary.append(u)
write("summary", summary)

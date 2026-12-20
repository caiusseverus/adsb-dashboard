"""Pin-free sample and timing audit, reference presence used only for reported cohorts."""

import csv
import datetime
import json
import statistics
import sys
from collections import Counter
from pathlib import Path

out = Path(sys.argv[1])


def read(k):
    return json.loads((out / (k + ".json")).read_text())


def stamp(t):
    return datetime.datetime.fromtimestamp(t, datetime.timezone.utc).strftime(
        "%m-%d %H:%M:%S"
    )


m = {r["ts"]: r["fresh_adsb"] for r in read("traffic")}
a = list(csv.DictReader((out / "tracks.csv").open()))
p = list(map(json.loads, (out / "predictions.jsonl").open()))
print("Snapshot UTC", stamp(read("taken")))
for mode in ["native", "recorded"]:
    d = [v for v in p if v["mode"] == mode]
    if not d:
        continue
    print(
        mode,
        len(d),
        stamp(min(r["ts"] for r in d)),
        stamp(max(r["ts"] for r in d)),
        len({r["i"] for r in d}),
        Counter(k for r in d for k, v in r["est"].items() if v is None),
    )
for name in ["native_post20", "operational"]:
    ids = {int(r["track"]) for r in a if r["mode"] == name and r["matched"] == "True"}
    for period in ["quiet", "busy"]:
        x = []
        for r in p:
            if (
                r["i"] not in ids
                or r["mode"] != ("native" if name == "native_post20" else "recorded")
                or not r["native"]
                or r["n"] <= 20
            ):
                continue
            end = int(r["ts"] // 60) * 60
            v = [m[k] for k in range(end - 1800, end, 60) if m.get(k) is not None]
            if len(v) < 24:
                continue
            q = statistics.median(v)
            if (period == "quiet" and q < 50) or (period == "busy" and q >= 150):
                x.append(r)
        if not x:
            print(name, period, "no matched updates")
            continue
        print(
            name,
            period,
            "before merge-window exclusions",
            len(x),
            stamp(min(r["ts"] for r in x)),
            stamp(max(r["ts"] for r in x)),
            "hours measured",
            Counter(r["measured"] for r in x),
            "under three hours",
            sum(r["ts"] - r["origin"] < 10800 for r in x),
            "retained count median",
            statistics.median(r["retained"] for r in x),
        )
        if name == "native_post20":
            print(
                "estimates exactly equivalent to roll100 within 1e-9 deg",
                sum(
                    max(
                        abs(u - v)
                        for u, v in zip(r["est"]["three_hour"], r["est"]["roll100"])
                    )
                    < 1e-9
                    for r in x
                ),
            )
            print(
                "distinct disjoint windows in quiet/busy",
                sum(r["new"] for r in x),
                "n",
                len(x),
            )

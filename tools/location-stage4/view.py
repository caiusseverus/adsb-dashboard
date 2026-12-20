import csv
import sys

for r in csv.DictReader(open(sys.argv[1] + "/summary.csv")):
    if r["cohort"] != "matched" or r["period"] == "both":
        continue
    if r["mode"] not in [
        "native_post20",
        "operational",
        "full_history",
        "native_all",
    ] and r["method"] not in ["hourly", "quality_hourly"]:
        continue
    print(
        r["mode"],
        r["period"],
        r["method"],
        r["tracks"],
        r["updates"],
        *[
            round(float(r[k]), 1) if r[k] else "-"
            for k in ["p50", "p90", "step", "vs_roll20", "vs_hourly"]
        ],
        r["win_vs_hourly"],
        r["loss_vs_hourly"],
    )

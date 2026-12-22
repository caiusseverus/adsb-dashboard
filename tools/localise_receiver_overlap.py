"""Independent receiver feasibility, not a substitute for local evaluation truth."""
from bisect import bisect_left
from collections import Counter, defaultdict
import json
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

from localise_holdout_decode import decode
from localise_holdout_score import qualified
from localise_holdout_seal import CALIBRATION
from localise_truth_audit import split


def load(folder):
    # Bound cost and disk use. Restrict comparisons to the shared interval below.
    with TemporaryDirectory() as tmp:
        with (folder / "raw.beast").open("rb") as source:
            (Path(tmp) / "raw.beast").write_bytes(source.read(64 * 1024 * 1024))
        _, points, counts = decode(Path(tmp))
    start = json.loads((folder / "index.ndjson").read_text().splitlines()[0])["wall"]
    rows = defaultdict(list)
    for t, a, lat, lon, nic, nac, alt in points:
        rows[a].append((start*1e6 + t, lat, lon, nic, nac, alt))
    return rows, start, start + counts["duration_s"]


def offsets(primary, other):
    # Match identical globally decoded coordinates and address, reject repeated
    # coordinates. Estimate clock offset independently in each minute.
    deltas = defaultdict(list)
    for a in primary.keys() & other.keys():
        by_position = defaultdict(list)
        for t, y, x, *_ in other[a]:
            by_position[y, x].append(t)
        for t, y, x, *_ in primary[a]:
            times = by_position.get((y, x), [])
            if len(times) == 1 and abs(t-times[0]) < 3e6:
                deltas[int(t//60e6)].append(t-times[0])
    return {k: median(v) for k, v in deltas.items() if len(v) >= 20
            and median(abs(x-median(v)) for x in v) < 100000}


def compare(receivers):
    policy = json.loads((CALIBRATION / "evaluation-v1.json").read_text())["evaluation"]
    start = int(max(data[1] for data in receivers.values())) + 15
    stop = min(start+900, int(min(data[2] for data in receivers.values()))-15)
    if stop <= start:
        raise ValueError("No overlap")
    streams = {name: {a:split(rows) for a, rows in tracks.items()}
               for name, (tracks, _, _) in receivers.items()}
    output = {"overlap_s":stop-start, "receivers":{}}
    for name, (primary, _, _) in receivers.items():
        clocks = {k: offsets(primary, data[0]) for k, data in receivers.items() if k != name}
        counts = Counter()
        for a, (track, meta) in streams[name].items():
            for sec in range(start, stop, 5):
                t = sec*1e6
                i = bisect_left(track, (t,))
                if i == 0 or i == len(track) or max(t-track[i-1][0], track[i][0]-t) > 30e6:
                    continue
                _, reason = qualified(track, meta, t, policy)
                counts["attempts"] += 1
                counts[reason] += 1
                if reason == "scored":
                    continue
                available = rescued = False
                for key, mapping in clocks.items():
                    shift = mapping.get(int(t//60e6))
                    if shift is None:
                        continue
                    available = True
                    if a not in streams[key]:
                        continue
                    truth, _ = qualified(*streams[key][a], t-shift, policy)
                    if truth is not None:
                        counts["rescued_by_"+key] += 1
                        rescued = True
                if available:
                    counts["aligned_failures"] += 1
                if rescued:
                    counts["rescued"] += 1
                    counts["rescued_"+reason] += 1
        output["receivers"][name] = counts
    return output


if __name__ == "__main__":
    root = Path("work/radar-site-fit/offline")
    receivers = {n:load(root/n) for n in ("abcd_1", "abcd_2", "abcd_4")}
    print(json.dumps(compare(receivers), indent=2))

"""Convert private Beast sessions into disjoint blind inputs and quality sidecars."""
from collections import Counter, defaultdict
from pathlib import Path
import argparse
import csv
import hashlib
import json
import os

import decode_cffi
from signal_utils import raw_signal_to_dbfs

MLAT_MAGIC = 0xFF004D4C4154


def quality(msg, status, us):
    # Airborne operational status ME 41-43 version, 44 NIC-A, 45-48 NACp.
    # Conservative airborne NIC lower bound (readsb track.c compute_nic).
    if status is None or not 0 <= us - status[0] <= 15e6:
        return 0, 0
    _, version, nic_a, nacp = status
    if version not in (1, 2) or not 1 <= nacp <= 11:
        return 0, 0
    tc = msg[4] >> 3
    nic = {9: 11, 10: 10, 12: 7, 20: 11, 21: 10}.get(tc, 0)
    if tc == 11:
        nic = 9 if nic_a and (version == 1 or msg[4] & 1) else 8
    return nic, nacp


def decode(folder):
    parser, batcher = decode_cffi.BeastParser(), decode_cffi.DecodeBatcher()
    status, pairs = {}, defaultdict(lambda: [None, None])
    replies, points, counts = [], [], Counter()
    first = last = None
    with (folder / "raw.beast").open("rb") as raw:
        while chunk := raw.read(8192):
            frames, malformed = parser.parse_chunk(chunk)
            counts["malformed"] += malformed
            batch = [(f["raw"], f["signal"], f["timestamp"]) for f in frames
                     if f["type"] in (0x32, 0x33) and f["timestamp"] not in (0, MLAT_MAGIC)]
            for (msg, signal, ticks), d in zip(batch, batcher.decode_batch(batch)):
                if not d or d["correctedbits"] or d["df"] not in (11, 17):
                    continue
                if last is not None and ticks < last - 12_000_000:
                    raise ValueError("Receiver reset")
                first = ticks if first is None else first
                last = ticks
                us = round((ticks - first) / 12, 3)
                address = d["addr"]
                if d["df"] == 11:
                    if d["iid"]:
                        replies.append((us, address, d["iid"], raw_signal_to_dbfs(signal)))
                    continue
                if d["addrtype"] != 0:
                    continue
                tc = msg[4] >> 3
                if tc == 31:
                    if msg[4] & 7 == 0:
                        status[address] = us, msg[9] >> 5, (msg[9] >> 4) & 1, msg[9] & 15
                    else:
                        status.pop(address, None)
                    continue
                if tc == 29 and address in status:
                    # A newer target-state report can invalidate operational NACp.
                    nacp = ((msg[8] & 1) << 3) | (msg[9] >> 5)
                    status[address] = (*status[address][:3], nacp)
                    continue
                if not (9 <= tc <= 18 or 20 <= tc <= 22) or "cpr_lat" not in d or d["airground"] != 2:
                    continue
                odd = int(d["cpr_odd"])
                pair = pairs[address]
                pair[odd] = (us, d["cpr_lat"], d["cpr_lon"], *quality(msg, status.get(address), us))
                other = pair[1-odd]
                if not other or not 0 < us - other[0] <= 10e6:
                    continue
                pos = decode_cffi.solve_cpr_airborne(*pair[0][1:3], *pair[1][1:3], odd)
                if pos is None:
                    continue
                nic, nacp = (min(pair[0][k], pair[1][k]) for k in (3, 4))
                points.append((us, address, *pos, nic, nacp, d.get("baro_alt")))
    counts.update(replies=len(replies), global_positions=len(points), duration_s=round((last-first)/12e6, 3))
    return replies, points, counts


def bucket(address):
    return int(hashlib.sha256(f"stage45:{address}".encode()).hexdigest(), 16) % 3 + 1


def prepare(folder, number, excluded):
    replies, points, counts = decode(folder)
    heard = {a for _, a, *_ in replies}
    airborne = {a for _, a, *_ in points}
    targets = {a for a in heard & airborne - excluded if bucket(a) == number}
    if not targets:
        raise ValueError("No eligible cohort")
    (folder / "targets").write_text("".join(f"{a}\n" for a in sorted(targets)))
    with (folder / "truth-quality.csv").open("x") as output:
        writer = csv.writer(output)
        writer.writerows(p for p in sorted(points) if p[1] in targets)
    wall = json.loads((folder / "index.ndjson").read_text().splitlines()[0])["wall"]
    rows = [(t, 0, a, code, f"{signal:.2f}", "", "") for t, a, code, signal in replies]
    rows += [(t, 1, a, "", "", y, x) for t, a, y, x, *_ in points]
    rows.sort(key=lambda row: row[:3])
    for variant in ("blind", "original", "changed"):
        dest = folder if variant == "blind" else folder / variant
        if dest != folder:
            dest.mkdir()
            (dest / "targets").write_bytes((folder / "targets").read_bytes())
        with (dest / "blind.csv").open("x") as stream:
            for time, pos, address, code, signal, lat, lon in rows:
                if pos and address in targets and variant == "changed":
                    lat, lon = -lat, -lon
                if pos and address in targets and variant == "blind":
                    continue
                stream.write(f"{'p' if pos else 'r'},{wall+time/1e6:.6f},{time:.3f},{code},{address},{signal},{lat},{lon}\n")
    counts.update(targets=len(targets), heard=len(heard), airborne=len(airborne), wall_start=wall)
    (folder / "capture.json").write_text(json.dumps(counts, indent=2))
    print(folder, counts)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    excluded = set(map(int, Path(".docs/localise-phase4/calibration/excluded").read_text().split()))
    prepare(args.folder, int(args.folder.name[-1]), excluded)

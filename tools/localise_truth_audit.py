"""Audit global CPR gaps. No inferred samples or aircraft interpolation in the decoder."""
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from pathlib import Path
import csv
import json

import decode_cffi
from localise_holdout_decode import MLAT_MAGIC, quality
from localise_holdout_score import qualified
from localise_holdout_seal import CALIBRATION


def raw_positions(folder, targets):
    parser, decoder = decode_cffi.BeastParser(), decode_cffi.DecodeBatcher()
    first, status = None, {}
    frames = defaultdict(list)
    with (folder / "raw.beast").open("rb") as stream:
        while chunk := stream.read(8192):
            packets, _ = parser.parse_chunk(chunk)
            batch = [(p["raw"], p["signal"], p["timestamp"]) for p in packets
                     if p["type"] in (0x32, 0x33) and p["timestamp"] not in (0, MLAT_MAGIC)]
            for (msg, _, tick), d in zip(batch, decoder.decode_batch(batch)):
                if not d or d["correctedbits"] or d["df"] not in (11, 17):
                    continue
                if first is None:
                    first = tick
                a = d["addr"]
                if a not in targets or d["df"] != 17 or d["addrtype"] != 0:
                    continue
                t = round((tick-first)/12, 3)
                tc = msg[4] >> 3
                if tc == 31:
                    if msg[4] & 7:
                        status.pop(a, None)
                    else:
                        status[a] = (t, msg[9] >> 5, (msg[9] >> 4) & 1, msg[9] & 15)
                elif tc == 29 and a in status:
                    status[a] = (*status[a][:3], ((msg[8] & 1) << 3) | (msg[9] >> 5))
                elif (9 <= tc <= 18 or 20 <= tc <= 22) and "cpr_lat" in d and d["airground"] == 2:
                    frames[a].append((t, int(d["cpr_odd"]), d["cpr_lat"], d["cpr_lon"],
                                      *quality(msg, status.get(a), t), d.get("baro_alt")))
    return frames


def recover(frames, known):
    """Only in external truth. Decode an unpaired frame at its own time using the next opposite parity."""
    following = {}
    for frame in reversed(frames):
        time, odd = frame[:2]
        other = following.get(1-odd)
        following[odd] = frame
        if time in known or not other or not 0 < other[0]-time <= 10e6:
            continue
        even, odd_frame = (other, frame) if odd else (frame, other)
        point = decode_cffi.solve_cpr_airborne(*even[2:4], *odd_frame[2:4], odd)
        if point is not None:
            yield (time, *point, min(frame[4], other[4]), min(frame[5], other[5]), frame[6])


def tracks_from(folder):
    tracks = defaultdict(list)
    with (folder / "truth-quality.csv").open() as stream:
        for t, a, y, x, nic, nac, alt in csv.reader(stream):
            tracks[int(a)].append((float(t), float(y), float(x), int(nic), int(nac), int(alt) if alt else None))
    return tracks


def split(rows):
    return [row[:3] for row in rows], [row[3:] for row in rows]


def audit(folder):
    policy = json.loads((CALIBRATION / "evaluation-v1.json").read_text())["evaluation"]
    tracks = tracks_from(folder)
    frames = raw_positions(folder, set(tracks))
    base, augmented, times = {}, {}, {}
    counts = Counter()
    # One-second bins of direct global positions across other aircraft.
    # Require traffic in every complete second of a failed interval.
    traffic = defaultdict(set)
    with (folder / "original/blind.csv").open() as stream:
        for kind, _, time, _, addr, *_ in csv.reader(stream):
            if kind == "p":
                traffic[int(float(time)//1e6)].add(int(addr))
    for a, rows in tracks.items():
        times[a] = sorted(r[0] for r in frames[a])
        known = {r[0] for r in rows}
        if not known.issubset(times[a]):
            raise ValueError("Inconsistent CPR clocks")
        extra = list(recover(frames[a], known))
        counts["additional_points"] += len(extra)
        base[a] = split(rows)
        augmented[a] = split(sorted(rows+extra, key=lambda r:r[0]))
    for a, _, fix in json.loads((folder / "sealed.json").read_text()):
        if "point" not in fix:
            continue
        t = fix["reference_us"]
        _, before = qualified(*base[a], t, policy)
        _, after = qualified(*augmented[a], t, policy)
        counts["before_"+before] += 1
        counts["after_"+after] += 1
        if before != after:
            counts[before+"_to_"+after] += 1
        if before != "gap":
            continue
        track = base[a][0]
        i = bisect_left(track, (t,))
        intervals = [(j, track[j][0], track[j+1][0]) for j in range(i-2, i+1)
                     if track[j+1][0]-track[j][0] > 5e6]
        if not intervals:
            counts["duplicate_time"] += 1
            continue
        counts["bracket" if any(j == i-1 for j, _, _ in intervals) else "context_only"] += 1
        continuous = True
        missing = False
        for _, left, right in intervals:
            continuous &= all(traffic[k] - {a} for k in range(int(left//1e6)+1, int(right//1e6)))
            inside = times[a][bisect_right(times[a], left):bisect_left(times[a], right)]
            if not inside:
                counts["no_frame_intervals"] += 1
            chain = [left, *inside, right]
            missing |= any(v-u > 5e6 for u, v in zip(chain, chain[1:]))
        counts["other_traffic_continuous"] += continuous
        counts["raw_gap" if missing else "pairing_only"] += 1
    return counts


if __name__ == "__main__":
    root = Path(".docs/localise-phase4/evaluation-v1")
    sessions = {p.name: audit(p) for p in sorted(root.glob("session*"))}
    print(json.dumps(dict(sessions=sessions, total=sum(sessions.values(), Counter())), indent=2))

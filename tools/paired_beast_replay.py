#!/usr/bin/env python3
"""Run identical, isolated Beast TCP replay against two dashboard worktrees."""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter, deque
import gzip
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import queue
try:
    import resource
except ImportError:  # Windows
    resource = None
import statistics
import subprocess
import sys
import tempfile
import time


TICKS_PER_S = 12_000_000
SAMPLE_LIMIT = 32768
PAYLOADS = (
    (0x32, "5D40621D4F94D0"),  # IID zero: acquisition but not directed
    (0x32, "5D40621D4F94D7"),
    (0x33, "8D4840D6202CC371C32CE0576098"),
    (0x32, "5D40621D4F94D8"),
    (0x33, "8D4840D6202CC371C32CE0576098"),
    (0x33, "8D00000000000000000000000000"),  # intentionally bad CRC
    (0x31, "1234"),  # intentionally filtered Mode A/C
)


def update_reply_digest(digest, elapsed_us, iid, icao):
    digest.update(f"{elapsed_us:.3f},{iid},{icao}\n".encode("ascii"))


def fixture(path, groups):
    """Truth from frame construction; never import the production decoder."""
    digest = hashlib.sha256()
    counts = Counter()
    step = 6000  # 2,000 nominal ticks-labelled frames per capture second
    with path.open("wb") as out:
        out.write(b"\x00\xff\x1a\x00")
        for i in range(groups):
            for j, (kind, raw_hex) in enumerate(PAYLOADS):
                index = i * len(PAYLOADS) + j
                ticks = TICKS_PER_S + index * step
                body = ticks.to_bytes(6, "big") + b"\x1a" + bytes.fromhex(raw_hex)
                out.write(bytes((0x1A, kind)) + body.replace(b"\x1a", b"\x1a\x1a"))
                if j in (1, 3):
                    iid = 7 if j == 1 else 8
                    counts[str(iid)] += 1
                    update_reply_digest(digest, index * step / 12, iid, 0x40621D)
    return {
        "frames_offered": 6 * groups, "accepted": 5 * groups, "rejected": groups,
        "accepted_by_df": {"11": 3 * groups, "17": 2 * groups},
        "malformed_bytes": 4, "mode_ac_skipped": groups,
        "directed_by_iid": dict(counts), "directed_order_sha256": digest.hexdigest(),
        "nominal_capture_hz": 2000,
    }


class MeteredFIFO(deque):
    """Wrap the storage, not admission/batching; mutations hold the real queue lock."""

    def __init__(self, sentinel):
        super().__init__()
        self.sentinel = sentinel
        self.stamps = deque()
        self.added = self.removed = self.peak = 0
        self.peak_age_ns = 0
        self.ages = deque(maxlen=SAMPLE_LIMIT)

    def append(self, item):
        super().append(item)
        stamp = None if item is self.sentinel else time.monotonic_ns()
        self.stamps.append(stamp)
        if stamp is not None:
            self.added += 1
            self.peak = max(self.peak, len(self))

    def extend(self, items):
        # The radar producer uses bulk extend; one timestamp for that admission.
        stamp = time.monotonic_ns()
        items = tuple(items)
        super().extend(items)
        self.stamps.extend(None if item is self.sentinel else stamp for item in items)
        self.added += sum(item is not self.sentinel for item in items)
        self.peak = max(self.peak, len(self))

    def popleft(self):
        item = super().popleft()
        stamp = self.stamps.popleft()
        if stamp is not None:
            self.removed += 1
            age = time.monotonic_ns() - stamp
            self.ages.append(age)
            self.peak_age_ns = max(self.peak_age_ns, age)
        return item

    def report(self):
        ordered = sorted(self.ages)
        def quantile(fraction):
            if not ordered:
                return None
            return round(ordered[min(len(ordered) - 1, int(len(ordered) * fraction))] / 1e6, 6)
        return {
            "enqueued": self.added, "dequeued": self.removed, "peak_frames": self.peak,
            "age_tail_count": len(ordered), "age_ms_p50": quantile(.50),
            "age_ms_p95": quantile(.95), "age_ms_p99": quantile(.99),
            "age_ms_max_all": round(self.peak_age_ns / 1e6, 6) if ordered else None,
        }


def open_capture(path):
    return gzip.open(path, "rb") if path.suffix == ".gz" else path.open("rb")


async def replay(args, solver=None):
    sys.path.insert(0, str(args.checkout / "backend"))
    import main
    import config
    import aircraft_state
    import beast_client
    from frame_queue import FrameQueue

    config.INGEST_MODE = "beast"
    config.DECODE_BATCH_SIZE = config.DECODE_BATCH_SIZE_MAX = args.batch
    if solver is None:
        config.RECEIVER_LAT = config.RECEIVER_LON = None
    config.MAX_RANGE_NM = 300
    if args.mode == "python":
        aircraft_state._NATIVE_DECODE = False
        beast_client._decode_cffi = None
    if solver is None:
        main.state = aircraft_state.AircraftState()
    main._msg_queue = FrameQueue(maxsize=args.capacity)
    main._radar_queue = queue.Queue(maxsize=args.radar_capacity)
    frame_fifo = main._msg_queue.queue = MeteredFIFO(main._DECODE_SENTINEL)
    radar_fifo = main._radar_queue.queue = MeteredFIFO(main._RADAR_SENTINEL)

    offered = total_bytes = bytes_last_before = tagged = 0
    begin_send = end_send = planned_span = None
    directed = Counter()
    radar_offered = Counter()
    reply_digest = hashlib.sha256()
    capture_digest = hashlib.sha256()
    transfer = asyncio.get_running_loop().create_future()

    def enqueue(frames):
        nonlocal offered
        offered += len(frames)
        main._enqueue_frames(frames)

    production_sink = main.code_models.radar_core_batch_sink if solver is not None else None
    if solver is not None and not callable(production_sink):
        raise RuntimeError("configured replay has no production radar batch sink")

    def radar_sink(events):
        nonlocal tagged
        tagged += observe_radar_batch(events, directed, reply_digest, production_sink)

    main.code_models.radar_core_batch_sink = radar_sink
    original_stage = main._enqueue_radar_events

    def offer_stage(events, **kwargs):
        radar_offered.update(str(event[1]) for event in events)
        original_stage(events, **kwargs)

    main._enqueue_radar_events = offer_stage

    async def send(_reader, writer):
        nonlocal total_bytes, bytes_last_before, begin_send, end_send, planned_span
        try:
            begin_send = time.monotonic()
            with open_capture(args.capture) as data:
                chunks = solver.paced_chunks(data) if solver is not None else (
                    (chunk, None) for chunk in iter(lambda: data.read(args.chunk), b"")
                )
                for chunk, planned in chunks:
                    if planned is None and args.rate:
                        planned = total_bytes / args.rate
                    if planned is not None:
                        await asyncio.sleep(max(0, begin_send + planned - time.monotonic()))
                        planned_span = planned
                    writer.write(chunk)
                    await writer.drain()
                    bytes_last_before = total_bytes
                    total_bytes += len(chunk)
                    capture_digest.update(chunk)
                    end_send = time.monotonic()
                    await asyncio.sleep(0)
            transfer.set_result(None)
        except Exception as exc:
            if not transfer.done():
                transfer.set_exception(exc)
        finally:
            writer.close()
            await writer.wait_closed()

    if solver is not None:
        await solver.start(main)
    server = await asyncio.start_server(send, "127.0.0.1", 0)
    radar = main._start_radar_processor()
    decoder = main._start_msg_processor()
    client = beast_client.BeastClient("127.0.0.1", server.sockets[0].getsockname()[1], name="paired-replay", on_batch=enqueue)
    client._running = True
    start_wall, start_cpu = time.perf_counter(), time.process_time()
    async with server:
        try:
            await asyncio.wait_for(client._connect_and_read(), args.timeout)
        except ConnectionError as exc:
            if str(exc) != "Remote closed the connection":
                raise
            await transfer
        finally:
            if transfer.done() and not transfer.cancelled():
                transfer.exception()
            else:
                transfer.cancel()
            main._stop_queue_worker(decoder, main._msg_queue, main._DECODE_SENTINEL)
            main._stop_queue_worker(radar, main._radar_queue, main._RADAR_SENTINEL)
    elapsed, cpu = time.perf_counter() - start_wall, time.process_time() - start_cpu
    if decoder.is_alive() or radar.is_alive() or main._msg_queue.qsize() or main._radar_queue.qsize():
        raise RuntimeError("nonempty queue or worker still live; run is incomplete")
    parser_mode = "native" if client._native_parser is not None else "python"
    decoder_mode = "native" if aircraft_state._NATIVE_DECODE else "python"
    if (parser_mode, decoder_mode) != (args.mode, args.mode):
        raise RuntimeError(f"requested {args.mode} but got {(parser_mode, decoder_mode)}")
    if not total_bytes:
        raise RuntimeError("no capture bytes sent")
    decode = main.state.get_beast_decode_stats()
    stage_delivered = sum(directed.values())
    if not (
        offered == frame_fifo.added + main._msg_drops
        and frame_fifo.added == frame_fifo.removed == decode["accepted"] + decode["rejected"]
        and sum(radar_offered.values()) == radar_fifo.added + main._radar_drops
        and radar_fifo.added == radar_fifo.removed
        and stage_delivered <= radar_fifo.removed
        and not main.code_models.memory_stats()["worker_sink_failures"]
        and not getattr(main, "_decoder_shutdown_drops", 0)
    ):
        raise RuntimeError("non-conservation between parser, decode or radar stage / sink error")
    span = end_send - begin_send
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss if resource is not None else None
    if rss is not None and sys.platform != "darwin":  # bytes on macOS, KiB on Linux
        rss *= 1024
    return {
        "capture_sha256": capture_digest.hexdigest(), "capture_bytes": total_bytes,
        "parser": parser_mode, "decoder": decoder_mode, "frames_offered": offered,
        "malformed_bytes": beast_client.malformed_bytes, "mode_ac_skipped": beast_client.mode_ac_skipped,
        "decode": decode, "frame_queue_drops": main._msg_drops, "frame_fifo": frame_fifo.report(),
        "radar_queue_drops": main._radar_drops, "radar_stage_fifo": radar_fifo.report(),
        "radar_stage_offered_by_iid": dict(radar_offered),
        "radar_stage_directed_drops_by_iid": {
            iid: count - directed[iid] for iid, count in radar_offered.items()
            if iid != "0" and count != directed[iid]
        },
        "directed_by_iid": dict(directed), "directed_order_sha256": reply_digest.hexdigest(),
        "clock_tagged_count": tagged, "undirected_stage_entries": radar_fifo.removed - stage_delivered,
        "aircraft_count": len(main.state.get_icaos()),
        "elapsed_s": elapsed, "process_cpu_s": cpu, "process_peak_rss_bytes": rss,
        "send_span_s": span, "actual_sender_byte_rate": bytes_last_before / span if span else None,
        "planned_send_span_s": planned_span,
    }


def git(path, *args):
    return subprocess.check_output(["git", "-C", str(path), *args], text=True).strip()


def identify(checkout):
    # Harness lives elsewhere; do not certify a modified source checkout.
    if git(checkout, "status", "--porcelain", "--untracked-files=normal"):
        raise ValueError(f"worktree must have no tracked or untracked changes: {checkout}")
    return {"commit": git(checkout, "rev-parse", "HEAD"), "tree": git(checkout, "rev-parse", "HEAD^{tree}"),
            "native_source_tree": git(checkout, "rev-parse", "HEAD:backend/native")}


def observe_radar_batch(events, directed, reply_digest, production_sink):
    """Observe either event shape, leaving conversion entirely to the checkout."""
    tagged = 0
    for arrival, iid, addr, _dbfs, *clock in events:
        directed[str(iid)] += 1
        update_reply_digest(reply_digest, arrival, iid, addr)
        if clock:
            if clock[0]["ticks"] / 12 != arrival:
                raise ValueError("radar event native clock disagrees with the observation time")
            tagged += 1
    if production_sink is not None:
        production_sink(events)
    return tagged


def loss_free_equal(runs):
    return bool(runs) and all(
        semantic(row) == semantic(runs[0])
        and all(type(row.get(k)) is int and row[k] == 0 for k in ("frame_queue_drops", "radar_queue_drops"))
        for row in runs
    )


def semantic(run):
    return {
        **{k: run[k] for k in (
            "capture_sha256", "capture_bytes", "frames_offered", "malformed_bytes", "mode_ac_skipped",
            "directed_by_iid", "directed_order_sha256", "aircraft_count", "undirected_stage_entries",
        )},
        **{k: run["decode"][k] for k in ("accepted", "rejected", "accepted_by_df", "rejected_by_reason")},
    }


def suite(args):
    before, after = identify(args.before), identify(args.after)
    if before["commit"] == after["commit"]:
        raise ValueError("comparison requires distinct commits; identical revisions are only a control")
    modes = ("native", "python") if args.mode == "both" else (args.mode,)
    if "native" in modes and before["native_source_tree"] != after["native_source_tree"]:
        raise ValueError("native code differs between arms; one shared native binary is not comparable")
    scenarios = (
        ("paced", args.rate, 20000, 5000),
        ("accelerated", 0, 20000, 5000),
        ("overload_frames", 0, args.overload_capacity, 5000),
        ("overload_radar", 0, 20000, 1),
    )
    library_sha256 = None
    if args.native_library:
        with args.native_library.open("rb") as lib:
            library_sha256 = hashlib.file_digest(lib, "sha256").hexdigest()
    report = {
        "before": before, "after": after, "python": platform.python_version(),
        "pyModeS": importlib.metadata.version("pyModeS"), "platform": platform.platform(),
        "native_library_sha256": library_sha256,
        "harness_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "harness_commit": git(Path(__file__).resolve().parent, "rev-parse", "HEAD"),
        "settings": {"chunk": args.chunk, "batch": args.batch, "runs": args.runs, "rate": args.rate,
                     "groups": args.groups if args.capture is None else None, "warmup": "none; fresh process each run",
                     "ingest_mode": "beast", "receiver_coordinates": None, "max_range_nm": 300,
                     "consumers": ["Beast parser", "decoder", "DF11 staging and code models", "in-memory reply sink"]},
        "unmeasured": ["sender IPC and Go acceptance", "position accuracy", "subsequent radar fits/sync",
                       "production socket schedules", "target Pi CPU/frequency/thermal state"],
        "runs": [], "parity": [], "unexpected_observations": [],
        "control_same_tree": before["tree"] == after["tree"],
    }
    with tempfile.TemporaryDirectory(prefix="paired-beast-replay-") as tmp:
        tmp = Path(tmp)
        capture = args.capture or tmp / "synthetic.beast"
        report["truth"] = fixture(capture, args.groups) if args.capture is None else None
        for mode in modes:
            for scenario, rate, capacity, radar_capacity in scenarios:
                arms = {"before": [], "after": []}
                for rep in range(args.runs):
                    # Alternate first-run advantage without sharing process state.
                    labels = ("before", "after") if rep % 2 == 0 else ("after", "before")
                    for label in labels:
                        checkout = getattr(args, label)
                        env = {
                            "PATH": os.environ.get("PATH", ""), "HOME": str(tmp), "PYTHONHASHSEED": "0",
                            "PYTHONDONTWRITEBYTECODE": "1", "PYTHON_DOTENV_DISABLED": "true",
                            "DB_PATH": str(tmp / f"{mode}-{scenario}-{rep}-{label}.db"),
                        }
                        if args.native_library:
                            env["LIBDECODE_PATH"] = str(args.native_library)
                        command = [sys.executable, str(Path(__file__).resolve()), "--worker",
                            "--checkout", str(checkout), "--capture", str(capture), "--mode", mode,
                            "--rate", str(rate), "--capacity", str(capacity), "--radar-capacity", str(radar_capacity),
                            "--chunk", str(args.chunk), "--batch", str(args.batch), "--timeout", str(args.timeout)]
                        result = json.loads(subprocess.check_output(command, cwd=checkout / "backend", env=env, text=True))
                        result.update(label=label, rep=rep, scenario=scenario, rate=rate,
                                      capacity=capacity, radar_capacity=radar_capacity)
                        arms[label].append(result)
                        report["runs"].append(result)
                metrics = ("elapsed_s", "process_cpu_s", "send_span_s", "frame_queue_drops", "radar_queue_drops")
                states = {
                    label: {k: statistics.median(r[k] for r in rows) for k in metrics}
                    for label, rows in arms.items()
                }
                all_runs = arms["before"] + arms["after"]
                same = all(semantic(r) == semantic(all_runs[0]) for r in all_runs)
                if len({(r["capture_sha256"], r["capture_bytes"]) for r in report["runs"]}) != 1:
                    raise RuntimeError("input bytes differed across a pair or scenario")
                truth = report["truth"]
                if not scenario.startswith("overload"):
                    if not same or any(r["frame_queue_drops"] or r["radar_queue_drops"] for r in all_runs):
                        report["unexpected_observations"].append(f"unexpected loss or semantic mismatch: {mode}/{scenario}")
                    if truth and any(any(semantic(r)[k] != v for k, v in truth.items()
                                        if k != "nominal_capture_hz") for r in all_runs):
                        report["unexpected_observations"].append(f"decoded truth mismatch: {mode}/{scenario}")
                overload_metric = {
                    "overload_frames": "frame_queue_drops", "overload_radar": "radar_queue_drops",
                }.get(scenario)
                report["parity"].append({"mode": mode, "scenario": scenario,
                                         "semantic_equal_all_runs": same, "median": states,
                                         "positive_relevant_drops_runs": ({
                                             label: sum(row[overload_metric] > 0 for row in rows)
                                             for label, rows in arms.items()
                                         } if overload_metric else None)})
        ordinary = [r for r in report["runs"] if not r["scenario"].startswith("overload")]
        jointly_equal = all(semantic(r) == semantic(ordinary[0]) for r in ordinary)
        report["loss_free_joint_semantic_parity"] = loss_free_equal(ordinary)
        if not jointly_equal:
            report["unexpected_observations"].append("selected output differs across modes/pacing")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", type=lambda s: Path(s).resolve())
    parser.add_argument("--after", type=lambda s: Path(s).resolve())
    parser.add_argument("--capture", type=lambda s: Path(s).resolve())
    parser.add_argument("--native-library", type=lambda s: Path(s).resolve())
    parser.add_argument("--mode", choices=["native", "python", "both"], default="both")
    parser.add_argument("--groups", type=int, default=2000)
    parser.add_argument("--rate", type=int, default=32000, help="paced write bytes/second, not original arrivals")
    parser.add_argument("--chunk", type=int, default=4096)
    parser.add_argument("--batch", type=int, default=128)
    parser.add_argument("--runs", type=int, default=2, help="runs per revision, mode and scenario")
    parser.add_argument("--overload-capacity", type=int, default=8)
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--checkout", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--capacity", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--radar-capacity", type=int, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if any(v <= 0 for v in (args.runs, args.chunk, args.batch, args.groups, args.timeout, args.overload_capacity)):
        parser.error("sizes, run count and timeout must be positive")
    if args.worker:
        result = asyncio.run(replay(args))
    else:
        if args.before is None or args.after is None or args.rate <= 0:
            parser.error("two clean worktrees and a positive paced byte rate are required")
        if args.mode in ("native", "both") and args.native_library is None:
            parser.error("pass the explicit native decoder library for native runs")
        result = suite(args)
    print(json.dumps(result, indent=2, sort_keys=True))
    if result.get("unexpected_observations"):
        sys.exit(2)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Bounded, synthetic loopback tests of the real Dashboard ingestion queues."""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter, deque
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import queue
import statistics
import subprocess
import sys
import tempfile
import threading
import time


CASES = ("steady", "burst", "decode_choke", "df11_choke")
TICKS_S = 12_000_000
STEP_TICKS = 6_000
DECODER_CAP = 7
RADAR_CAP = 3
TIMEOUT = 10
MALFORMED = bytes.fromhex("00ff1a00")
# Derived from the existing A01 synthetic controls: role labels are not
# obtained by asking the decoder under test.
ROWS = (
    (0x32, "5D40621D4F94D0", 11, None),  # prime the address; IID 0 is not forwarded
    (0x32, "5D40621D4F94D7", 11, 7),
    (0x33, "8D4840D6202CC371C32CE0576098", 17, None),
    (0x32, "5D40621D4F94D8", 11, 8),
    (0x33, "8D4840D6202CC371C32CE0576098", 17, None),
    (0x33, "8D00000000000000000000000000", None, None),  # rejected Mode S
    (0x31, "1234", None, None),  # skipped Mode A/C
)


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def fixture(groups):
    wire, mode_s = [], []
    for i in range(groups):
        for j, (kind, hex_payload, df, iid) in enumerate(ROWS):
            ticks = TICKS_S + (i * len(ROWS) + j) * STEP_TICKS
            raw = bytes.fromhex(hex_payload)
            body = ticks.to_bytes(6, "big") + b"\x1a" + raw
            wire.append(bytes((0x1A, kind)) + body.replace(b"\x1a", b"\x1a\x1a"))
            if kind != 0x31:
                mode_s.append(((ticks, raw.hex(), 0x1A), df, iid))
    return wire, mode_s


def digest(records):
    return sha256(json.dumps(records, separators=(",", ":")).encode("ascii")).hexdigest()


def timing(values):
    values = sorted(values)
    if not values:
        return {"samples": 0, "p50_ms": None, "p95_ms": None, "max_ms": None}
    return {
        "samples": len(values), "p50_ms": round(statistics.median(values), 6),
        "p95_ms": round(values[math.ceil(0.95 * len(values)) - 1], 6),
        "max_ms": round(values[-1], 6),
    }


class MeteredFIFO(deque):
    """Observe actual storage mutations under the existing queue lock."""

    def __init__(self, marker, key):
        super().__init__()
        self.marker, self.key = marker, key
        self.entered, self.left, self.ages_ms = [], [], []
        self.stamps = deque()
        self.peak = 0

    def append(self, item):
        self._append(item, time.monotonic())

    def _append(self, item, now):
        super().append(item)
        self.stamps.append(None if item is self.marker else now)
        if item is not self.marker:
            self.entered.append(self.key(item))
            self.peak = max(self.peak, len(self))

    def extend(self, items):
        now = time.monotonic()
        for item in items:
            self._append(item, now)

    def popleft(self):
        item = super().popleft()
        start = self.stamps.popleft()
        if start is not None:
            self.left.append(self.key(item))
            self.ages_ms.append((time.monotonic() - start) * 1e3)
        return item

    def report(self, offered, cap, admission_drops, shutdown):
        # Shutdown's intentional queue purge also passes through popleft.
        return {
            "offered": offered, "admitted": len(self.entered), "admission_drops": admission_drops,
            "dequeued_for_service": len(self.left) - shutdown, "shutdown_discards": shutdown,
            "capacity": cap, "peak_depth": self.peak, "remaining_depth": len(self),
            "ordered_dequeue_sha256": digest(self.left) if shutdown == 0 else None,
            "residence_ms": timing(self.ages_ms) if shutdown == 0 else None,
        }


def block_first_get(inbox, gate):
    """Hold one production consumer outside its own FIFO lock, never the producer."""
    original = inbox.get

    def first_get(*args, **kwargs):
        check(gate.wait(TIMEOUT * 2), "test gate timed out")
        inbox.get = original
        return original(*args, **kwargs)

    inbox.get = first_get


async def until(predicate, what):
    deadline = time.monotonic() + TIMEOUT
    while not predicate():
        check(time.monotonic() < deadline, f"timeout waiting for {what}")
        await asyncio.sleep(0.001)


async def run_case(case, mode, groups):
    import aircraft_state
    import beast_client
    import benchmark
    import config
    import main
    from frame_queue import FrameQueue

    cap_decode = DECODER_CAP if case == "decode_choke" else (groups + 1) * 6
    cap_radar = RADAR_CAP if case == "df11_choke" else (groups + 1) * 2
    config.DECODE_BATCH_SIZE = 16
    config.DECODE_BATCH_SIZE_MAX = 16
    if mode == "python":
        aircraft_state._NATIVE_DECODE = False
        beast_client._decode_cffi = None
    main._msg_queue = FrameQueue(maxsize=cap_decode)
    main._radar_queue = queue.Queue(maxsize=cap_radar)
    gate = threading.Event()
    if case in ("decode_choke", "df11_choke"):
        block_first_get(main._msg_queue if case == "decode_choke" else main._radar_queue, gate)
    frame_key = lambda msg: (msg["timestamp"], msg["raw"].hex(), msg["signal"])
    frame_fifo = MeteredFIFO(main._DECODE_SENTINEL, lambda item: frame_key(item[0]))
    radar_fifo = MeteredFIFO(main._RADAR_SENTINEL, lambda item: (item[4]["raw"], item[1], item[2]))
    main._msg_queue.queue, main._radar_queue.queue = frame_fifo, radar_fifo

    wire, frames = fixture(groups + 1)
    first, recovery = wire[:-len(ROWS)], wire[-len(ROWS):]
    phase1_frames = frames[:-6]
    surviving = phase1_frames[:cap_decode]
    phase1_radar = [(key[0], iid, 0x40621D) for key, _df, iid in surviving if iid is not None]
    final_frames = surviving + frames[-6:]
    final_radar = [(key[0], iid, 0x40621D) for key, _df, iid in final_frames if iid is not None]
    admitted_radar = phase1_radar[:cap_radar] + final_radar[len(phase1_radar):]
    directed_truth = [event for event in admitted_radar if event[1]]

    offered, directed, mapped = [], [], []
    original_offer = main._enqueue_radar_events
    stage_count = 0

    def enqueue(parsed):
        offered.extend(frame_key(frame) for frame in parsed)
        main._enqueue_frames(parsed)

    def offer_stage(events, **kwargs):
        nonlocal stage_count
        original_offer(events, **kwargs)
        stage_count += len(events)  # publish progress only after real admission

    def sink(events):
        for arrival, iid, addr, _dbfs, clock in events:
            check(clock["ticks"] / 12 == arrival, "bridge timestamp not preserved")
            directed.append((clock["raw"], iid, addr))
            mapped.append((clock["ticks"], clock["epoch"], iid, addr))

    main._enqueue_radar_events = offer_stage
    main.code_models.radar_core_batch_sink = sink
    transfer = asyncio.get_running_loop().create_future()
    write_count = 0

    async def feed(_reader, writer):
        nonlocal write_count
        try:
            begin = time.monotonic()
            if case == "steady":
                writer.write(MALFORMED)
                write_count += 1
                for i, packet in enumerate(first):
                    await asyncio.sleep(max(0, begin + i * STEP_TICKS / TICKS_S - time.monotonic()))
                    # Split inside one escaped body byte on every write.
                    cut = packet.index(b"\x1a\x1a", 2) + 1
                    writer.write(packet[:cut])
                    await writer.drain()
                    await asyncio.sleep(0)
                    writer.write(packet[cut:])
                    await writer.drain()
                    write_count += 2
            else:
                writer.write(MALFORMED + b"".join(first))
                write_count += 1
                await writer.drain()
            await until(lambda: len(offered) == len(phase1_frames), "all initial parser offers")
            if case == "decode_choke":
                check(main._msg_queue.qsize() == cap_decode, "decoder was not choked at capacity")
                gate.set()
            await until(lambda: stage_count == len(phase1_radar), "initial DF11 offers")
            if case == "df11_choke":
                check(main._radar_queue.qsize() == cap_radar, "DF11 consumer was not choked at capacity")
                gate.set()
            expected = sum(bool(event[1]) for event in phase1_radar[:cap_radar])
            await until(lambda: len(directed) == expected, "drain of initial admitted directed traffic")
            writer.write(b"".join(recovery))
            write_count += 1
            await writer.drain()
            transfer.set_result(None)
        except Exception as exc:
            if not transfer.done():
                transfer.set_exception(exc)
        finally:
            gate.set()
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(feed, "127.0.0.1", 0)
    client = beast_client.BeastClient("127.0.0.1", server.sockets[0].getsockname()[1],
                                     name="synthetic-stress", on_batch=enqueue)
    actual = ("native" if client._native_parser is not None else "python",
              "native" if aircraft_state._NATIVE_DECODE else "python")
    elapsed_at = time.perf_counter()
    cpu_at = time.process_time()
    async with server:
        check(actual == (mode, mode), f"requested {mode}, got parser/decoder {actual}")
        main._radar_thread = main._start_radar_processor()
        main._decoder_thread = main._start_msg_processor()
        client._running = True
        try:
            # Real TCP EOF after the recovery phase; stop the finite replay
            # rather than restarting this deliberately closed sender.
            try:
                await asyncio.wait_for(client._connect_and_read(), TIMEOUT * 3)
            except ConnectionError as exc:
                if str(exc) != "Remote closed the connection":
                    raise
            await asyncio.wait_for(transfer, TIMEOUT)
        finally:
            gate.set()
            stopped = main._stop_ingestion()
    elapsed_s, cpu_s = time.perf_counter() - elapsed_at, time.process_time() - cpu_at
    decode = main.state.get_beast_decode_stats()
    losses = main._radar_event_loss_snapshot({})
    stage_drops = main._radar_drops - stopped.radar.discarded
    frame_report = frame_fifo.report(len(offered), cap_decode, main._msg_drops, stopped.decoder.discarded)
    stage_report = radar_fifo.report(stage_count, cap_radar, stage_drops, stopped.radar.discarded)
    for name, report in (("frame", frame_report), ("DF11", stage_report)):
        check(report["offered"] == report["admitted"] + report["admission_drops"], f"{name}: offers do not conserve")
        check(report["admitted"] == report["dequeued_for_service"] + report["shutdown_discards"],
              f"{name}: admissions do not conserve")
        check(report["peak_depth"] <= report["capacity"] and not report["remaining_depth"], f"{name}: queue bound/drain violation")
    check(stopped.quiescent and not (stopped.decoder.discarded or stopped.radar.discarded), "expected graceful drain")
    check(frame_report["dequeued_for_service"] == decode["accepted"] + decode["rejected"], "decoder outcomes do not conserve")
    check(frame_fifo.entered == frame_fifo.left == [row[0] for row in final_frames], "wrong frame prefix/recovery order")
    check(offered == [row[0] for row in frames], "parser lost, changed, or reordered frames")
    check(beast_client.malformed_bytes == len(MALFORMED) and beast_client.mode_ac_skipped == groups + 1, "framing/source mismatch")
    check(decode["accepted_by_df"] == dict(Counter(str(df) for _key, df, _iid in final_frames if df is not None))
          and decode["rejected"] == sum(df is None for _key, df, _iid in final_frames), "wrong decode outcomes")
    check(not decode["native_single_errors"] and not decode["native_batch_errors"], "decoder exceptions")
    check(stage_drops == len(phase1_radar) - len(phase1_radar[:cap_radar]), "unexpected DF11 loss")
    expected_stage_losses = Counter(iid for _, iid, _ in phase1_radar[cap_radar:])
    nonempty_losses = {reason: counts for reason, counts in losses["radar_queue_losses_by_reason_iid"].items()
                       if counts}
    check(nonempty_losses == ({"queue_full": dict(expected_stage_losses)} if expected_stage_losses else {}),
          "DF11 loss attribution mismatch")
    check(losses["observed_df11_by_iid"] == dict(Counter(event[1] for event in final_radar)), "wrong observed DF11 denominator")
    check(radar_fifo.entered == radar_fifo.left == admitted_radar and directed == directed_truth, "wrong DF11 prefix/recovery order")
    check(not main.code_models.memory_stats()["worker_sink_failures"], "worker event sink failed")
    check((main._msg_drops > 0) == (case == "decode_choke") and (stage_drops > 0) == (case == "df11_choke"),
          "intended queue overflow was not isolated")
    check(len({row[1] for row in mapped}) == 1 and
          all(right[0] - left[0] == raw_right[0] - raw_left[0]
              for left, right, raw_left, raw_right in zip(mapped, mapped[1:], directed, directed[1:])),
          "non-monotone or discontinuous receiver clock")
    return {
        "case": case, "parser": actual[0], "decoder": actual[1],
        "capture_sha256": sha256(MALFORMED + b"".join(wire)).hexdigest(),
        "planned_capture_hz": TICKS_S / STEP_TICKS,
        "sender_write_calls": write_count,
        "frames": frame_report, "df11": stage_report,
        "df11_observed_by_iid": losses["observed_df11_by_iid"],
        "df11_drops_by_reason_iid": losses["radar_queue_losses_by_reason_iid"],
        "directed_events": len(directed),
        "nondirected_dequeued_iid0": len(radar_fifo.left) - len(directed),
        "directed_order_sha256": digest(mapped), "directed_raw_order_sha256": digest(directed),
        "decode_outcomes": decode,
        "framing": {"malformed_bytes": beast_client.malformed_bytes, "mode_ac_skipped": beast_client.mode_ac_skipped},
        "timing": {
            "end_to_end_wall_s": elapsed_s, "process_cpu_s": cpu_s,
            "parser_chunk_wall": timing(s["parse_wall_ms"] for s in beast_client.chunk_timings),
            "parser_frames_per_read_max": max(s["frames"] for s in beast_client.chunk_timings),
            "decoder_batch_wall": timing(s["process_wall_ms"] for s in benchmark.decoder_batch_timings),
            "df11_batch_wall": timing(s["process_wall_ms"] for s in main._radar_worker_timings),
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=("all", *CASES), default="all")
    parser.add_argument("--mode", choices=("python", "native"), default="python")
    parser.add_argument("--groups", type=int, default=16)
    args = parser.parse_args()
    if not 3 <= args.groups <= 48:
        parser.error("--groups must be 3–48")
    if args.case == "all":
        reports = {}
        for case in CASES:
            result = subprocess.run([sys.executable, __file__, "--case", case, "--mode",
                                     args.mode, "--groups", str(args.groups)],
                                    capture_output=True, text=True, timeout=TIMEOUT * 4)
            if result.returncode:
                print(result.stderr, file=sys.stderr, end="")
                return result.returncode
            reports[case] = json.loads(result.stdout)
        steady, burst = reports["steady"], reports["burst"]
        check(all(item["capture_sha256"] == steady["capture_sha256"] for item in reports.values()),
              "scenarios did not use identical captures")
        for field in ("directed_order_sha256", "directed_raw_order_sha256", "decode_outcomes"):
            check(steady[field] == burst[field], f"lossless schedule mismatch: {field}")
        for stage in ("frames", "df11"):
            check(steady[stage]["ordered_dequeue_sha256"] == burst[stage]["ordered_dequeue_sha256"],
                  f"lossless schedule queue-order mismatch: {stage}")
        print(json.dumps(reports, indent=2, sort_keys=True))
    else:
        with tempfile.TemporaryDirectory(prefix="adsb-ingestion-stress-") as directory:
            os.environ.update(DB_PATH=str(Path(directory) / "adsb.db"), RADAR_CORE_ENABLED="0",
                              INGEST_MODE="beast", RECEIVER_LAT="", RECEIVER_LON="",
                              BEAST_HOST="127.0.0.1", BEAST_PORT="0",
                              MLAT_SERVERS="", MLAT_HOST="")
            sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))
            print(json.dumps(asyncio.run(run_case(args.case, args.mode, args.groups)), sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

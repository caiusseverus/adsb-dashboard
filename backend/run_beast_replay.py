#!/usr/bin/env python3
"""Replay Beast bytes over loopback through the production parser and decoder.

Run from backend/: uv run python run_beast_replay.py [capture.beast[.gz]]
No dashboard lifespan, live receiver, Go process, or existing DB is used.
"""
import argparse
import asyncio
import gzip
import hashlib
import io
import json
import math
import os
import platform
import shutil
import subprocess
import tempfile
import time
from pathlib import Path


def fixture():
    # A malformed prefix, escaped signal, filtered Mode A/C, a late altitude,
    # an invalid CRC, and a final valid frame after resynchronisation.
    from beast_clock import TICKS_PER_S
    import pyModeS

    def encode(kind, ts, raw):
        body = (ts * TICKS_PER_S).to_bytes(6, "big") + b"\x1a" + raw
        return bytes((0x1A, kind)) + body.replace(b"\x1a", b"\x1a\x1a")

    def altitude(feet):
        encoded = (feet + 1000) // 25
        code = ((encoded & ~15) << 1) | 16 | (encoded & 15)
        body = "8D40621D58" + f"{code:03X}" + "2D690C8AC"
        return bytes.fromhex(body + f"{pyModeS.crc(body + '000000'):06X}")

    return b"\x00\xff\x1a\x00" + b"".join([
        encode(0x31, 1, b"\x12\x34"),
        encode(0x33, 1, altitude(35000)),
        encode(0x33, 3, altitude(35000)),
        encode(0x33, 2, altitude(33000)),
        encode(0x33, 4, bytes.fromhex("8D00000000000000000000000000")),
        encode(0x33, 5, bytes.fromhex("8D4840D6202CC371C32CE0576098")),
    ])


def open_capture(path):
    if path is None:
        return io.BytesIO(fixture())
    return gzip.open(path, "rb") if path.suffix == ".gz" else path.open("rb")


async def replay(args):
    # These imports start neither the app lifespan nor external collectors.
    import aircraft_state
    import beast_client
    import config
    import main
    from frame_queue import FrameQueue

    config.INGEST_MODE = "beast"
    config.DECODE_BATCH_SIZE = config.DECODE_BATCH_SIZE_MAX = args.batch_size
    config.RECEIVER_LAT, config.RECEIVER_LON = args.receiver_lat, args.receiver_lon
    config.MAX_RANGE_NM = args.max_range_nm
    if args.python:
        aircraft_state._NATIVE_DECODE = False
        beast_client._decode_cffi = None
    main.state = aircraft_state.AircraftState()
    main._msg_queue = FrameQueue(maxsize=args.queue_size)

    offered = total_bytes = 0
    digest = hashlib.sha256()

    def enqueue(frames):
        nonlocal offered
        offered += len(frames)
        main._enqueue_frames(frames)

    # Keep the server as an explicit task so disk/socket errors propagate.
    transfer = asyncio.get_running_loop().create_future()

    async def send(reader, writer):
        nonlocal total_bytes
        try:
            start = time.monotonic()
            with open_capture(args.capture) as capture:
                while chunk := capture.read(args.chunk_size):
                    if args.bytes_per_second:
                        delay = start + total_bytes / args.bytes_per_second - time.monotonic()
                        await asyncio.sleep(max(0, delay))
                    writer.write(chunk)
                    await writer.drain()
                    digest.update(chunk)
                    total_bytes += len(chunk)
                    await asyncio.sleep(0)
            if not transfer.done():
                transfer.set_result(None)
        except Exception as exc:
            if not transfer.done():
                transfer.set_exception(exc)
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass

    server = await asyncio.start_server(send, "127.0.0.1", 0)
    worker = main._start_msg_processor()
    start = time.perf_counter()
    async with server:
        client = beast_client.BeastClient("127.0.0.1", server.sockets[0].getsockname()[1],
                                          name="replay", on_batch=enqueue, inbox=main._msg_queue)
        client._running = True
        try:
            await asyncio.wait_for(client._connect_and_read(), timeout=args.timeout)
        except ConnectionError as exc:
            if str(exc) != "Remote closed the connection":
                raise
            await transfer
        finally:
            if not transfer.done():
                transfer.cancel()
            elif not transfer.cancelled():
                transfer.exception()  # retrieve errors if the read exits independently
            main._stop_queue_worker(worker, main._msg_queue, main._DECODE_SENTINEL)
    elapsed = time.perf_counter() - start
    if worker.is_alive():
        raise RuntimeError("decoder did not stop; replay is incomplete")
    decode = main.state.get_beast_decode_stats()
    accounted = decode["accepted"] + decode["rejected"] + main._msg_drops
    if main._msg_queue.qsize() or offered != accounted:
        raise RuntimeError(f"replay incomplete: {offered} frames offered, {accounted} accounted")
    aircraft = main.state.get_icaos()
    result = {
        "capture_sha256": digest.hexdigest(),
        "capture_bytes": total_bytes,
        "arrival_mode": "byte-paced" if args.bytes_per_second else "accelerated",
        "parser": "native" if client._native_parser is not None else "python",
        "decoder": "native" if aircraft_state._NATIVE_DECODE else "python",
        "frames_offered": offered,
        "frame_queue_drops": main._msg_drops,
        "malformed_bytes": beast_client.malformed_bytes,
        "mode_ac_skipped": beast_client.mode_ac_skipped,
        "decode": decode,
        "aircraft_count": len(aircraft),
        "elapsed_s": round(elapsed, 6),
    }
    if args.capture is None:
        result["fixture_aircraft"] = {
            icao: main.state.get_aircraft_live(icao)["altitude"]
            for icao in sorted(aircraft)
        }
    return result


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("capture", type=Path, nargs="?", help="raw Beast TCP capture, or .gz")
    cli.add_argument("--python", action="store_true", help="force Python parser and decoder")
    cli.add_argument("--chunk-size", type=int, default=4096, help="server write size, not TCP read size")
    cli.add_argument("--batch-size", type=int, default=128)
    cli.add_argument("--queue-size", type=int, default=20_000)
    cli.add_argument("--bytes-per-second", type=float, default=0, help="0 = unpaced; does not reproduce original timing")
    cli.add_argument("--timeout", type=float, default=120)
    cli.add_argument("--receiver-lat", type=float)
    cli.add_argument("--receiver-lon", type=float)
    cli.add_argument("--max-range-nm", type=float, default=300)
    args = cli.parse_args()
    if not all(math.isfinite(value) and value > 0 for value in (
        args.chunk_size, args.batch_size, args.queue_size, args.timeout, args.max_range_nm,
    )) or not (math.isfinite(args.bytes_per_second) and args.bytes_per_second >= 0):
        cli.error("sizes and timeout must be positive, byte rate cannot be negative")
    if (args.receiver_lat is None) != (args.receiver_lon is None):
        cli.error("supply both receiver coordinates or neither")
    if args.receiver_lat is not None and not (
        -90 <= args.receiver_lat <= 90 and -180 <= args.receiver_lon <= 180
    ):
        cli.error("receiver coordinates are invalid")
    if args.capture is not None and not args.capture.is_file():
        cli.error("capture must be a file")

    with tempfile.TemporaryDirectory(prefix="adsb-beast-replay-") as tmp:
        # Configure only this process, before importing the application/DB.
        os.environ["DB_PATH"] = str(Path(tmp) / "scratch.db")
        result = asyncio.run(replay(args))
    revision = subprocess.run(["git", "rev-parse", "HEAD"], cwd=Path(__file__).parent,
                              text=True, capture_output=True) if shutil.which("git") else None
    result["revision"] = revision.stdout.strip() if revision and revision.returncode == 0 else None
    result["platform"] = platform.platform()
    result["python_version"] = platform.python_version()
    result["settings"] = {key: value for key, value in vars(args).items() if key != "capture"}
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()

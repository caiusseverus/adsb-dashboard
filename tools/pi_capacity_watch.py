#!/usr/bin/env python3
"""Read-only Linux host sampler to accompany an isolated capacity replay."""
import argparse
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import platform
import signal
import sys
import time


def read(path):
    try:
        return path.read_text().strip("\0\n ")
    except (OSError, UnicodeError):
        return None


def counters(path, wanted, unit):
    result = dict.fromkeys(wanted)
    for line in (read(path) or "").splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[0].rstrip(":") in wanted and parts[2:] == unit:
            if parts[1].isascii() and parts[1].isdigit():
                result[parts[0].rstrip(":")] = int(parts[1])
    return result


def cpu_state(proc):
    # guest/guest_nice are already included in user/nice. Never add them twice.
    lines = (read(proc / "stat") or "").splitlines()
    p = lines[0].split() if lines else []
    if len(p) < 9 or p[0] != "cpu":
        return None
    if not all(s.isascii() and s.isdigit() for s in p[1:9]):
        return None
    return tuple(map(int, p[1:9]))


def cpu_percent(previous, current):
    if previous is None or current is None:
        return None
    d = [b - a for a, b in zip(previous, current)]
    if min(d) < 0 or sum(d) == 0:
        return None
    return round(100 * (sum(d) - d[3] - d[4]) / sum(d), 3)


def sample(proc, sysfs, previous):
    cpu = cpu_state(proc)
    mem = counters(proc / "meminfo", ("MemAvailable", "SwapTotal", "SwapFree"), ["kB"])
    swap = counters(proc / "vmstat", ("pswpin", "pswpout"), [])
    cpu_temp = []
    for zone in (sysfs / "class/thermal").glob("thermal_zone*"):
        if (read(zone / "type") or "").lower() not in {"cpu-thermal", "cpu_thermal", "soc-thermal", "soc_thermal"}:
            continue
        raw = read(zone / "temp")
        if raw and raw.isascii() and raw.removeprefix("-").isdigit():
            cpu_temp.append(int(raw) / 1000)
    return cpu, {
        "cpu_nonidle_pct_since_previous": cpu_percent(previous, cpu),
        "mem_available_kib": mem["MemAvailable"], "swap_total_kib": mem["SwapTotal"],
        "swap_free_kib": mem["SwapFree"], "pswpin_pages": swap["pswpin"],
        "pswpout_pages": swap["pswpout"],
        "soc_temp_c": max(cpu_temp, default=None),
    }


def emit(stream, row):
    stream.write(json.dumps(row, allow_nan=False, separators=(",", ":")) + "\n")
    stream.flush()


def collect(stream, duration, interval, stop, proc=Path("/proc"), sysfs=Path("/sys")):
    start = time.monotonic()
    emit(stream, {"type": "start", "schema": 1, "utc": datetime.now(timezone.utc).isoformat(),
                  "model": read(proc / "device-tree/model"), "kernel": platform.release(),
                  "arch": platform.machine(), "logical_cpus": os.cpu_count(),
                  "interval_s": interval, "duration_limit_s": duration})
    previous = None
    count = 0
    deadline = start + duration
    target = start
    while True:
        now = time.monotonic()
        previous, row = sample(proc, sysfs, previous)
        emit(stream, {"type": "sample", "elapsed_s": round(now - start, 6), **row})
        count += 1
        if stop.is_set() or now >= deadline:
            break
        # Never invent catch-up samples if the process is delayed by host pressure.
        target = min(deadline, target + interval)
        if target <= time.monotonic():
            target = min(deadline, time.monotonic() + interval)
        stop.wait(max(0, target - time.monotonic()))
    emit(stream, {"type": "end", "samples": count, "elapsed_s": round(time.monotonic() - start, 6),
                  "reason": "signal" if stop.is_set() else "duration"})


class SignalStop:
    # Signal handlers can interrupt wait at any point. Never acquire a lock there.
    requested = False

    def request(self, signum, frame):
        self.requested = True

    def is_set(self):
        return self.requested

    def wait(self, timeout):
        deadline = time.monotonic() + timeout
        while not self.requested:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(remaining, 0.1))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--output", required=True, type=Path, help="new JSONL file; refuses overwrite")
    cli.add_argument("--duration", type=float, required=True, help="maximum requested collection time in seconds")
    cli.add_argument("--interval", type=float, default=5, help="seconds between samples (minimum 1)")
    args = cli.parse_args()
    if sys.platform != "linux":
        cli.error("Linux procfs is required")
    if not all(map(math.isfinite, (args.duration, args.interval))) or args.duration <= 0 or args.interval < 1:
        cli.error("choose positive finite duration and a finite interval >= 1 second")
    stop = SignalStop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, stop.request)
    try:
        with open(args.output, "x", encoding="utf-8",
                  opener=lambda path, flags: os.open(path, flags, 0o600)) as stream:
            collect(stream, args.duration, args.interval, stop)
    except OSError as exc:
        cli.exit(1, f"capacity observer could not save output: {exc.strerror}\n")


if __name__ == "__main__":
    main()

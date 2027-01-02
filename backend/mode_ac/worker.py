"""Dedicated, low priority Beast splitter reader. No imports from dashboard state."""
import io
import json
import os
from pathlib import Path
import resource
import select
import signal
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

INTERVAL = 1800
RECORD_LIMIT = 32 * 1024**2


def _emit(**report):
    print(json.dumps(report, allow_nan=False), flush=True)


def _memory():
    # ru_maxrss may inherit the pre-exec high-water mark of FastAPI.
    fields = {}
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith(("VmRSS:", "VmHWM:")):
            key, kib, _ = line.split()
            fields[key] = int(kib) / 1024
    return fields["VmRSS:"], fields["VmHWM:"]


def _solve(data, control=None):
    # One disposable process per fit. The collector keeps reading while it runs.
    import numpy as np
    buf = io.BytesIO()
    np.savez(buf, **data)
    args = [sys.executable, "-m", "mode_ac.worker", "fit"]
    if control is not None:
        args.append(str(control))
    # At maximum throttling 90 CPU seconds can take ~900 s. Keep the CPU
    # limit and leave time before the next half-hour slot.
    proc = subprocess.run(args, pass_fds=() if control is None else (control,),
                          input=buf.getvalue(), stdout=subprocess.PIPE, timeout=960, check=True)
    return json.loads(proc.stdout)


_throttled = False


def _yield_cpu(*_):
    global _throttled
    if len(sys.argv) > 2:
        try:
            commands = os.read(int(sys.argv[2]), 1024)
        except BlockingIOError:
            pass
        else:
            _throttled = commands.endswith(b"T")
            if _throttled and sys.argv[1] == "spacing":
                # Disposable child. Return memory immediately on pressure.
                os._exit(75)
    # A one-shot CPU timer excludes sleep and time preempted by the dashboard.
    # Re-arm only after sleeping, so a long native call cannot nest handlers.
    time.sleep(.18 if _throttled else .045)
    signal.setitimer(signal.ITIMER_PROF, .020)


def _fit():
    resource.setrlimit(resource.RLIMIT_CPU, (90, 95))
    if hasattr(os, "SCHED_IDLE"):
        os.sched_setscheduler(0, os.SCHED_IDLE, os.sched_param(0))
    # Idle scheduling alone can still saturate a spare core and contend for
    # memory bandwidth. Spread this disposable job over ~3x its CPU time.
    signal.signal(signal.SIGPROF, _yield_cpu)
    signal.setitimer(signal.ITIMER_PROF, .020)
    if sys.argv[1] == "spacing":
        _spacing_fit()
        return
    import numpy as np
    from .solver import discover
    with np.load(io.BytesIO(sys.stdin.buffer.read())) as data:
        arrays = dict(data)
    if "history" in arrays:
        from .decoder import unpack
        arrays = unpack(**arrays)
    fits = discover(arrays)
    _emit(fits=fits, solve_cpu_s=time.process_time(),
          solve_rss_mb=_memory()[1])


def _spacing_fit():
    resource.setrlimit(resource.RLIMIT_CPU, (30, 32))
    import numpy as np
    from .spacing import discover_spacing
    from .spacing_history import MAX_REPLIES, REPLY

    count = int(sys.argv[3])
    if not 0 < count <= MAX_REPLIES:
        raise ValueError("Invalid spacing sample count")
    rows = np.empty(count, REPLY)
    if sys.stdin.buffer.readinto(rows) != rows.nbytes:
        raise ValueError("Truncated spacing sample")
    result = discover_spacing(rows, tuple(map(float, sys.argv[4:6])))
    _emit(**result, spacing_cpu_s=time.process_time(), spacing_rss_mb=_memory()[1])


def _solve_spacing(blocks, rx, control):
    import numpy as np
    rows = np.concatenate(blocks)
    args = [sys.executable, "-m", "mode_ac.worker", "spacing", str(control),
            str(len(rows)), *map(str, rx)]
    proc = subprocess.run(args, pass_fds=(control,), input=memoryview(rows).cast("B"),
                          stdout=subprocess.PIPE, timeout=240)
    if proc.returncode == 75:
        raise RuntimeError("Spacing fit stopped for dashboard pressure")
    proc.check_returncode()
    return json.loads(proc.stdout)


def collect(sock, decoder, directory, pool):
    # A separate nonblocking channel lets the fitter lower its CPU duty
    # cycle even while the collector thread is waiting for subprocess.run.
    read_fd, write_fd = os.pipe2(os.O_NONBLOCK | os.O_CLOEXEC)
    try:
        _collect(sock, decoder, directory, pool, read_fd, write_fd)
    finally:
        os.close(write_fd)
        os.close(read_fd)


def _collect(sock, decoder, directory, pool, read_fd, write_fd):
    spacing = False
    spacing_job = False
    next_spacing = 3600
    throttled = False
    last = started = received = time.monotonic()
    ac = ms = size = recorded = resets = 0
    recording = job = None
    generation = epoch = None
    window = clock_origin = None
    next_fit = INTERVAL
    details = {}
    timing = timing_result = None
    pending = bytearray()
    while True:
        ready, _, _ = select.select([sock, sys.stdin], [], [], .25)
        now = time.monotonic()
        command = None
        if sys.stdin in ready:
            command = os.read(sys.stdin.fileno(), 1)
            if not command:
                return
            if command == b"H" and decoder.singles is None:
                from .spacing_history import SpacingHistory
                decoder.singles = SpacingHistory()
                spacing = True
            if spacing and command == b"D":
                decoder.singles = None
            if command in (b"T", b"N") and job and throttled != (command == b"T"):
                os.write(write_fd, command)
                throttled = command == b"T"
            if command == b"R" and not recording:
                recording = (directory / "mode-ac.beast").open("wb")
                recorded = 0
                deadline = now + 300
        if sock in ready:
            chunk = sock.recv(32768)
            if not chunk:
                raise ConnectionError("Splitter disconnected")
            if recording:
                recorded += recording.write(chunk[:RECORD_LIMIT - recorded])
            pending.extend(chunk)
            size += len(chunk)
            received = now
        if recording and (now >= deadline or recorded >= RECORD_LIMIT):
            recording.close()
            recording = None
        if len(pending) >= 16384 or (pending and now - last >= 3):
            decoder.feed(bytes(pending))
            pending.clear()
        # One-shot permission from the supervisor. No extra socket or task.
        if command == b"P" and not job and decoder.duration_s < next_fit and timing is not False:
            try:
                if timing is None:
                    from .timing import ShadowTiming
                    timing = ShadowTiming(directory, decoder.rx)
                before = time.thread_time()
                timing_result = timing.update(decoder)
                cost = time.thread_time() - before
                if cost > .075:
                    raise RuntimeError("Timing update exceeded 75 ms CPU")
                if timing_result:
                    timing_result["cpu_ms"] = round(cost * 1000, 3)
            except Exception as exc:
                timing = False
                timing_result = {"error": str(exc)[:200]}
        # A due job waits for a fresh grant from the dashboard. Keep the
        # normal heartbeat cadence during a deferral, even on busy feeds.
        if now - last < 3 and command not in (b"F", b"S") and not (job and job.done()):
            continue
        if now - received > 15:
            raise TimeoutError("No data from splitter")
        if now - started > 30 and time.process_time() > (now - started) * .15:
            raise RuntimeError("Collector exceeded 15% of one core")
        if decoder.resets != resets:
            resets = decoder.resets
            clock_origin = None
            next_fit = INTERVAL
            next_spacing = 3600
        report = {}
        if timing_result is not None:
            report["timing_shadow"] = timing_result
            timing_result = None
        if job and job.done():
            try:
                result = job.result()
                if generation == resets:
                    fits = result.pop("fits")
                    for fit in fits:
                        fit["last_seen"] = epoch + fit.pop("last_t")
                    if spacing_job:
                        report.update(fits=fits)
                        details.update(result, last_spacing=time.time(), spacing_error=None,
                                       spacing_found=len(fits))
                    else:
                        report.update(fits=fits, fit_window=window)
                        details.update(result, last_solve=time.time(), solve_error=None)
            except Exception as exc:
                details["spacing_error" if spacing_job else "solve_error"] = str(exc)
            job = None
            spacing_job = False
        if command == b"F" and not job and decoder.duration_s >= next_fit:
            next_fit = decoder.duration_s + INTERVAL
            data = decoder.snapshot(packed=True)
            details["matches"] = len(data["history"])
            if details["matches"]:
                epoch = time.time() - decoder.duration_s
                # Anchor once per receiver epoch. Delayed grants, buffering and
                # fitter runtime must not make overlapping snapshots independent.
                if clock_origin is None:
                    clock_origin = epoch
                window = (clock_origin + max(0, decoder.duration_s - 3600),
                          clock_origin + decoder.duration_s)
                generation = resets
                details["solve_started"] = time.time()
                # Discard any unread state from a completed fit.
                while select.select([read_fd], [], [], 0)[0]:
                    os.read(read_fd, 1024)
                throttled = False
                job = pool.submit(_solve, data, read_fd)
                del data
        if spacing:
            history = decoder.singles
            # Never compete with the primary fit, even if its grant was delayed.
            due = bool(history and history.count and decoder.duration_s >= next_spacing
                       and decoder.duration_s + 300 < next_fit and not recording and not job)
            if due and command == b"S":
                next_spacing = decoder.duration_s + 3600
                epoch = time.time() - decoder.duration_s
                generation = resets
                while select.select([read_fd], [], [], 0)[0]:
                    os.read(read_fd, 1024)
                throttled = False
                job = pool.submit(_solve_spacing, tuple(history.blocks), decoder.rx, read_fd)
                spacing_job = True
            report.update(spacing_collecting=history is not None, spacing_due=due and not job,
                          spacing_solving=spacing_job, spacing_samples=history.count if history else 0)
        dt = max(now - last, .001)
        current, peak = _memory()
        _emit(state="collecting", fit_due=not job and decoder.duration_s >= next_fit, mode_ac_per_s=(decoder.mode_ac - ac) / dt,
              mode_s_per_s=(decoder.mode_s - ms) / dt, bytes_per_s=size / dt,
              mode_ac=decoder.mode_ac, mode_s=decoder.mode_s, malformed=decoder.malformed,
              dropped=decoder.dropped, resets=resets, duration_s=decoder.duration_s,
              reason=details.get("solve_error") or (
                  "Too much traffic for the Mode A/C buffer. Recent replies were discarded"
                  if decoder.overloaded else
                  "No Mode A/C frames received" if now - started > 30 and not decoder.mode_ac else ""),
              cpu_s=time.process_time(), rss_mb=peak, current_rss_mb=current,
              throttled=bool(job and throttled),
              recording=bool(recording), recorded_bytes=recorded, solving=bool(job), **report, **details)
        ac, ms, size, last = decoder.mode_ac, decoder.mode_s, 0, now


def main():
    # Bound allocations even if a malformed stream causes a pathological fit.
    soft, hard = resource.getrlimit(resource.RLIMIT_AS)
    limit = 512 * 1024**2
    resource.setrlimit(resource.RLIMIT_AS, (limit if soft < 0 else min(soft, limit), hard))
    if sys.argv[1] in ("fit", "spacing"):
        try:
            _fit()
        finally:
            # Python restores default handlers during shutdown. An armed
            # SIGPROF would otherwise terminate the child after a valid fit.
            signal.setitimer(signal.ITIMER_PROF, 0)
            signal.signal(signal.SIGPROF, signal.SIG_IGN)
        return
    os.nice(15)
    from .decoder import Decoder
    host, port, lat, lon, directory = sys.argv[1:]
    decoder = Decoder((float(lat), float(lon)))
    with socket.create_connection((host, int(port)), timeout=10) as sock, ThreadPoolExecutor(1) as pool:
        # On Linux, batch tiny splitter writes before waking up Python.
        if sys.platform.startswith("linux"):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVLOWAT, 4096)
        sock.sendall(b"\x1a1J")
        collect(sock, decoder, Path(directory), pool)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        _emit(error=str(error))
        sys.exit(1)

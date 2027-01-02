"""Only low-rate status and completed site fits cross into FastAPI."""
import asyncio
import json
import logging
import os
from pathlib import Path
import signal
import sys
import time

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

import config
import memory_policy
import settings_store
from .catalog import Catalog

router = APIRouter(prefix="/api/radar/mode-ac", tags=["radar"])
log = logging.getLogger(__name__)
_status = {"state": "off"}
_worker = None
_timing = None
_timing_progress = 0.0
_collection_only = False


class CollectionMode(BaseModel):
    enabled: bool = Field(strict=True)


@router.put("/collection-only")
async def collection_only(body: CollectionMode):
    """Hold future grants for this session without resetting the receiver."""
    global _collection_only
    if body.enabled and not config.MODE_AC_RADAR_ENABLED:
        raise HTTPException(409, "Enable Mode A/C discovery first")
    if body.enabled and (_status.get("solving") or _status.get("fit_granted")):
        raise HTTPException(409, "A fit is already in progress")
    _collection_only = body.enabled
    return {"collection_only": _collection_only}


class Pin(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)
    note: str | None = Field(default=None, max_length=500)


@router.get("")
def overview():
    return dict(enabled=config.MODE_AC_RADAR_ENABLED, status=_status, collection_only=_collection_only,
                tracks=Catalog(config.DATA_DIR).tracks())


@router.get("/timing-shadow")
async def timing_shadow():
    """Diagnostic snapshot only. Never used by the map, catalogue or solvers."""
    data = _timing
    if not data or not _worker or _collection_only or not config.MODE_AC_RADAR_ENABLED:
        return {"beams": {}}
    if "error" in data:
        return data
    elapsed = time.monotonic() - data["measured_mono"]
    age = max(data["age_s"] + elapsed, _status.get("duration_s", 0) - data["receiver_s"])
    if (elapsed < 0 or age >= 30 or data["resets"] != _status.get("resets")
            or time.monotonic() - _timing_progress >= 10):
        return {"beams": {}}
    beams = {k: v for k, v in data["beams"].items()
             if age + data["receiver_s"] - v["last_hit_s"] < 30}
    return dict(data, beams=beams, age_s=age)


def _pin(key, **values):
    try:
        return Catalog(config.DATA_DIR).pin(key, **values)
    except KeyError:
        raise HTTPException(404, "Unknown Mode A/C candidate") from None


@router.put("/{key}/pin")
def verify(key: str, pin: Pin):
    return _pin(key, lat=pin.lat, lon=pin.lon, note=pin.note)


@router.delete("/{key}/pin")
def unpin(key: str):
    return _pin(key)


@router.post("/record")
async def record(body: dict):
    if (not config.MODE_AC_RADAR_ENABLED or not _worker or _worker.returncode is not None
            or _status["state"] != "collecting" or _status.get("recording")):
        raise HTTPException(409, "Wait for an active, idle Mode A/C connection")
    _worker.stdin.write(b"R")
    _status["recording"] = True
    return {"ok": True}


def _limits(policy, running, severe_since=None):
    """Return stop reason, fit deferral reason and start of severe queue pressure."""
    free = policy["mem_available_mb"]
    memory = policy["memory_level"]
    queue = policy["queue_level"]
    floor = max(512, (policy["mem_total_mb"] or 0) * .25)
    required = 512 if running else floor + 96
    if free is None or free < required:
        available = "unknown" if free is None else f"{free:.0f} MiB"
        return f"Collector needs {required:.0f} MiB available (currently {available})", "", None
    if memory in ("high", "critical"):
        return f"Collector paused for {memory} memory pressure", "", None
    if queue in ("high", "critical"):
        now = time.monotonic()
        if severe_since is None:
            severe_since = now
        if not running or now - severe_since >= 60:
            return f"Collector paused for {queue} Mode S queue pressure", "", severe_since
    else:
        severe_since = None
    if queue != "normal":
        return "", f"{queue} Mode S queue pressure", severe_since
    if memory != "normal":
        return "", f"{memory} memory pressure", None
    # Reserve room for the disposable fit in addition to dashboard headroom.
    if free < floor + 192:
        return "", f"fit needs {floor + 192:.0f} MiB available (currently {free:.0f} MiB)", None
    return "", "", None


def _target():
    if sys.platform != "linux":
        return None, "Mode A/C requires a Linux host"
    endpoint = settings_store.mode_ac_endpoint()
    if not endpoint:
        return None, "Requires a Beast splitter feed"
    rx = (config.RECEIVER_LAT, config.RECEIVER_LON)
    if None in rx:
        return None, "Set the receiver location first"
    if not _worker:
        stop, _, _ = _limits(memory_policy.get_status(), False)
        if stop:
            return None, stop
    return (*endpoint, *rx), ""


def _spacing_command(report, policy, defer, held):
    """Grant optional work separately, reserving room for the rotation fit."""
    floor = max(512, (policy["mem_total_mb"] or 0) * .25)
    spare = (policy["mem_available_mb"] or 0) - floor
    collecting = report.get("spacing_collecting")
    if report.get("spacing_solving"):
        if defer or spare < 192:
            return b"T"
        return None
    if collecting and (spare < 260 or policy["memory_level"] != "normal"):
        return b"D"
    if (held or defer or report.get("solving") or report.get("fit_due")
            or report.get("recording") or spare < 384):
        return None
    if not collecting:
        return b"H"
    # Retain the 192 MiB primary reserve after a full snapshot (61 MiB)
    # and the spacing subprocess (182 MiB peak in the busy hour).
    if report.get("spacing_due") and spare >= 480:
        return b"S"
    return None


async def _run(target):
    global _worker, _status, _timing, _timing_progress
    env = dict(os.environ, OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1", MKL_NUM_THREADS="1")
    shadow = os.getenv("MODE_AC_TIMING_SHADOW") == "1"
    spacing = os.getenv("MODE_AC_SPACING") == "1"
    last_slot = None
    _timing = None
    _worker = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "mode_ac.worker", *map(str, target), str(config.DATA_DIR.resolve()),
        cwd=Path(__file__).resolve().parents[1], env=env, start_new_session=True,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)
    try:
        last = time.monotonic()
        severe_since = None
        while True:
            report = None
            try:
                line = await asyncio.wait_for(_worker.stdout.readline(), 3)
            except asyncio.TimeoutError:
                if time.monotonic() - last > 30:
                    raise TimeoutError("Mode A/C worker stalled")
            else:
                if not line:
                    raise RuntimeError("Mode A/C worker exited")
                last = time.monotonic()
                report = json.loads(line)
                if report.get("error"):
                    raise RuntimeError(report["error"])
                if "fits" in report:
                    await asyncio.to_thread(
                        Catalog(config.DATA_DIR).merge, report.pop("fits"), target[2:],
                        report.pop("fit_window", None))
            if not config.MODE_AC_RADAR_ENABLED or (await asyncio.to_thread(_target))[0] != target:
                return
            policy = memory_policy.get_status()
            stop, defer, severe_since = _limits(policy, True, severe_since)
            if stop:
                _status = {"state": "paused", "reason": stop}
                return
            if report is not None:
                extra = _spacing_command(report, policy, defer, _collection_only) if spacing else None
                if spacing:
                    report["spacing_enabled"] = True
                if extra in (b"H", b"D"):
                    _worker.stdin.write(extra)
                snapshot = report.pop("timing_shadow", None)
                if shadow:
                    duration = report.get("duration_s", 0)
                    slot = (report.get("resets"), int((duration - .2) // 10))
                    if duration > _status.get("duration_s", 0):
                        _timing_progress = time.monotonic()
                    if (defer or _collection_only or extra == b"S" or report.get("solving") or report.get("fit_due")
                            or report.get("recording") or duration < 40.2):
                        _timing = None
                    else:
                        if snapshot is not None:
                            _timing = snapshot
                        if slot != last_slot and not (_timing and "error" in _timing):
                            last_slot = slot
                            _worker.stdin.write(b"P")
                if report.get("solving"):
                    throttled = bool(defer) or extra == b"T"
                    _worker.stdin.write(b"T" if throttled else b"N")
                    if throttled:
                        report["reason"] = ("Stopping spacing fit for dashboard pressure"
                                            if report.get("spacing_solving") else f"Fit slowed for {defer}")
                elif _collection_only:
                    report["reason"] = report.get("reason") or "Collection only — fits on hold"
                elif report.get("fit_due"):
                    if defer:
                        report["reason"] = f"Fit deferred while collecting — {defer}"
                    else:
                        report["fit_granted"] = True
                        _worker.stdin.write(b"F")
                elif extra == b"S":
                    report["fit_granted"] = True
                    _worker.stdin.write(extra)
                elif severe_since is not None:
                    report["reason"] = f"Collecting under {defer}"
                _status = report
    finally:
        _timing = None
        # Stop any in-flight fit as well as its collector, including on shutdown.
        try:
            os.killpg(_worker.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        await _worker.wait()
        _worker = None


async def supervise():
    global _status, _collection_only
    retry = 0
    while True:
        try:
            if not config.MODE_AC_RADAR_ENABLED:
                _collection_only = False
                _status = {"state": "off"}
                retry = 0
            elif time.monotonic() >= retry:
                target, reason = await asyncio.to_thread(_target)
                if target:
                    _status = {"state": "starting"}
                    await _run(target)
                    continue
                _status = {"state": "paused", "reason": reason}
        except Exception as exc:
            log.warning("Mode A/C unavailable: %s", exc)
            _status = {"state": "error", "reason": str(exc)}
            retry = time.monotonic() + 60
        await asyncio.sleep(3)

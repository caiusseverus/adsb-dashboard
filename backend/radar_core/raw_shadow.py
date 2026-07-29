from __future__ import annotations

import threading
import time
from typing import Callable

RawBeastFrame = tuple[bytes, int, int]


class RawBeastShadowBatcher:
    """Coalesce decoder-thread raw Beast batches before handing them to IPC."""

    def __init__(
        self,
        sink: Callable[[list[RawBeastFrame]], None],
        *,
        max_frames: int,
        max_wait_s: float,
    ) -> None:
        self._sink = sink
        self._max_frames = max(1, int(max_frames))
        self._max_wait_s = max(0.0, float(max_wait_s))
        self._lock = threading.Lock()
        self._buffer: list[RawBeastFrame] = []
        self._oldest_frame_mono: float | None = None

    def submit(self, frames: list[RawBeastFrame]) -> None:
        if not frames:
            return
        flush_batches = self._append(frames, now_mono=time.monotonic())
        for batch in flush_batches:
            self._sink(batch)

    def flush(self) -> None:
        batch = self._drain()
        if batch:
            self._sink(batch)

    def _append(self, frames: list[RawBeastFrame], *, now_mono: float) -> list[list[RawBeastFrame]]:
        flush_batches: list[list[RawBeastFrame]] = []
        pending = frames
        with self._lock:
            if (
                self._buffer
                and self._max_wait_s > 0.0
                and self._oldest_frame_mono is not None
                and (now_mono - self._oldest_frame_mono) >= self._max_wait_s
            ):
                flush_batches.append(self._drain_locked())

            while pending:
                if not self._buffer:
                    self._oldest_frame_mono = now_mono
                free_slots = self._max_frames - len(self._buffer)
                take = min(free_slots, len(pending))
                self._buffer.extend(pending[:take])
                pending = pending[take:]
                if len(self._buffer) >= self._max_frames:
                    flush_batches.append(self._drain_locked())

            if self._buffer and self._max_wait_s <= 0.0:
                flush_batches.append(self._drain_locked())
        return flush_batches

    def _drain(self) -> list[RawBeastFrame]:
        with self._lock:
            if not self._buffer:
                return []
            return self._drain_locked()

    def _drain_locked(self) -> list[RawBeastFrame]:
        batch = self._buffer
        self._buffer = []
        self._oldest_frame_mono = None
        return batch

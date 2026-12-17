"""Bound the ingestion FIFO in frames while locking once per producer read."""

import queue
import time


class FrameQueue(queue.Queue):
    """Keep standard Queue semantics for single items and the shutdown marker."""

    def put_frames(self, frames: list[dict], stream: str | None) -> int:
        """Admit a prefix without waiting for capacity. Return the dropped count."""
        if not frames:
            return 0
        with self.not_full:
            count = len(frames)
            if self.maxsize > 0:
                count = min(count, self.maxsize - self._qsize())
            if count:
                stamp = time.monotonic()
                for i in range(count):
                    frame = frames[i]
                    frame["enqueued_mono"] = stamp
                    self.queue.append((frame, stream))
                self.unfinished_tasks += count
                self.not_empty.notify()
            return len(frames) - count

    def take_available(self, batch: list, target: int, sentinel: object) -> None:
        """Fill a decoder batch without waiting or removing the stop marker."""
        with self.not_empty:
            count = min(target - len(batch), self._qsize())
            for _ in range(count):
                if self.queue[0] is sentinel:
                    break
                batch.append(self.queue.popleft())
            if count:
                self.not_full.notify_all()

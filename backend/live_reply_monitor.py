"""Optional aggregate-only observer of accepted local surveillance replies."""
from collections import deque
import logging
from threading import Event, Thread
import time

from reply_conflicts import Reply, ReplyConflicts

log = logging.getLogger(__name__)


class LiveReplyMonitor:
    def __init__(self, capacity=8192):
        self._pending = deque(maxlen=capacity + 1)  # reserve one gap marker
        self._stop = Event()
        self._worker = Thread(target=self._run, name="reply-conflicts", daemon=True)
        self._dropped = 0
        self._gap = False
        self._input_errors = 0
        self._worker_errors = 0
        self._published = ({}, None)

    def start(self):
        self._worker.start()

    def observe(self, frame, timing, raw, decoded):
        # Serialized by AircraftState. Only the consumer removes entries.
        # Never wait for capacity, take a worker lock, or retain decoded state.
        try:
            reply = Reply.accepted(frame, timing, raw, decoded)
            if reply is None:
                return
            if len(self._pending) >= self._pending.maxlen - 1:
                self._gap = True
                self._dropped += 1
                return
            if self._gap:
                self._pending.append(None)
                self._gap = False
            self._pending.append(reply)
        except Exception:
            self._gap = True
            self._input_errors += 1

    def stop(self):
        self._stop.set()
        self._worker.join(timeout=5)

    def snapshot(self):
        counts, updated = self._published
        return dict(enabled=True, running=self._worker.is_alive(), automatic_rejection=False,
                    queued=len(self._pending), dropped=self._dropped,
                    errors=self._input_errors + self._worker_errors,
                    counts=counts, updated_at=updated)

    def _run(self):
        scorer = ReplyConflicts(details=False)
        while True:
            stopping = self._stop.wait(0.025)
            size = len(self._pending)
            if not size and not stopping:
                continue
            try:
                for _ in range(size):
                    reply = self._pending.popleft()
                    if reply is None:
                        # Never use references from across a hole in the stream.
                        scorer.finish()
                        continue
                    scorer.add(reply)
                if stopping:
                    scorer.finish()
            except Exception:
                self._worker_errors += 1
                if self._worker_errors == 1:
                    log.exception("Reply monitor failed, clearing context")
                scorer = ReplyConflicts(details=False)
                scorer.counts.update(self._published[0])
            self._published = dict(scorer.counts), time.time()
            if stopping:
                return

"""Bulk admission to the single-consumer radar FIFOs."""

import queue


def put_events(inbox: queue.Queue, events: list) -> tuple[int, int]:
    """Return initial depth and accepted prefix length under one queue lock.

    Keep individual entries for priority checks, disconnects and shutdown.
    """
    with inbox.not_full:
        depth = len(inbox.queue)
        count = len(events)
        if inbox.maxsize > 0:
            count = min(count, inbox.maxsize - depth)
        if count:
            inbox.queue.extend(events if count == len(events) else events[:count])
            inbox.unfinished_tasks += count
            inbox.not_empty.notify()
        return depth, count

"""Log lines are written by a thread of their own.

When another program keeps the disk busy, one write can take many seconds. Written directly,
a log line then froze the event loop, and with it the radio input and every open page.
"""
import atexit
import logging
from logging.handlers import QueueHandler, QueueListener
from queue import SimpleQueue


def start(logger: logging.Logger | None = None):
    """Hand the logger's lines to a writer thread. Returns what writes the rest and undoes this."""
    logger = logger or logging.getLogger()
    handlers = logger.handlers[:]
    lines: SimpleQueue = SimpleQueue()
    listener = QueueListener(lines, *handlers, respect_handler_level=True)
    logger.handlers[:] = [QueueHandler(lines)]
    listener.start()

    def stop() -> None:
        atexit.unregister(stop)
        logger.handlers[:] = handlers
        listener.stop()
    # A start that fails never reaches the normal shutdown, and its reason must be logged.
    atexit.register(stop)
    return stop

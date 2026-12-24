"""The slow database reads behind the History, Coverage, Fleet and similar pages.

Each builds its whole answer in memory, so a crowd of them at once took over a gigabyte
that was never given back, and slowed each other until none finished. They have two
threads of their own: the rest wait their turn, and live work never waits behind them.
Requests for the same thing at the same time share one read.
"""
import asyncio
import ctypes
from concurrent.futures import ThreadPoolExecutor
from functools import partial

# These reads mostly wait for the same interpreter lock, so more at once is slower: 24 heavy
# ones took 16 s one at a time, 27 s two at a time and over 65 s three at a time. Two, so that
# one very slow read does not hold up every page.
THREADS = 2
_IDLE_S = 5.0

_pool = ThreadPoolExecutor(THREADS, thread_name_prefix="page-query")
_running: dict[tuple, asyncio.Future] = {}

try:
    _malloc_trim = ctypes.CDLL(None).malloc_trim
except (AttributeError, OSError, TypeError):  # only the GNU C library has it
    _malloc_trim = None


def _done(loop, key) -> None:
    _running.pop(key, None)
    if not _running and _malloc_trim is not None:
        # Later, when the answer has been sent.
        loop.call_later(_IDLE_S, _give_back)


def _give_back() -> None:
    """Return the memory of finished answers to the system, which the C library keeps otherwise."""
    if not _running:
        _pool.submit(_malloc_trim, 0)


async def run(fn, *args, **kwargs):
    """Like asyncio.to_thread, for reads only.

    Callers that ask together get the same object: they may add to it, but only in a way
    that gives the same result when done twice. ``fn`` must be the same function each time,
    not one made for the request.
    """
    loop = asyncio.get_running_loop()
    key = (loop, fn, repr(args), repr(kwargs))
    future = _running.get(key)
    if future is None:
        future = loop.run_in_executor(_pool, partial(fn, *args, **kwargs))
        _running[key] = future
        future.add_done_callback(lambda _: _done(loop, key))
    # One caller giving up must not cancel the read for the others.
    return await asyncio.shield(future)

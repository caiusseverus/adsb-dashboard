"""Python's full memory clean-up, once an hour instead of whenever Python chooses, and freed memory given back.

It looks at every object while all threads wait: about 0.8 s on a Raspberry Pi, and by itself every minute or two.
There is next to nothing for it to find, as nearly all memory is freed without it. The small, quick clean-ups of new
objects go on as usual. Python 3.14 does the full one in small parts and takes no setting for it: it is left alone.

The C library keeps freed memory for later, for each thread apart: 100 to 200 MB after a few minutes, as the locator's
sums come and go. Once a minute it gives that back to the system, in a few milliseconds."""
import asyncio
import ctypes
import gc
import logging
import time

log = logging.getLogger(__name__)

EVERY_S = 3600
NEVER = 1_000_000                       # middle clean-ups before a full one: weeks of them
GIVE_BACK_S = 60

try:
    malloc_trim = ctypes.CDLL(None).malloc_trim
    malloc_trim.argtypes = [ctypes.c_size_t]
except (AttributeError, OSError, TypeError):  # only the GNU C library has it
    malloc_trim = None


def hold_off() -> None:
    young, middle, _ = gc.get_threshold()
    gc.set_threshold(young, middle, NEVER)


async def hourly() -> None:
    while gc.get_threshold()[2] == NEVER:
        await asyncio.sleep(EVERY_S)
        began = time.perf_counter()
        freed = gc.collect()
        log.info("Memory clean-up: %d objects freed in %.0f ms", freed, 1000 * (time.perf_counter() - began))


async def give_back() -> None:
    while malloc_trim is not None:
        await asyncio.sleep(GIVE_BACK_S)
        await asyncio.to_thread(malloc_trim, 0)   # other threads go on meanwhile

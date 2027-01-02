"""Optional bounded history for spacing discovery. No pulse-gap quantisation."""
from collections import deque

import numpy as np

from .decoder import _TICKS

REPLY = np.dtype([("ticks", "i8"), ("a", "u4"), ("lat", "i4"), ("lon", "i4")])
MAX_REPLIES = 3_200_000  # 61 MiB at most, fewer on low-rate receivers


class SpacingHistory:
    def __init__(self):
        self.blocks = deque()
        self.count = 0

    def clear(self):
        self.blocks.clear()
        self.count = 0

    def add(self, matches):
        while self.blocks and (len(self.blocks) >= 360 or self.count + len(matches) > MAX_REPLIES):
            self.count -= len(self.blocks.popleft())
        block = np.empty(len(matches), REPLY)
        block["ticks"] = np.rint(matches["t"] * _TICKS)
        block["a"] = matches["a"]
        for key in ("lat", "lon"):
            block[key] = np.rint(matches["i" + key] * 1e7)
        if len(block) and np.any(np.diff(block["ticks"]) < 0):
            block.sort(order="ticks")
        self.blocks.append(block)
        self.count += len(block)

"""Bounded receiver-time associations for the isolated Mode A/C process.

The native decoder has process-global state. Never construct this decoder in
the dashboard process or share its CPR output buffers between threads.
"""
import math
from collections import deque

import numpy as np

import decode_cffi
from decode_cffi import _ffi, _get_lib

_TICKS = 12_000_000
_CHUNK = 32768
# At least 11 bytes per frame, with at most one partial frame left over.
_MAX_FRAMES = _CHUNK // 11 + 2
_COMMON = (0, 0x1200, 0x7000, 0x2000, 0x1000, 0x7777)
_BURST = np.dtype([("t", "f8"), ("c", "u2"), ("signal", "u1")])
_REPORT = np.dtype([("t", "f8"), ("c", "u2"), ("a", "u4")])
_POSITION = np.dtype([("t", "f8"), ("a", "u4"), ("lat", "f8"), ("lon", "f8")])
_MATCH = np.dtype([("t", "f8"), ("a", "u4"), ("ilat", "f8"), ("ilon", "f8"),
                   ("dt", "f8"), ("dt2", "f8")])


# Preserve receiver time at full precision. Coordinates use 1e-7 degrees
# (about 1 cm) and gap codes are the fitter's exact 10 microsecond bins.
_HISTORY = np.dtype([("t", "f8"), ("a", "u4"), ("ilat", "i4"), ("ilon", "i4"),
                     ("dt", "u2"), ("dt2", "u2")])


def _pack(matches):
    packed = np.empty(len(matches), _HISTORY)
    packed["t"], packed["a"] = matches["t"], matches["a"]
    for key in ("ilat", "ilon"):
        packed[key] = np.rint(matches[key] * 1e7)
    for key in ("dt", "dt2"):
        packed[key] = np.rint(matches[key] * 1e5).clip(0, 6000)
    return packed


def _native_layout(name, **fields):
    """Expose only the required columns, using the native ABI's alignment."""
    return np.dtype(dict(names=list(fields), formats=list(fields.values()),
                         offsets=[_ffi.offsetof(name, k) for k in fields],
                         itemsize=_ffi.sizeof(name)))


_FRAME = _native_layout("beast_frame_t", msg_type="u1", timestamp="u8", payload=("u1", 14),
                        signal="u1", msg_len="u1")
_RESULT = _native_layout("decode_result_t", addr="u4", correctedbits="i4", squawk_valid="?",
                         squawk="u4", cpr_valid="?", cpr_odd="?", cpr_lat="u4", cpr_lon="u4")


def _associate(replies, reports, positions, start, *, past_only=False, singles=False):
    """Discovery uses lookahead. Shadow timing uses only earlier reports."""
    empty = np.empty(0, _MATCH)
    if not len(replies) or not len(reports) or not len(positions):
        return empty
    if singles:
        t = replies["t"]
        s = np.flatnonzero((t >= start) & (t < start + 10) & ~np.isin(replies["c"], _COMMON))
        return _join(replies, reports, positions, start, s, t[s], past_only, True)
    # Include a margin so a burst straddling a processing boundary is
    # reconstructed in full and owned by exactly one window, by midpoint.
    rows = replies[np.abs(replies["t"] - (start + 5)) < 5.5]
    if len(rows) < 3:
        return empty
    rows = rows[np.lexsort((rows["t"], rows["c"]))]
    t, c = rows["t"], rows["c"]
    s = np.r_[0, np.flatnonzero((np.diff(t) > .06) | (c[1:] != c[:-1])) + 1]
    e = np.r_[s[1:], len(t)]
    mid = (t[s] + t[e - 1]) / 2
    use = ((e - s >= 3) & (t[e - 1] - t[s] < .18) & (mid >= start)
           & (mid < start + 10) & ~np.isin(c[s], _COMMON))
    s, mid = s[use], mid[use]
    if not len(s):
        return empty
    return _join(rows, reports, positions, start, s, mid, past_only, False)


def _join(rows, reports, positions, start, s, mid, past_only, singles):
    t, c = rows["t"], rows["c"]
    # A cumulative count of address changes detects any competing aircraft
    # within a squawk's time range, including A-B-A sequences.
    key = reports["c"].astype(float) * 128 + (reports["t"] - start)
    order = key.argsort()
    key, addr = key[order], reports["a"][order]
    changes = np.r_[0, np.cumsum(addr[1:] != addr[:-1])]
    q = c[s].astype(float) * 128 + (mid - start)
    lo = np.searchsorted(key, q - 30)
    hi = np.searchsorted(key, q) if past_only else np.searchsorted(key, q + 30, side="right")
    i = np.flatnonzero(hi > lo)
    i = i[changes[lo[i]] == changes[hi[i] - 1]]
    s, mid, a = s[i], mid[i], addr[lo[i]]

    key = positions["a"].astype(float) * 128 + (positions["t"] - start)
    order = key.argsort()
    j = np.searchsorted(key[order], a.astype(float) * 128 + (mid - start))
    left = positions[order[(j - 1).clip(0)]]
    if past_only:
        ok = (left["a"] == a) & (left["t"] < mid) & (mid - left["t"] <= 3)
        result = np.zeros(len(s), _MATCH)
        result["t"], result["a"] = mid, a
        result["ilat"], result["ilon"] = left["lat"], left["lon"]
        return result[ok]
    right = positions[order[j.clip(max=len(order) - 1)]]
    dl = np.where(left["a"] == a, abs(mid - left["t"]), np.inf)
    dr = np.where(right["a"] == a, abs(right["t"] - mid), np.inf)
    ok = np.minimum(dl, dr) < 3
    fraction = (dr <= dl).astype(float)
    interp = (dl <= 3) & (dr <= 3) & (right["t"] > left["t"])
    np.divide(mid - left["t"], right["t"] - left["t"], out=fraction, where=interp)
    result = np.empty(len(s), _MATCH)
    result["t"], result["a"] = mid, a
    if not singles:
        result["dt"], result["dt2"] = t[s + 1] - t[s], t[s + 2] - t[s + 1]
    else:
        result["dt"] = result["dt2"] = 0
    result["ilat"] = left["lat"] + fraction * (right["lat"] - left["lat"])
    delta = (right["lon"] - left["lon"] + 180) % 360 - 180
    result["ilon"] = (left["lon"] + fraction * delta + 180) % 360 - 180
    return result[ok]


def _km(a, b):
    lat, lon = map(math.radians, a)
    lat2, lon2 = map(math.radians, b)
    h = math.sin((lat2 - lat) / 2)**2 + math.cos(lat) * math.cos(lat2) * math.sin((lon2 - lon) / 2)**2
    return 12742 * math.asin(math.sqrt(min(h, 1)))


class Decoder:
    """One splitter connection. Reject associations across clock epochs."""

    def __init__(self, rx):
        self.rx = tuple(rx)
        self._lib = _get_lib()
        self._parser = _ffi.new("beast_parser_t *")
        self._lib.beast_parser_init(self._parser)
        self._frames = _ffi.new("beast_frame_t[]", _MAX_FRAMES)
        self._results = _ffi.new("decode_result_t[]", _MAX_FRAMES)
        self._statuses = _ffi.new("int[]", _MAX_FRAMES)
        self._bad = _ffi.new("uint32_t *")
        # The first window matures after 71 s, so this holds about 7,000
        # replies/s. A smaller buffer clears before every window and never matches.
        self._replies = np.empty(512_000, _BURST)
        self._reports = np.empty(80_000, _REPORT)
        self._positions = np.empty(40_000, _POSITION)
        self._history = deque(maxlen=360)
        self.singles = None
        self.mode_ac = self.mode_s = self.resets = self.dropped = self.malformed = 0
        self._origin = self._last = self._overrun = None
        self.duration_s = 0.0
        self._clear_pending()

    def _clear_pending(self):
        if self.singles is not None:
            self.singles.clear()
        self._tracks = {}
        self._next = self.duration_s + 30
        self._nr = self._ns = self._np = 0

    @property
    def overloaded(self):
        """Pending data was cleared too recently for a new window to mature."""
        return self._overrun is not None and self.duration_s - self._overrun < 90

    def feed(self, chunk: bytes):
        buf = _ffi.from_buffer(chunk)
        for offset in range(0, len(chunk), _CHUNK):
            size = min(len(chunk) - offset, _CHUNK)
            count = self._lib.beast_parse_chunk(self._parser, buf + offset, size,
                                                self._frames, _MAX_FRAMES, self._bad)
            self.malformed += self._bad[0]
            frames = np.frombuffer(_ffi.buffer(self._frames), _FRAME, count)
            ac = int(np.count_nonzero(frames["msg_type"] == 49))
            self.mode_ac += ac
            self.mode_s += count - ac
            # Synthetic MLAT and UAT timestamps cannot join a hardware epoch.
            ts = frames["timestamp"]
            valid = (ts != 0) & (ts != 0xFF004D4C4154) & (ts != 0xFF004D4C4155)
            self.dropped += count - int(valid.sum())
            if not valid.any():
                continue
            frames = frames[valid]
            ticks = frames["timestamp"].astype(np.int64)
            gap = np.diff(ticks, prepend=self._last if self._last is not None else ticks[0])
            breaks = np.flatnonzero((gap < -_TICKS) | (gap > 10 * _TICKS))
            if breaks.size:
                i = breaks[-1]
                self.resets += len(breaks)
                self.dropped += int(i)
                frames, ticks = frames[i:], ticks[i:]
                self._origin = None
                self._history.clear()
                self._overrun = None
                self.duration_s = 0.0
                self._clear_pending()
            if self._origin is None:
                self._origin = int(ticks[0])
            self._last = int(ticks[-1])
            self.duration_s = (self._last - self._origin) / _TICKS
            self._ingest(frames)
            while self.duration_s >= self._next + 41:
                self._advance()

    def _ingest(self, frames):
        ac = frames["msg_type"] == 49
        df = frames["payload"][:, 0] >> 3
        refs = frames[~ac & ((df == 5) | (df == 11) | (df == 17) | (df == 18) | (df == 21))]
        replies = frames[ac]
        if (self._nr + len(replies) > len(self._replies)
                or self._ns + len(refs) > len(self._reports)
                or self._np + len(refs) > len(self._positions)
                or len(self._tracks) > 4096):
            # A truncated window could make an ambiguous squawk look unique.
            self.dropped += self._nr + self._ns + self._np
            self._overrun = self.duration_s
            self._clear_pending()
        if len(replies):
            rows = self._replies[self._nr:self._nr + len(replies)]
            self._nr += len(rows)
            rows["t"] = (replies["timestamp"].astype(np.int64) - self._origin) / _TICKS
            rows["c"] = replies["payload"][:, 0].astype(np.uint16) * 256 + replies["payload"][:, 1]
            rows["signal"] = replies["signal"]
        if not len(refs):
            return

        # Read native batches in place. No per-frame Python dictionaries, no
        # velocity, Comm-B diagnostics or aircraft state updates on this path.
        n = len(refs)
        self._lib.decode_messages_batch(_ffi.from_buffer("beast_frame_t[]", refs), n,
                                        self._results, self._statuses)
        result = np.frombuffer(_ffi.buffer(self._results), _RESULT, n)
        status = np.frombuffer(_ffi.buffer(self._statuses), np.intc, n)
        clean = (status == 0) & (result["correctedbits"] == 0)
        t = (refs["timestamp"].astype(np.int64) - self._origin) / _TICKS
        i = np.flatnonzero(clean & result["squawk_valid"])
        rows = self._reports[self._ns:self._ns + len(i)]
        self._ns += len(i)
        rows["t"], rows["c"], rows["a"] = t[i], result["squawk"][i], result["addr"][i]
        tc = refs["payload"][:, 4] >> 3
        airborne = ((tc >= 9) & (tc <= 18)) | ((tc >= 20) & (tc <= 22))
        for i in np.flatnonzero(clean & result["cpr_valid"] & airborne):
            row = result[i]
            self._position(float(t[i]), int(row["addr"]), int(row["cpr_odd"]),
                           int(row["cpr_lat"]), int(row["cpr_lon"]))

    def _position(self, t, addr, odd, lat, lon):
        track = self._tracks.setdefault(addr, [None, None, None])
        track[odd] = (t, lat, lon)
        other, last = track[1 - odd], track[2]
        if other and 0 <= t - other[0] <= 10:
            pos = decode_cffi.solve_cpr_airborne(*track[0][1:], *track[1][1:], odd)
        elif last and 0 <= t - last[0] <= 30:
            pos = decode_cffi.solve_cpr_relative(*last[1:], lat, lon, odd)
        else:
            return
        if pos is None or _km(self.rx, pos) > 600:
            return
        if last and t - last[0] <= 60 and _km(last[1:], pos) > .4 * (t - last[0]) + .5:
            return
        track[2] = (t, *pos)
        self._positions[self._np] = (t, addr, *pos)
        self._np += 1

    def _advance(self):
        if self.singles is not None:
            try:
                self.singles.add(_associate(self._replies[:self._nr], self._reports[:self._ns],
                                            self._positions[:self._np], self._next, singles=True))
            except Exception:
                import logging
                logging.getLogger(__name__).exception("Disabling optional spacing history")
                self.singles = None
        matches = _associate(self._replies[:self._nr], self._reports[:self._ns],
                             self._positions[:self._np], self._next)
        if len(matches) > 2048:
            self.dropped += len(matches) - 2048
            matches = matches[np.linspace(0, len(matches) - 1, 2048, dtype=int)]
        self._history.append(_pack(matches))
        self._next += 10
        self._nr = _retain(self._replies, self._nr, self._next - 1)
        self._ns = _retain(self._reports, self._ns, self._next - 30)
        self._np = _retain(self._positions, self._np, self._next - 3)

    def snapshot(self, *, packed=False):
        """Independent copy of at most an hour of mature observations."""
        data = np.concatenate(self._history) if self._history else np.empty(0, _HISTORY)
        if len(data) and data["t"].min() < self.duration_s - 3600:
            data = data[data["t"] >= self.duration_s - 3600]
        if packed:
            return dict(history=data, rx=np.asarray(self.rx))
        return unpack(data, np.asarray(self.rx))


def unpack(history, rx):
    return dict(t=history["t"].copy(), a=history["a"].copy(), rx=rx,
                ilat=history["ilat"] / 1e7, ilon=history["ilon"] / 1e7,
                dt=history["dt"] / 1e5, dt2=history["dt2"] / 1e5)


def _retain(rows, count, cutoff):
    keep = rows[:count][rows["t"][:count] >= cutoff]
    rows[:len(keep)] = keep
    return len(keep)

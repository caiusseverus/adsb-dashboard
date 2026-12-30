"""Receiver counters. Updates run under the aircraft lock, never on a timer per frame."""
from collections import Counter, deque
from dataclasses import dataclass, field
from math import ceil

import config
from commb_metrics import CommBMetrics
from beast_clock import measurement_interval
from signal_utils import raw_signal_to_dbfs


@dataclass(slots=True)
class Second:
    local: int = 0
    corrected: int = 0
    synthetic: int = 0
    forwarded: int = 0
    df: list[int] = field(default_factory=lambda: [0] * 32)
    signals: Counter = field(default_factory=Counter)
    rejected: Counter = field(default_factory=Counter)
    gaps: int = 0
    fallbacks: int = 0
    first_fixes: list[float] = field(default_factory=list)

    def position(self, ac, ts: float, *, sequence: int | None = None) -> None:
        """Count accepted Beast fixes by identity; JSON uses its reported position time."""
        previous = ac._last_published_ts
        ref = None
        if sequence is None:
            if ts <= previous:
                return
        else:
            if sequence <= ac._last_published_sequence:
                return
            ac._last_published_sequence = sequence
            ref = ac._position_ref
        if not previous:
            self.first_fixes.append(max(0, ts - ac.first_seen))
        else:
            if measurement_interval(ref, ac._last_published_ref, ts - previous) > config.POS_FRESH_S:
                self.gaps += 1
            if ac.mlat and not ac._last_published_mlat:
                self.fallbacks += 1
        ac._last_published_ts = ts
        ac._last_published_ref = ref
        ac._last_published_mlat = ac.mlat


def percentile(values, p):
    if not values:
        return None
    return round(sorted(values)[ceil(len(values) * p / 100) - 1], 3)


def position_metrics(positions: list[tuple], now: float) -> dict:
    """Each entry is (timestamp or None if unpublishable, MLAT, range_nm)."""
    fresh_adsb = fresh_mlat = stale = 0
    ages, ranges = [], []
    for ts, mlat, distance in positions:
        if not ts:
            continue
        age = max(0, now - ts)
        ages.append(age)
        if age > config.POS_FRESH_S:
            stale += 1
        elif mlat:
            fresh_mlat += 1
        else:
            fresh_adsb += 1
            if distance is not None:
                ranges.append(distance)
    return {
        "tracked": len(positions), "pos_fresh_s": config.POS_FRESH_S,
        "fresh_adsb": fresh_adsb, "fresh_mlat": fresh_mlat,
        "stale_positions": stale, "no_position": len(positions) - len(ages),
        "position_age_p50_s": percentile(ages, 50),
        "position_age_p95_s": percentile(ages, 95),
        "range_p95_nm": percentile(ranges, 95),
    }


def window_metrics(seconds: list[Second]) -> dict:
    """Aggregate immutable, fully elapsed seconds only. Exclude forwarded feeds from RF metrics."""
    beast = config.INGEST_MODE != 'readsb'
    signals, rejected = Counter(), Counter()
    for s in seconds:
        signals.update(s.signals)
        rejected.update(s.rejected)
    counts = {str(i): n for i, n in enumerate(map(sum, zip(*(s.df for s in seconds)))) if n}
    n_signals = sum(signals.values())
    percentiles = {}
    cumulative = 0
    strong = 0
    for raw, n in sorted(signals.items()):
        cumulative += n
        dbfs = raw_signal_to_dbfs(raw)
        if dbfs >= -3:
            strong += n
        for p in (10, 50, 90):
            if cumulative * 100 >= n_signals * p:
                percentiles.setdefault(p, dbfs)
    return {
        "mode": config.INGEST_MODE, "window_s": len(seconds),
        "local_input": sum(s.local for s in seconds) if beast else None,
        "synthetic_input": sum(s.synthetic for s in seconds) if beast else None,
        "forwarded_input": sum(s.forwarded for s in seconds) if beast else None,
        "df_counts": counts if beast else None,
        "accepted": sum(counts.values()) if beast else None,
        "corrected": sum(s.corrected for s in seconds) if beast else None,
        "rejected": sum(rejected.values()) if beast else None,
        "rejected_reasons": dict(rejected) if beast else None,
        "signal_samples": n_signals if beast else None,
        "signal_p10_dbfs": percentiles.get(10),
        "signal_p50_dbfs": percentiles.get(50),
        "signal_p90_dbfs": percentiles.get(90),
        "strong_pct": round(100 * strong / n_signals, 2) if n_signals else None,
        "gaps": sum(s.gaps for s in seconds),
        "fallbacks": sum(s.fallbacks for s in seconds),
        "first_fix_p50_s": percentile([t for s in seconds for t in s.first_fixes], 50),
    }


@dataclass(slots=True)
class QualityMinute:
    bins: list[int] = field(default_factory=lambda: [0] * 256)
    missing: int = 0
    # Each row holds 25 ft, then 100 ft reports.
    formats: dict[int, list[int]] = field(default_factory=lambda: {
        df: [0, 0] for df in (0, 4, 16, 17, 20)
    })
    absent: int = 0
    metres: int = 0
    invalid: int = 0
    repaired: int = 0

    def altitude(self, df, raw, decoded):
        if df == 17:
            tc = raw[4] >> 3
            if tc and not 9 <= tc <= 18:
                return
            if not (raw[5] or raw[6] & 0xf0):
                self.absent += 1
                return
            q = raw[5] & 1
        elif df in (0, 4, 16, 20):
            if raw[3] & 0x40:
                self.metres += 1
                return
            if not (raw[3] or raw[2] & 0x1f):
                self.absent += 1
                return
            q = raw[3] & 0x10
        else:
            return
        if "baro_alt" in decoded:
            self.formats[df][not q] += 1
        else:
            self.invalid += 1

    def summary(self, native):
        bins = self.bins
        return {
            "signal_measured": sum(bins), "signal_missing": self.missing,
            "signal_zero": bins[0], "signal_max": bins[255],
            "signal_levels": 256 - bins.count(0), "signal_dominant": max(bins),
            "alt25": sum(pair[0] for pair in self.formats.values()) if native else None,
            "alt100": sum(pair[1] for pair in self.formats.values()) if native else None,
        }


class ReceiverMetrics:
    def __init__(self, commb_supported=False, native=False):
        self.native = native
        self.reset_quality()
        self.commb = CommBMetrics(commb_supported)
        self.current = Second()
        self.seconds = deque(maxlen=60)
        self.minutes = deque(maxlen=60)
        self.last_message = None
        self.drops = 0
        self._previous_drops = 0

    def reset_quality(self, since=0):
        self._quality_since = since
        self.quality = QualityMinute()
        self.completed_quality = None

    def close_second(self):
        self.seconds.append(self.current)
        self.current = Second()

    def close_minute(self, ts: int, elapsed: int, positions: list[tuple]):
        # A startup minute can be shorter than 60 s. Never include the prior minute.
        self.commb.close(ts, elapsed)
        sample = window_metrics(list(self.seconds)[-elapsed:])
        pos = position_metrics(positions, ts + 60)
        total = pos["tracked"]
        row = {
            "ts": ts, "aircraft": total,
            "position": 100 * pos["fresh_adsb"] / total if total else None,
            "fresh_adsb": pos["fresh_adsb"], "fresh_mlat": pos["fresh_mlat"],
            "range": pos["range_p95_nm"],
        }
        local = sample["local_input"]
        if local is not None:
            row.update({
                "msgs": local / elapsed,
                "per_aircraft": local / elapsed / total if total else None,
                "mlat": sample["synthetic_input"] / elapsed,
                "signal": sample["signal_p50_dbfs"], "weak": sample["signal_p10_dbfs"],
                "p90": sample["signal_p90_dbfs"], "strong_pct": sample["strong_pct"],
                "rejected": sample["rejected"] * 100 / local if local else None,
                "drops": self.drops - self._previous_drops,
            })
            self._previous_drops = self.drops
            for df in (0, 4, 5, 11, 16, 17, 18, 20, 21, 24):
                row[f"df{df}"] = sample["df_counts"].get(str(df), 0) / elapsed
        quality = self.quality
        self.quality = QualityMinute()
        # After a long suspension the rate chart backfills empty seconds.
        # They provide no evidence of signal or altitude coverage.
        if ts + 60 <= self._quality_since:
            self.minutes.append(row)
            return
        elapsed = min(elapsed, ts + 60 - self._quality_since)
        summary = quality.summary(self.native) if local is not None else {}
        row.update(summary)
        self.completed_quality = {
            "ts": ts, "elapsed": elapsed, "mode": config.INGEST_MODE,
            "available": local is not None, "altitude_available": local is not None and self.native,
            **summary, "bins": quality.bins if local is not None else None,
            "formats": quality.formats if local is not None and self.native else None,
            "skipped": {k: getattr(quality, k) for k in ("absent", "metres", "invalid", "repaired")}
                       if local is not None and self.native else None,
        }
        self.minutes.append(row)

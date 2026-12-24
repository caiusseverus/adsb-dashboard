"""Message-level event tracking. Called under AircraftState's lock, without I/O."""

from collections import Counter
from dataclasses import dataclass
from uuid import uuid4

from beast_clock import TimingRef, measurement_interval

EMERGENCY = {"7700": "general", "7600": "nordo", "7500": "unlawful"}
EMERGENCY_STATES = ("none", "general", "lifeguard", "minimum fuel", "nordo",
                    "unlawful", "downed", "reserved")
CONFIRM_WINDOW = 12
LOSS_TIMEOUT = 60
# The same emergency code from the same aircraft within this time is the same emergency.
SAME_EMERGENCY_S = 1800
# These replies carry no checksum of their own: it is mixed with the address. About one in a
# hundred is noise that happens to fit an aircraft in range, and so carries a random code.
UNCHECKED_SOURCES = ("DF5", "DF21")


@dataclass(slots=True)
class _Timing:
    first: tuple[float, TimingRef | None]
    latest: tuple[float, TimingRef | None]


class EventState:
    def __init__(self):
        self.open = {}
        self.ended = {}  # confirmed emergencies that may yet go on: (icao, code) -> row
        self.dirty = {}
        # Receiver-domain metadata is transient; persisted events have wall
        # timestamps only and use wall ordering after a process restart.
        self._timing: dict[str, _Timing] = {}
        self.counters = Counter(dict.fromkeys((
            "squawk_reports", "emergency_reports", "df16", "bds30", "tc28_ra",
            "rejected_ra", "duplicate_reports", "squawk_confirmations",
            "acas_confirmations", "unconfirmed", "signal_lost", "stray_squawks",
        ), 0))
        self.last_message_ts = self.last_squawk_ts = self.last_acas_ts = None

    def diagnostics(self):
        return dict(counters=dict(self.counters), last_message_ts=self.last_message_ts,
                    last_squawk_ts=self.last_squawk_ts, last_acas_ts=self.last_acas_ts)

    def restore(self, rows, now):
        for row in rows:
            if row["status"] in ("pending", "active"):
                self.open[row["kind"], row["icao"]] = row
            else:
                self.ended[row["icao"], row["squawk"]] = row
        self.expire(now)

    def _close(self, row, status):
        if row["status"] == "pending":
            status = "unconfirmed"
            self.counters["unconfirmed"] += 1
        elif status == "lost":
            self.counters["signal_lost"] += 1
        row["status"] = status
        if row["kind"] == "squawk" and status != "unconfirmed":
            self.ended[row["icao"], row["squawk"]] = row
        self.open.pop((row["kind"], row["icao"]))
        self._timing.pop(row["event_key"], None)
        self.dirty[row["event_key"]] = row

    def _current(self, kind, icao, now, timing_ref: TimingRef | None = None):
        row = self.open.get((kind, icao))
        if row:
            timing = self._timing.get(row["event_key"])
            age = now - row["ts_last"]
            if timing_ref is not None and timing is not None:
                last_wall, last_ref = timing.latest
                age = measurement_interval(timing_ref, last_ref, now - last_wall)
            timeout = CONFIRM_WINDOW if kind == "acas" and row["status"] == "pending" else LOSS_TIMEOUT
            if age > timeout:
                self._close(row, "lost")
                return None
        return row

    def expire(self, now):
        for kind, icao in list(self.open):
            self._current(kind, icao, now)
        for key, row in list(self.ended.items()):
            if now - row["ts_last"] > SAME_EMERGENCY_S:
                del self.ended[key]

    def _resume(self, icao, code, now):
        """The emergency this aircraft had a short while ago, open again; else None."""
        row = self.ended.pop((icao, code), None)
        if row is None or now - row["ts_last"] > SAME_EMERGENCY_S:
            return None
        row.update(status="active", next_squawk=None, code_change_ts=None)
        self.open["squawk", icao] = row
        return row

    def drain(self, now):
        self.expire(now)
        changes = []
        for row in self.dirty.values():
            # Stages are appended by replacing the list, so a shallow copy is stable.
            changes.append(row.copy())
            row.pop("notify", None)
        self.dirty.clear()
        return changes

    def _observe(self, row, kind, ac, now, source, timing_ref):
        instant = (now, timing_ref)
        if row is None:
            row = dict(kind=kind, icao=ac.icao, ts=now, event_key=uuid4().hex,
                       status="pending", observations=0, source=source)
            self.open[kind, ac.icao] = row
            self._timing[row["event_key"]] = _Timing(instant, instant)
        else:
            timing = self._timing.setdefault(row["event_key"], _Timing((row["ts"], None), instant))
            timing.latest = instant
            if source not in row["source"].split(", "):
                row["source"] += ", " + source
        row["observations"] += 1
        row["ts_last"] = max(now, row.get("ts_last", now))
        for key in ("altitude", "callsign", "operator", "range_nm", "registration"):
            value = getattr(ac, key)
            if value is not None:
                row[key] = value
        self.dirty[row["event_key"]] = row
        return row

    def _confirm(self, row):
        row.update(status="active", notify=True)
        self.counters[row["kind"] + "_confirmations"] += 1

    def _is_ordered(self, ac, kind, now, timing_ref):
        last = ac._event_reports.get(kind)
        if last is None:
            row = self.open.get((kind, ac.icao))
            if row:
                last = (row["ts_last"], None)
        if last is not None and measurement_interval(timing_ref, last[1], now - last[0]) <= 0:
            # Exact ties cannot substantiate a second observation or a
            # transition. Retain the first report for equal-clock conflicts.
            self.counters["duplicate_reports"] += 1
            return False
        return True

    def squawk(self, ac, code, now, source, emergency=None, *,
               timing_ref: TimingRef | None = None, readsb_epoch: int | None = None) -> bool:
        """Apply an ordered report and return whether it was accepted."""
        self.last_squawk_ts = max(now, self.last_squawk_ts or now)
        self.counters["squawk_reports"] += 1
        # Two readsb snapshot walls are comparable only within the same
        # producer epoch. The ordered intake has already verified the change.
        # Beast, restored rows and undated JSON retain their usual ordering.
        prior_epoch = ac._readsb_squawk_epoch
        if readsb_epoch is not None and prior_epoch is not None and readsb_epoch != prior_epoch:
            if readsb_epoch < prior_epoch:
                self.counters["duplicate_reports"] += 1
                return False
        elif not self._is_ordered(ac, "squawk", now, timing_ref):
            return False
        held, ac._held_squawk = ac._held_squawk, None
        if source in UNCHECKED_SOURCES:
            row = self.open.get(("squawk", ac.icao))
            current = ac.squawk or (row and row["squawk"])
            if current == code:
                self.counters["stray_squawks"] += held is not None
            elif current:
                # A change counts once it is repeated, and then from its first report.
                if held is None or held[0] != code:
                    self.counters["stray_squawks"] += held is not None
                    ac._held_squawk = (code, now, source, timing_ref)
                    return False
                if measurement_interval(timing_ref, held[3], now - held[1]) <= 0:
                    ac._held_squawk = held
                    self.counters["duplicate_reports"] += 1
                    return False
                self._apply_squawk(ac, *held[:3], None, held[3], None)
        self._apply_squawk(ac, code, now, source, emergency, timing_ref, readsb_epoch)
        return True

    def _apply_squawk(self, ac, code, now, source, emergency, timing_ref, readsb_epoch):
        ac._readsb_squawk_epoch = readsb_epoch
        ac._event_reports["squawk"] = (now, timing_ref)
        previous = ac.squawk
        ac.squawk = code
        ac._field_times["squawk"] = (now, timing_ref)
        ac._field_receipts["squawk"] = ac._last_receipt_mono
        row = self._current("squawk", ac.icao, now, timing_ref)
        if row and row["squawk"] != code:
            row["next_squawk"] = code
            row["code_change_ts"] = max(now, row["ts_last"])
            self._close(row, "cleared")
            row = None
        if code not in EMERGENCY:
            return
        if row is None:
            row = self._resume(ac.icao, code, now)
        self.counters["emergency_reports"] += 1
        row = self._observe(row, "squawk", ac, now, source, timing_ref)
        row["squawk"] = code
        row.setdefault("previous_squawk", previous)
        if emergency:
            row["emergency"] = emergency
        # JSON contains a cached code, not a per-message reception timestamp.
        # Only an explicit corroborating emergency state can confirm that source.
        if row["status"] == "pending":
            if source == "readsb":
                if emergency == EMERGENCY[code]:
                    self._confirm(row)
            elif row["observations"] >= 2:
                first_wall, first_ref = self._timing[row["event_key"]].first
                if measurement_interval(timing_ref, first_ref, now - first_wall) >= 2:
                    self._confirm(row)

    def advisory(self, ac, result, now, source, threat, *, timing_ref: TimingRef | None = None):
        self.last_acas_ts = max(now, self.last_acas_ts or now)
        if not self._is_ordered(ac, "acas", now, timing_ref):
            return
        row = self._current("acas", ac.icao, now, timing_ref)
        raw = result["threat_icao"]
        if row and raw and row.get("raw_threat_icao") not in (None, raw):
            if result["rat"]:
                return
            self._close(row, "lost")
            ac.acas_ra_ts = None
            row = None
        ac._event_reports["acas"] = (now, timing_ref)
        if result["rat"]:
            if row:
                published = max(now, row["ts_last"])
                row.update(rat=True, ts_last=published, observations=row["observations"] + 1)
                row["stages"] = row["stages"] + [dict(ts=published, ra_description="Clear of conflict")]
                self._close(row, "cleared")
            ac.acas_ra_ts = ac.acas_ra_desc = ac.acas_threat_icao = None
            ac.acas_ra_corrective = False
            return
        if row and row["status"] == "pending" and any(
            row[key] != result[key] for key in ("ara_bits", "rac_bits", "mte")
        ):
            self._close(row, "unconfirmed")
            row = None
        row = self._observe(row, "acas", ac, now, source, timing_ref)
        if row.get("ra_description") != result["ra_description"]:
            row["stages"] = row.get("stages", []) + [
                dict(ts=row["ts_last"], ra_description=result["ra_description"], source=source)]
        # DF16 has no threat identity. Keep the details from a corroborating report.
        if raw:
            row["raw_threat_icao"] = raw
        if threat:
            row["threat_icao"] = threat
        for key, value in result.items():
            if key != "threat_icao" and value is not None and (key != "tti" or value or key not in row):
                row[key] = value
        if row["status"] == "pending" and row["observations"] >= 2:
            self._confirm(row)
        if row["status"] == "active":
            ac.acas_ra_desc = row["ra_description"]
            ac.acas_ra_corrective = row["ra_corrective"]
            ac.acas_threat_icao = row.get("threat_icao")
            ac.acas_sensitivity = row.get("sensitivity_level", ac.acas_sensitivity)
            ac.acas_ra_ts = row["ts_last"]

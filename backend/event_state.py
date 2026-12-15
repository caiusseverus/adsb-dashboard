"""Message-level event tracking. Called under AircraftState's lock, without I/O."""

from collections import Counter
from uuid import uuid4

EMERGENCY = {"7700": "general", "7600": "nordo", "7500": "unlawful"}
EMERGENCY_STATES = ("none", "general", "lifeguard", "minimum fuel", "nordo",
                    "unlawful", "downed", "reserved")
CONFIRM_WINDOW = 12
LOSS_TIMEOUT = 60


class EventState:
    def __init__(self):
        self.open = {}
        self.dirty = {}
        self.counters = Counter(dict.fromkeys((
            "squawk_reports", "emergency_reports", "df16", "bds30", "tc28_ra",
            "rejected_ra", "duplicate_reports", "squawk_confirmations",
            "acas_confirmations", "unconfirmed", "signal_lost",
        ), 0))
        self.last_message_ts = self.last_squawk_ts = self.last_acas_ts = None

    def diagnostics(self):
        return dict(counters=dict(self.counters), last_message_ts=self.last_message_ts,
                    last_squawk_ts=self.last_squawk_ts, last_acas_ts=self.last_acas_ts)

    def restore(self, rows, now):
        for row in rows:
            self.open[row["kind"], row["icao"]] = row
        self.expire(now)

    def _close(self, row, status):
        if row["status"] == "pending":
            status = "unconfirmed"
            self.counters["unconfirmed"] += 1
        elif status == "lost":
            self.counters["signal_lost"] += 1
        row["status"] = status
        self.open.pop((row["kind"], row["icao"]))
        self.dirty[row["event_key"]] = row

    def _current(self, kind, icao, now):
        row = self.open.get((kind, icao))
        if row:
            age = now - row["ts_last"]
            timeout = CONFIRM_WINDOW if kind == "acas" and row["status"] == "pending" else LOSS_TIMEOUT
            if age > timeout:
                self._close(row, "lost")
                return None
        return row

    def expire(self, now):
        for kind, icao in list(self.open):
            self._current(kind, icao, now)

    def drain(self, now):
        self.expire(now)
        changes = []
        for row in self.dirty.values():
            # Stages are appended by replacing the list, so a shallow copy is stable.
            changes.append(row.copy())
            row.pop("notify", None)
        self.dirty.clear()
        return changes

    def _observe(self, row, kind, ac, now, source):
        if row is None:
            row = dict(kind=kind, icao=ac.icao, ts=now, event_key=uuid4().hex,
                       status="pending", observations=0, source=source)
            self.open[kind, ac.icao] = row
        elif source not in row["source"].split(", "):
            row["source"] += ", " + source
        row["observations"] += 1
        row["ts_last"] = now
        for key in ("altitude", "callsign", "operator", "range_nm", "registration"):
            value = getattr(ac, key)
            if value is not None:
                row[key] = value
        self.dirty[row["event_key"]] = row
        return row

    def _confirm(self, row):
        row.update(status="active", notify=True)
        self.counters[row["kind"] + "_confirmations"] += 1

    def squawk(self, ac, code, now, source, emergency=None):
        self.last_squawk_ts = now
        self.counters["squawk_reports"] += 1
        previous = ac.squawk
        ac.squawk = code
        row = self._current("squawk", ac.icao, now)
        if row and row["squawk"] != code:
            row["next_squawk"] = code
            row["code_change_ts"] = now
            self._close(row, "cleared")
            row = None
        if code not in EMERGENCY:
            return
        self.counters["emergency_reports"] += 1
        if row and now <= row["ts_last"]:
            self.counters["duplicate_reports"] += 1
            return
        row = self._observe(row, "squawk", ac, now, source)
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
            elif row["observations"] >= 2 and now - row["ts"] >= 2:
                self._confirm(row)

    def advisory(self, ac, result, now, source, threat):
        self.last_acas_ts = now
        row = self._current("acas", ac.icao, now)
        raw = result["threat_icao"]
        if row and raw and row.get("raw_threat_icao") not in (None, raw):
            if result["rat"]:
                return
            self._close(row, "lost")
            ac.acas_ra_ts = None
            row = None
        if result["rat"]:
            if row:
                row.update(rat=True, ts_last=now, observations=row["observations"] + 1)
                row["stages"] = row["stages"] + [dict(ts=now, ra_description="Clear of conflict")]
                self._close(row, "cleared")
            ac.acas_ra_ts = ac.acas_ra_desc = ac.acas_threat_icao = None
            ac.acas_ra_corrective = False
            return
        if row and now <= row["ts_last"]:
            self.counters["duplicate_reports"] += 1
            return
        if row and row["status"] == "pending" and any(
            row[key] != result[key] for key in ("ara_bits", "rac_bits", "mte")
        ):
            self._close(row, "unconfirmed")
            row = None
        row = self._observe(row, "acas", ac, now, source)
        if row.get("ra_description") != result["ra_description"]:
            row["stages"] = row.get("stages", []) + [
                dict(ts=now, ra_description=result["ra_description"], source=source)]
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
            ac.acas_ra_ts = now

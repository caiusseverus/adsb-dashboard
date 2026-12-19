import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import radar_population_baseline as app


def state(key, state, ts, age=0, gen="8"):
    sync = dict(ts=ts, age_s=age, origin={"generation": gen}, present=state != "absent",
                usable=state == "usable", holdover=state == "holdover")
    return {"id": key, "sync": sync, "lon": 123, "note": "MUST NEVER APPEAR"}


def poll(sec, *tracks, count=77):
    return dict(elapsed_s=sec, tracks_response={"tracks": list(tracks)}, aircraft_count=count)


class PopulationTests(unittest.TestCase):
    def test_time_coverage_and_anonymity(self):
        r = app.Baseline([91234, 76543], 20, 15)
        for t, status, traffic in ((0, "usable", 8), (5, "holdover", 10), (10, "unusable", 33), (15, "usable", 34)):
            r.add(poll(t, state(91234, status, 8000 + t), state(111, status, t), count=traffic))
        result = r.result()
        self.assertEqual(result["all"]["track_seconds"], dict(usable=5, holdover=5, unusable=5, unknown=15))
        self.assertEqual(result["all"]["observed_fraction"], .5)
        self.assertEqual(result["by_dashboard_aircraft_count"]["unknown"]["track_seconds"]["holdover"], 5)
        self.assertEqual(result["recovery"]["median_completed_sampled_s"], 10)
        for secret in ["91234", "76543", "MUST NEVER", "lon", "8000"]:
            self.assertNotIn(secret, json.dumps(result))

    def test_epoch_gap_and_end_censor(self):
        r = app.Baseline([1], 10, 15)
        for t, status, gen in [(0,"usable","8"),(5,"holdover","8"),(10,"holdover","9"),
                               (15,"usable","9"),(20,"holdover","9"),(60,"usable","9"),(65,"unusable","9")]:
            r.add(poll(t, state(1, status, t, gen=gen)))
        self.assertEqual(r.result()["all"]["track_seconds"]["unknown"], 45)
        self.assertEqual(r.result()["recovery"], dict(observed_losses=3, completed=0,
            censored_at_gap_or_change=2, censored_at_end=1, median_completed_sampled_s=None))

    def test_unsynchronised_legacy_and_expiring_sample(self):
        r = app.Baseline([3], 20, 15)
        r.add(poll(0, state(3, "absent", 400, 12, gen=None)))
        r.add(poll(10, state(3, "usable", 412, gen=None)))
        r.add(poll(15, state(3, "holdover", 417, gen=None)))
        self.assertEqual(r.result()["all"]["track_seconds"], dict(unusable=3, unknown=7, usable=5, holdover=0))
        self.assertEqual(r.result()["recovery"]["observed_losses"], 0)

    def test_unknown_is_not_zero_or_unusable(self):
        r = app.Baseline([7], 10, 15)
        r.add(poll(0, state(7, "usable", 10), count=False))
        r.add({"elapsed_s": 5, "tracks_response": None})
        r.add(poll(10))
        result = r.result()
        self.assertEqual(result["missing_track_polls"], 1)
        self.assertEqual(result["all"]["track_seconds"]["unknown"], 10)
        self.assertIsNone(result["all"]["usable_fraction_of_observed"])
        self.assertEqual(app.traffic_band(False), "unknown")

    def test_invalid_order_and_duplicates_rejected(self):
        r = app.Baseline([1], 10, 15)
        with self.assertRaises(ValueError):
            r.add(poll(0, state(1, "usable", 0), state(1, "usable", 0)))
        r.add(poll(0))
        with self.assertRaises(ValueError):
            r.add(poll(0))

    def test_timestamp_rollback_unknown(self):
        r = app.Baseline([1], 10, 15)
        r.add(poll(0, state(1, "usable", 300)))
        r.add(poll(5, state(1, "unusable", 290)))
        self.assertEqual(r.result()["all"]["track_seconds"]["unknown"], 5)

    def test_collector_only_opt_in_loopback_gets(self):
        calls = []
        def fetch(port, path, timeout):
            calls.append((port, path))
            return {"aircraft_count": 32} if path == "/api/stats" else {"tracks": []}
        times = iter((0., 0., .2, .3, 1., 10., 10.2, 14.0))
        rows = list(app.collect(2, 10, 5555, True, 2, fetch, lambda: next(times), lambda _: None))
        self.assertEqual([p["aircraft_count"] for p in rows], [32, None])
        self.assertEqual(calls, [(5555, "/api/radar/tracks"), (5555, "/api/stats")] * 2)

    def test_offline_cli(self):
        with tempfile.TemporaryDirectory() as d:
            cohort, rows = Path(d, "cohort"), Path(d, "polls")
            cohort.write_text("[10]")
            rows.write_text("\n".join(json.dumps(poll(t, state(10, "holdover", t))) for t in (5, 10)))
            out = io.StringIO()
            with patch.object(app, "loopback_json", side_effect=AssertionError), contextlib.redirect_stdout(out):
                self.assertEqual(app.main(["--cohort", str(cohort), "--input", str(rows)]), 0)
            self.assertEqual(json.loads(out.getvalue())["all"]["track_seconds"]["holdover"], 5)

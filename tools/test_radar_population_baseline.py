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
        self.assertEqual(r.result()["recovery"], dict(
            eligible_track_seconds=20, unknown_track_seconds=45, eligible_fraction=20/65,
            observed_losses=3, completed=0, censored_at_gap_or_change=2, censored_at_end=1,
            median_completed_sampled_s=None))

    def test_unsynchronised_legacy_and_expiring_sample(self):
        r = app.Baseline([3], 20, 15)
        r.add(poll(0, state(3, "absent", 400, 12, gen=None)))
        r.add(poll(10, state(3, "usable", 412, gen=None)))
        r.add(poll(15, state(3, "holdover", 417, gen=None)))
        self.assertEqual(r.result()["all"]["track_seconds"], dict(unusable=3, unknown=7, usable=5, holdover=0))
        self.assertEqual(r.result()["recovery"]["observed_losses"], 0)

    def test_missing_origin_is_explicitly_unknown_for_recovery(self):
        r = app.Baseline([1], 20, 15)
        for t, status in [(0, "usable"), (5, "holdover"), (10, "usable")]:
            r.add(poll(t, state(1, status, 10 + t, gen=None)))
        result = r.result()
        self.assertEqual(result["all"]["observed_fraction"], 1)
        self.assertEqual(result["all"]["track_seconds"]["holdover"], 5)
        self.assertEqual(result["recovery"]["observed_losses"], 0)
        self.assertEqual(result["recovery"]["completed"], 0)
        self.assertEqual(result["recovery"]["eligible_fraction"], 0)
        self.assertEqual(result["recovery"]["unknown_track_seconds"], 10)

    def test_frozen_rows_expire_and_new_timestamp_restores_coverage(self):
        r = app.Baseline([1], 20, 15)
        for elapsed in range(0, 125, 5):
            r.add(poll(elapsed, state(1, "usable", 8000)))
        self.assertEqual(r.result()["all"]["track_seconds"]["usable"], 10)
        self.assertEqual(r.result()["all"]["track_seconds"]["unknown"], 110)
        r.add(poll(125, state(1, "usable", 8125)))
        r.add(poll(130, state(1, "usable", 8125, age=5)))
        self.assertEqual(r.result()["all"]["track_seconds"]["usable"], 15)
        self.assertEqual(r.result()["recovery"]["eligible_track_seconds"], 15)

    def test_initially_stale_timestamp_cannot_become_fresh_from_a_reset_age(self):
        r = app.Baseline([1], 20, 15)
        r.add(poll(0, state(1, "usable", 8000, age=20)))
        for elapsed in (5, 10):
            r.add(poll(elapsed, state(1, "usable", 8000)))
        self.assertEqual(r.result()["all"]["track_seconds"]["unknown"], 10)
        r.add(poll(15, state(1, "usable", 8100)))
        r.add(poll(20, state(1, "usable", 8100, age=5)))
        self.assertEqual(r.result()["all"]["track_seconds"]["usable"], 5)

    def test_older_reported_age_tightens_expiry_and_a_missing_poll_does_not_reset_it(self):
        r = app.Baseline([1], 20, 15)
        r.add(poll(0, state(1, "usable", 8000, age=2)))
        r.add(poll(3, state(1, "usable", 8000, age=12)))
        r.add(poll(5, state(1, "usable", 8000)))
        r.add(poll(7, state(1, "usable", 8000)))
        r.add({"elapsed_s": 8, "tracks_response": None})
        r.add(poll(10, state(1, "usable", 8000)))
        r.add(poll(12, state(1, "usable", 8000)))
        # A new known origin has its own timestamp identity.
        r.add(poll(14, state(1, "usable", 8000, gen="9")))
        r.add(poll(16, state(1, "usable", 8000, gen="9")))
        self.assertEqual(r.result()["all"]["track_seconds"]["usable"], 7)
        self.assertEqual(r.result()["all"]["track_seconds"]["unknown"], 9)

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

    def test_older_cached_sample_cannot_renew_newer_timestamp(self):
        r = app.Baseline([1], 20, 15)
        for elapsed, ts in enumerate((8000, 8005, 8000, 8005, 8000, 8005, 8005)):
            r.add(poll(elapsed * 5, state(1, "usable", ts)))
        self.assertEqual(r.result()["all"]["track_seconds"]["usable"], 5)
        self.assertEqual(r.result()["all"]["track_seconds"]["unknown"], 25)

    def test_missing_origin_cannot_reset_known_timestamp_age(self):
        r = app.Baseline([1], 20, 15)
        r.add(poll(0, state(1, "usable", 8000, age=10)))
        r.add(poll(5, state(1, "usable", 8000, gen=None)))
        r.add(poll(10, state(1, "usable", 8000)))
        r.add(poll(15, state(1, "usable", 8000)))
        self.assertEqual(r.result()["all"]["track_seconds"]["unknown"], 15)

    def test_collector_only_opt_in_loopback_gets(self):
        calls = []
        def fetch(port, path, timeout):
            calls.append((port, path))
            return {"aircraft_count": 32} if path == "/api/stats" else {"tracks": []}
        times = iter((0., 0., .2, .3, 1., 10., 10.2, 14.0))
        rows = list(app.collect(2, 10, 5555, True, 2, fetch, lambda: next(times), lambda _: None))
        self.assertEqual([p["aircraft_count"] for p in rows], [32, None])
        self.assertEqual(calls, [(5555, "/api/radar/tracks"), (5555, "/api/stats")] * 2)

    def test_live_cli_requires_headroom_between_interval_and_gap(self):
        with tempfile.TemporaryDirectory() as d:
            cohort = Path(d, "cohort")
            cohort.write_text("[1]")
            args = ["--cohort", str(cohort), "--loopback-port", "5555"]
            for interval in ("20", "30"):
                with self.subTest(interval=interval), patch.object(app, "collect", side_effect=AssertionError):
                    err = io.StringIO()
                    with contextlib.redirect_stderr(err):
                        result = app.main(args + ["--interval", interval])
                    self.assertEqual(result, 2)
                    self.assertIn("--interval must be less than --max-gap", err.getvalue())
            out = io.StringIO()
            rows = [poll(t, state(1, "usable", t)) for t in (0, 30)]
            with patch.object(app, "collect", return_value=rows) as collect, contextlib.redirect_stdout(out):
                code = app.main(args + ["--interval", "30", "--max-gap", "40", "--max-sync-age", "35"])
            self.assertEqual(code, 0)
            collect.assert_called_once()
            self.assertEqual(json.loads(out.getvalue())["all"]["track_seconds"]["usable"], 30)

    def test_offline_cli(self):
        with tempfile.TemporaryDirectory() as d:
            cohort, rows = Path(d, "cohort"), Path(d, "polls")
            cohort.write_text("[10]")
            rows.write_text("\n".join(json.dumps(poll(t, state(10, "holdover", t))) for t in (5, 10)))
            out = io.StringIO()
            with patch.object(app, "loopback_json", side_effect=AssertionError), contextlib.redirect_stdout(out):
                self.assertEqual(app.main(["--cohort", str(cohort), "--input", str(rows)]), 0)
            self.assertEqual(json.loads(out.getvalue())["all"]["track_seconds"]["holdover"], 5)


class GenerationReplayTests(unittest.TestCase):
    def test_returning_generation_retains_age_bound(self):
        baseline = app.Baseline([1], 10, 15)
        for t, gen, ts in [(0, "8", 100), (10, "9", 200), (20, "8", 100), (30, "8", 100)]:
            baseline.add(poll(t, state(1, "usable", ts, gen=gen)))
        result = baseline.result()
        self.assertEqual(result["all"]["track_seconds"]["unknown"], 30)
        self.assertEqual(result["recovery"]["eligible_track_seconds"], 0)

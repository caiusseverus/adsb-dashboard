"""Small deterministic contracts for configured replay output comparison."""
import asyncio
from collections import Counter
import hashlib
import json
from io import BytesIO, StringIO
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Lock
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from configured_radar_replay import (
    ConfiguredSolver, SnapshotTimeout, claim_arm_environment, cli, compare_pair, compare_tracks, existing_sender_stream,
    filter_tracks, fresh_arm_environment, require_running_connection, snapshot_is_fresh,
    suite, timestamp_paced_chunks,
)
from paired_beast_replay import loss_free_equal, observe_radar_batch
from radar_replay_metrics import (
    WIRE_KINDS, ReplayPayloadCounts, worker_work, arm_order, compare_host_profiles, compare_settings, effective_settings, perf_summary, process_metrics, wire_observation,
)


def track(iid=1, lon=179.99, period=4):
    return {
        "iid": iid, "number": 1, "lat": 52.0123456789, "lon": lon, "period_s": period,
        "confirmed": True, "fits": 3, "spread_km": 0.3, "median_loss_s": .005,
        "recent_fits": json.dumps([[1000, period, 52.0123456789, lon, 2500, .005, .2, 2]]),
        "sync": {"present": True, "usable": True, "holdover": False, "period_s": period, "quality": .8, "sync_frames": 4,
                 "rejected_frames": 0, "jitter_deg": .3,
                 "ref_icao": "PRIVATE", "origin": {"lat": 52.0123456789, "lon": lon}},
    }


def arm_record(wire=None, *, go_cpu=None):
    host = {"arch": "arm64", "kernel": "test-kernel", "python": "3.12", "available_cpus": 4}
    return {
        "host_before": dict(host), "host_after": dict(host),
        "capture_sha256": "hash", "capture_bytes": 100, "frames_offered": 5,
        "malformed_bytes": 0, "mode_ac_skipped": 0, "directed_by_iid": {"1": 1},
        "directed_order_sha256": "wire", "aircraft_count": 1, "undirected_stage_entries": 0,
        "decode": {"accepted": 5, "rejected": 0, "accepted_by_df": {"11": 5}, "rejected_by_reason": {}},
        "frame_queue_drops": 0, "radar_queue_drops": 0,
        "solver": {
            "sender_digest": "wire", "tracks": [],
            "wire_observed": {**dict.fromkeys(WIRE_KINDS, 0), **(wire or {})},
            "effective_settings": {"sender_queue_capacity": 2, "radar_diagnostics": True},
            "go_outbound_message_counts": wire or {},
            "worker_full_snapshot": {"frames_emitted": 999},
            "client_stats": {k: 0 for k in ("radar_events_dropped_total", "radar_events_write_failed_total",
                                          "position_updates_dropped", "callback_errors", "radar_frames_received")},
            "resources": {"go_worker": {"cpu_s": go_cpu}},
        },
    }



class ReplaySemanticRegression(unittest.TestCase):
    def compared_arms(self, *, diagnostics=True):
        wire = {"FRAME_READY": 2, "RADAR_SYNC": 1, "SITE_FIT": 1} if diagnostics else {"RADAR_SYNC": 1}
        arms = [arm_record(wire), arm_record(wire)]
        for arm in arms:
            got = arm["solver"]
            got["effective_settings"].update(radar_diagnostics=diagnostics, frame_ready_enabled=diagnostics)
            got["tracks"] = filter_tracks([track()])
            got["client_stats"]["radar_events_sent_total"] = 10
            got["worker_full_snapshot"]["events_in"] = 10
            got["worker_work"] = {"version": 1, "ingress": 10, "accepted": 10, "clock_rejected": 0,
                                  "bursts": 4, "completed_lane_frames": 2}
            got["wire_payload_counts"] = {
                "burst_events": 4, "burst_replies": 7, "positioned_bursts": 4,
                "lane_assignments": 4, "frame_events": 2 if diagnostics else 0,
                "frame_observations": 5 if diagnostics else 0, "site_fit_events": int(diagnostics),
                "site_fit_evidence_bursts": 40 if diagnostics else 0, "sync_events": 1,
            }
        args = SimpleNamespace(require_wire_output=[], pair_site_km=3, pair_period_fraction=.01,
                               diagnostics="on" if diagnostics else "off")
        return args, arms

    def test_symmetric_worker_ingress_disagreement_is_not_certified(self):
        for expected, reported, sender in ((100, 10, 100), (10, 100, 10), (None, 10, 10),
                                          (10, 10, None), (10, 10, 11), (True, 1, True),
                                          (10.0, 10, 10), (10, True, 10)):
            with self.subTest(expected=expected, reported=reported, sender=sender):
                args, arms = self.compared_arms()
                for arm in arms:
                    solver = arm["solver"]
                    solver["worker_full_snapshot"]["events_in"] = expected
                    solver["client_stats"]["radar_events_sent_total"] = sender
                    solver["worker_work"].update(ingress=reported, accepted=reported)
                result = compare_pair(arms, args)["semantic_comparability"]
                self.assertFalse(result["comparable"])
                self.assertIn("before_worker_ingress_mismatch", result["reasons"])
                self.assertIn("after_worker_ingress_mismatch", result["reasons"])

    def test_loss_free_joint_gate_requires_both_ordinary_queues_lossless(self):
        basic = arm_record()
        self.assertTrue(loss_free_equal([basic, basic]))
        for name in ("frame_queue_drops", "radar_queue_drops"):
            with self.subTest(name=name):
                equal_loss = {**basic, name: 1}
                self.assertFalse(loss_free_equal([equal_loss, equal_loss]))

    def test_configured_observer_delegates_both_shapes_without_rewriting(self):
        for batch in ([(100., 8, 123, None)], [(100., 8, 123, None, {"ticks": 1200})]):
            forwarded = []
            directed = Counter()
            tagged = observe_radar_batch(batch, directed, hashlib.sha256(), forwarded.append)
            self.assertEqual(directed, {"8": 1})
            self.assertIs(forwarded[0], batch)
            self.assertEqual(tagged, len(batch[0]) - 4)
        self.assertEqual(observe_radar_batch(batch, Counter(), hashlib.sha256(), None), 1)
        with self.assertRaises(ValueError):
            observe_radar_batch([(100., 8, 123, None, {"ticks": 1199})],
                                Counter(), hashlib.sha256(), forwarded.append)
        self.assertEqual(len(forwarded), 1)

    def test_equal_serialization_does_not_hide_changed_or_missing_tracks(self):
        for mutate in (lambda b: b["tracks"].clear(), lambda b: b["tracks"][0].update(confirmed=False),
                       lambda b: b["tracks"][0]["sync"].update(usable=False),
                       lambda b: b["tracks"].append(dict(b["tracks"][0])),
                       lambda b: b["tracks"][0].update(median_loss_s=.009)):
            with self.subTest(mutate=mutate):
                args, arms = self.compared_arms()
                mutate(arms[1]["solver"])
                report = compare_pair(arms, args)
                self.assertTrue(report["same_observed_wire_counts"])
                self.assertFalse(report["same_selected_solver_output_work"])

    def test_equal_serialization_does_not_hide_payload_or_worker_mismatch(self):
        for key, field, value in (
                ("wire_payload_counts", "burst_events", 3),
                ("wire_payload_counts", "frame_observations", 7),
                ("worker_work", "completed_lane_frames", 3),
                ("worker_work", "bursts", 5),
                ("worker_work", "accepted", 9),
                ("worker_work", "completed_lane_frames", None)):
            with self.subTest(key=key, field=field):
                args, arms = self.compared_arms()
                arms[1]["solver"][key][field] = value
                report = compare_pair(arms, args)
                self.assertTrue(report["same_observed_wire_counts"])
                self.assertFalse(report["same_selected_solver_output_work"])

    def test_diagnostics_off_empty_solver_is_not_equal_work(self):
        args, arms = self.compared_arms(diagnostics=False)
        for arm in arms:
            got = arm["solver"]
            got["worker_work"]["completed_lane_frames"] = 0
            got["tracks"].clear()
        self.assertFalse(compare_pair(arms, args)["same_selected_solver_output_work"])

    def test_positive_measured_work_on_both_diagnostics_profiles(self):
        for diagnostics in (True, False):
            args, arms = self.compared_arms(diagnostics=diagnostics)
            arms[1]["solver"]["wire_payload_counts"]["sync_events"] = 3
            arms[1]["solver"]["wire_observed"]["RADAR_SYNC"] = 3
            report = compare_pair(arms, args)
            self.assertFalse(report["same_observed_wire_counts"])
            self.assertTrue(report["same_selected_solver_output_work"], report["semantic_comparability"])

    def test_equal_unknown_or_unsupported_work_fails_closed(self):
        for patch_data in ({"accepted": None}, {"version": 2}, {"version": True}, {"bursts": 0}):
            args, arms = self.compared_arms()
            for arm in arms:
                arm["solver"]["worker_work"].update(patch_data)
            self.assertFalse(compare_pair(arms, args)["same_selected_solver_output_work"])

    def test_completed_lanes_and_fit_work_need_profile_appropriate_observed_quality(self):
        for mutate, reason in (
            (lambda t: t.update(sync=None), "completed_lane_quality_unobserved"),
            (lambda t: t["sync"].update(quality=None), "completed_lane_quality_unobserved"),
            (lambda t: t.update(median_loss_s=None), "site_fit_quality_unobserved"),
        ):
            args, arms = self.compared_arms()
            for arm in arms:
                mutate(arm["solver"]["tracks"][0])
            report = compare_pair(arms, args)
            self.assertFalse(report["same_selected_solver_output_work"])
            self.assertIn(reason, report["semantic_comparability"]["reasons"])

    def test_unseeded_site_fit_without_lane_work_does_not_require_sync(self):
        args, arms = self.compared_arms(diagnostics=False)
        for arm in arms:
            got = arm["solver"]
            got["worker_work"]["completed_lane_frames"] = 0
            got["tracks"][0]["sync"] = None
            got["wire_payload_counts"].update(site_fit_events=1, site_fit_evidence_bursts=40)
        report = compare_pair(arms, args)
        self.assertTrue(report["same_selected_solver_output_work"], report["semantic_comparability"])
        self.assertEqual(report["semantic_comparability"]["selected_track_quality_evidence"]["completed_lane"]["state"],
                         "not_exercised")

    def test_snapshot_contract_ignores_legacy_frames_and_tracks_known_zero(self):
        self.assertIsNone(worker_work({"frames_emitted": 0})["completed_lane_frames"])
        self.assertEqual(worker_work({"replay_work": {"version": 1, "completed_lane_frames": 0}})["completed_lane_frames"], 0)
        self.assertIsNone(worker_work({"replay_work": {"version": 1, "completed_lane_frames": False}})["completed_lane_frames"])
        self.assertIsNone(worker_work({"replay_work": {"version": 2, "completed_lane_frames": 0}})["completed_lane_frames"])

    def test_wire_counts_observe_payload_not_batch_envelopes_or_coordinates(self):
        labels = {10: "BURST_FIRED", 18: "BURST_FIRED_BATCH", 11: "FRAME_READY", 19: "SITE_FIT"}
        singles, batches, different = (ReplayPayloadCounts(labels) for _ in range(3))
        messages = [
            {"t": 10, "n": 3, "la": 52.0123456789, "lo": 179.99, "ln": [{"ri": 111}], "c": 123456789},
            {"t": 10, "n": 4},
        ]
        for d in messages:
            singles.add(d)
        batches.add({"t": 18, "n": 2, "e": messages})
        different.add({"t": 18, "n": 1, "e": messages[:1]})
        self.assertEqual(singles.snapshot(), batches.snapshot())
        self.assertEqual(batches.snapshot()["burst_events"], 2)
        self.assertEqual(batches.snapshot()["burst_replies"], 7)
        self.assertEqual(batches.snapshot()["positioned_bursts"], 1)
        self.assertEqual(batches.snapshot()["lane_assignments"], 1)
        self.assertEqual(different.snapshot()["burst_events"], 1)
        batches.add({"t": 18, "n": 3, "e": messages})
        self.assertIsNone(batches.snapshot()["burst_events"])
        singles.add({"t": 11, "obs": [{"c": 123456789}, {"c": 123456789}]})
        singles.add({"t": 19, "n": 120, "la": 52.0123456789})
        self.assertEqual(singles.snapshot()["frame_observations"], 2)
        self.assertEqual(singles.snapshot()["site_fit_evidence_bursts"], 120)
        self.assertIsNone(singles.snapshot()["sync_events"])
        self.assertNotIn("123456789", json.dumps(singles.snapshot()))
        self.assertNotIn("52.0123456789", json.dumps(singles.snapshot()))

    def test_cli_strict_prints_descriptive_report_but_exits_nonzero(self):
        output, error = StringIO(), StringIO()
        args = ["replay", "--before", "/a", "--after", "/b", "--capture", "/private/capture",
                "--receiver-file", "/private/receiver", "--mode", "python",
                "--pair-period-fraction", ".01", "--pair-site-km", "12"]
        with (patch("sys.argv", args + ["--require-semantic-parity"]),
              patch("configured_radar_replay.suite", return_value={"semantic_comparability_all_pairs": False}),
              redirect_stderr(error), redirect_stdout(output), self.assertRaises(SystemExit) as exc):
            cli()
        self.assertEqual(exc.exception.code, 2)
        self.assertFalse(json.loads(output.getvalue())["semantic_comparability_all_pairs"])

        with (patch("sys.argv", args),
              patch("configured_radar_replay.suite", return_value={"semantic_comparability_all_pairs": False}),
              redirect_stdout(StringIO())):
            cli()
        with (patch("sys.argv", args + ["--require-semantic-parity"]),
              patch("configured_radar_replay.suite", return_value={"semantic_comparability_all_pairs": True}),
              redirect_stdout(StringIO())):
            cli()


class MetricsTests(unittest.TestCase):
    def test_worker_proc_fields_and_absence(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            self.assertEqual(process_metrics(44, root, clock_ticks=100),
                             {"cpu_s": None, "rss_bytes": None, "peak_rss_bytes": None})
            proc = root / "44"
            proc.mkdir()
            (proc / "stat").write_text("44 (name with parenthesis )) R " + "0 " * 10 + "120 30 0 0")
            (proc / "status").write_text("VmRSS: 4 kB\nVmHWM: 6 kB\n")
            self.assertEqual(process_metrics(44, root, clock_ticks=100),
                             {"cpu_s": 1.5, "rss_bytes": 4096, "peak_rss_bytes": 6144})

    def test_statistics_keep_missing_separate_from_observed_zero(self):
        rows = [{"side": "before", **arm_record(go_cpu=v)} for v in (1.0, None, 3.0)]
        rows += [{"side": "after", **arm_record(go_cpu=0.0)}]
        data = perf_summary(rows)
        self.assertEqual(data["before"]["go_worker_cpu_s"],
                         {"observed": 2, "expected": 3, "median": 2.0, "min": 1.0, "max": 3.0})
        self.assertEqual(data["after"]["go_worker_cpu_s"]["median"], 0.0)
        self.assertIsNone(data["after"]["go_worker_peak_rss_bytes"]["median"])

    def test_zero_output_or_legacy_worker_counter_never_certifies_solver_work(self):
        args = SimpleNamespace(require_wire_output=["SITE_FIT"], pair_site_km=12, pair_period_fraction=.01)
        comparison = compare_pair([arm_record(), arm_record()], args)
        self.assertEqual(comparison["wire_exercise"]["SITE_FIT"]["exercise"], "not_exercised")
        self.assertEqual(comparison["missing_required_wire_outputs"], ["SITE_FIT"])
        self.assertFalse(comparison["same_selected_solver_output_work"])
        self.assertTrue(comparison["directed_transport_equal"])
        self.assertEqual(wire_observation({"RADAR_SYNC": 0}, {"RADAR_SYNC": 3})["RADAR_SYNC"]["exercise"], "candidate_only")
        both = compare_pair([arm_record({"SITE_FIT": 3}), arm_record({"SITE_FIT": 3})], args)
        self.assertEqual(both["missing_required_wire_outputs"], [])
        self.assertFalse(both["same_selected_solver_output_work"])
        self.assertIn("unsupported_worker_work_schema", both["semantic_comparability"]["reasons"])

    def test_unknown_wire_and_effective_defaults_are_not_zero_or_equal(self):
        args = SimpleNamespace(require_wire_output=["SITE_FIT"], pair_site_km=12, pair_period_fraction=.01)
        unknown = compare_pair([arm_record({"SITE_FIT": None}), arm_record({"SITE_FIT": 0})], args)
        self.assertEqual(unknown["wire_exercise"]["SITE_FIT"],
                         {"before": None, "after": 0, "exercise": "unknown"})
        self.assertEqual(unknown["missing_required_wire_outputs"], ["SITE_FIT"])
        self.assertFalse(unknown["same_selected_solver_output_work"])
        same = effective_settings(SimpleNamespace(
            config=SimpleNamespace(RECEIVER_LAT=10.123456789, RECEIVER_LON=-2,
                                   INGEST_MODE="beast", MAX_RANGE_NM=300),
        ), SimpleNamespace(_frame_ready_output_enabled=True))
        changed = {**same, "max_range_nm": 200}
        diff = compare_settings(same, changed)
        self.assertIn("radar_stage_batch", diff["unknown"])
        self.assertEqual(diff["differing"], ["max_range_nm"])
        self.assertFalse(diff["all_known_and_equal"])
        self.assertNotIn("10.123456789", json.dumps(same))

    def test_equal_positive_wire_counts_do_not_certify_different_or_unknown_settings(self):
        args = SimpleNamespace(require_wire_output=["FRAME_READY"], pair_site_km=12, pair_period_fraction=.01)
        for modified in ({"radar_diagnostics": False}, {"sender_queue_capacity": None}):
            before = arm_record({"FRAME_READY": 4})
            after = arm_record({"FRAME_READY": 4})
            after["solver"]["effective_settings"].update(modified)
            pair = compare_pair((before, after), args)
            self.assertTrue(pair["same_observed_wire_counts"])
            self.assertFalse(pair["effective_settings_comparison"]["all_known_and_equal"])
            self.assertFalse(pair["same_selected_solver_output_work"])
            self.assertEqual(pair["missing_required_wire_outputs"], [])

    def test_equal_positive_wire_counts_do_not_certify_different_or_unknown_kernel(self):
        args = SimpleNamespace(require_wire_output=["SITE_FIT"], pair_site_km=12, pair_period_fraction=.01)
        for value in ("different-kernel", None):
            before = arm_record({"SITE_FIT": 2})
            after = arm_record({"SITE_FIT": 2})
            after["host_after"]["kernel"] = value
            pair = compare_pair((before, after), args)
            self.assertTrue(pair["same_observed_wire_counts"])
            self.assertFalse(pair["host_comparison"]["compatible_known_runtime"])
            self.assertFalse(pair["same_selected_solver_output_work"])
        self.assertIn("governors", compare_host_profiles({"kernel": "known"})["unknown"])

    def test_alternating_configured_pairs_keep_one_private_seed_and_gate_all_runs(self):
        self.assertEqual([arm_order(n) for n in (1, 2, 3)],
                         [("before", "after"), ("after", "before"), ("before", "after")])
        with TemporaryDirectory() as temp:
            root = Path(temp)
            receiver = root / "receiver.json"
            receiver.write_text('{"lat": 52.0123456789, "lon": -179.99}')
            seed_file = root / "seed.json"
            seed_file.write_text("PRIVATE")
            args = SimpleNamespace(
                before=root / "before", after=root / "after", receiver_file=receiver, mode="python",
                rate=1, chunk=1, batch=1, settle=1, pair_period_fraction=.01, pair_site_km=12,
                capacity=1, radar_capacity=1, timeout=1, drain_timeout=1, final_snapshot_timeout=2,
                pacing="receiver-tick", group_ms=10, runs=2, diagnostics="off", require_wire_output=["SITE_FIT"],
                seed_tracks=seed_file, native_library=None,
            )
            calls = []

            def mock_build(command, **kwargs):
                self.assertEqual(kwargs["stdout"], kwargs["stderr"])
                self.assertEqual(kwargs["stderr"], -3)  # subprocess.DEVNULL
                self.assertEqual(kwargs["env"]["GOTOOLCHAIN"], "local")
                self.assertEqual(kwargs["env"]["GOPROXY"], "off")
                self.assertIn("-mod=readonly", command)
                Path(command[-2]).write_bytes(b"worker")

            def mock_arm(_args, _path, _temp, checkout, _worker, _lat, _lon, frozen_seed):
                self.assertEqual(frozen_seed.read_text(), "PRIVATE")
                seed_file.write_text("changed after freeze")
                calls.append(checkout.name)
                return arm_record({"SITE_FIT": 1} if len(calls) < 4 else {})

            def fake_identity(checkout):
                return {"tree": checkout.name, "commit": checkout.name, "native_source_tree": "native"}

            with (patch("configured_radar_replay.socket.socket"),
                  patch("configured_radar_replay.ingestion.identify", side_effect=fake_identity),
                  patch("configured_radar_replay.ingestion.git", return_value="harness"),
                  patch("configured_radar_replay.subprocess.check_output", return_value="go version"),
                  patch("configured_radar_replay.subprocess.run", side_effect=mock_build),
                  patch("configured_radar_replay.configured_arm_process", side_effect=mock_arm)):
                report = suite(args)
            self.assertEqual(calls, ["before", "after", "after", "before"])
            self.assertEqual(report["missing_required_wire_outputs"], ["SITE_FIT"])
            self.assertFalse(report["diagnostic_radar_frames_enabled"])
            self.assertFalse(report["performance"]["same_selected_solver_output_work_all_pairs"])
            self.assertNotIn("52.0123456789", json.dumps(report))
            self.assertNotIn("PRIVATE", json.dumps(report))
            self.assertNotIn("tracks", report["runs"][0]["solver"])


class ConfiguredReplayTests(unittest.TestCase):
    def test_pairs_at_dateline_and_keeps_fit_evidence_without_coordinates(self):
        a = filter_tracks([track()])
        b = filter_tracks([track(lon=-179.99, period=4.002)])
        data = compare_tracks(a, b, .01, 3)
        match, = data["matched"]
        self.assertLess(match["site_separation_km"], 2)
        self.assertEqual(match["before"]["retained_fits"][0]["loss_s"], .005)
        self.assertEqual(match["after"]["sync"]["period_s"], 4.002)
        emitted = json.dumps(data)
        self.assertNotIn("52.0123456789", emitted)
        self.assertNotIn("179.99", emitted)
        self.assertNotIn("PRIVATE", emitted)
        self.assertNotIn("origin", emitted)

    def test_candidate_ties_are_reported_not_guessed(self):
        a = filter_tracks([track()])
        b = filter_tracks([track(lon=-179.99), track(lon=179.98)])
        data = compare_tracks(a, b, .01, 3)
        self.assertEqual(data["matched"], [])
        self.assertEqual(data["before_unresolved_ambiguity"], 1)
        self.assertEqual(data["after_unresolved_ambiguity"], 2)

    def test_different_code_and_different_period_are_not_matched(self):
        a = filter_tracks([track()])
        b = filter_tracks([track(iid=2), track(period=5)])
        data = compare_tracks(a, b, .01, 3)
        self.assertEqual(data["matched"], [])
        self.assertEqual(data["before_unresolved_ambiguity"], 0)
        self.assertEqual(len(data["after_unmatched"]), 2)

    def test_no_unix_permission_never_falls_back_or_claims_a_solver_run(self):
        with patch("configured_radar_replay.socket.socket", side_effect=PermissionError("denied")):
            with self.assertRaises(PermissionError):
                suite(None)

    def test_diagnostic_off_rejects_frame_requirement_before_any_work(self):
        stream = StringIO()
        args = ["replay", "--diagnostics", "off", "--require-wire-output", "FRAME_READY"]
        with patch("sys.argv", args), redirect_stderr(stream), self.assertRaises(SystemExit) as exc:
            cli()
        self.assertEqual(exc.exception.code, 2)
        self.assertIn("FRAME_READY requires --diagnostics on", stream.getvalue())

    def test_cli_invalid_input_error_does_not_print_private_path(self):
        error, output = StringIO(), StringIO()
        args = ["replay", "--before", "/a", "--after", "/b", "--capture", "/private/capture",
                "--receiver-file", "/private/receiver", "--mode", "python",
                "--pair-period-fraction", ".01", "--pair-site-km", "12"]
        for failure in (ValueError("/private/receiver"), PermissionError("/private/receiver")):
            with (patch("sys.argv", args), patch("configured_radar_replay.suite", side_effect=failure),
                  redirect_stderr(error), redirect_stdout(output), self.assertRaises(SystemExit) as exc):
                cli()
            self.assertEqual(exc.exception.code, 2)
        self.assertIn("local setup", error.getvalue())
        self.assertNotIn("/private", error.getvalue())
        self.assertNotIn("Unix-socket", error.getvalue())
        self.assertFalse(output.getvalue())

    def test_fresh_snapshot_waits_for_exact_id_and_retries_the_cached_response(self):
        async def scenario():
            solver = ConfiguredSolver(SimpleNamespace(drain_timeout=.01, final_snapshot_timeout=2))
            owner = asyncio.create_task(solver.fresh_full_snapshot())
            async def receive_command():
                while solver.snapshot_mailbox.empty():
                    await asyncio.sleep(.01)
                return solver.snapshot_mailbox.get_nowait()
            cached = await receive_command()
            solver.full_by_request[88] = {"snapshot_scope": "all", "snapshot_cache_hit": False,
                                          "snapshot_stale": False, "snapshot_generated_at": 12}
            cached.set_result((90, 10))
            solver.full_by_request[90] = {"snapshot_scope": "all", "snapshot_cache_hit": True,
                                          "snapshot_stale": False, "snapshot_generated_at": 11}
            retry = await receive_command()
            retry.set_result((91, 12))
            solver.full_by_request[91] = {"snapshot_scope": "all", "snapshot_cache_hit": False,
                                          "snapshot_stale": False, "snapshot_generated_at": 13}
            row, req_id = await owner
            self.assertEqual(req_id, 91)
            self.assertEqual(row["snapshot_generated_at"], 13)
        asyncio.run(scenario())

    def test_cached_only_responses_report_the_exact_timeout_stage(self):
        async def scenario():
            solver = ConfiguredSolver(SimpleNamespace(drain_timeout=.001, final_snapshot_timeout=.5))
            owner = asyncio.create_task(solver.fresh_full_snapshot())
            req_id = 1
            while not owner.done():
                if not solver.snapshot_mailbox.empty():
                    request = solver.snapshot_mailbox.get_nowait()
                    solver.full_by_request[req_id] = {"snapshot_scope": "all", "snapshot_cache_hit": True,
                                                     "snapshot_stale": False, "snapshot_generated_at": 11}
                    request.set_result((req_id, 10))
                    req_id += 1
                await asyncio.sleep(.005)
            with self.assertRaises(SnapshotTimeout) as caught:
                await owner
            self.assertEqual(caught.exception.stage, "final_uncached")
            self.assertGreater(req_id, 2)
        asyncio.run(scenario())

    def test_freshness_requires_worker_flags_and_generation_after_request(self):
        row = {"snapshot_scope": "all", "snapshot_cache_hit": False,
               "snapshot_stale": False, "snapshot_generated_at": 11}
        self.assertTrue(snapshot_is_fresh(row, 10))
        self.assertFalse(snapshot_is_fresh(row, 12))
        self.assertFalse(snapshot_is_fresh({**row, "snapshot_stale": True}, 10))
        self.assertFalse(snapshot_is_fresh({**row, "snapshot_cache_hit": True}, 10))
        self.assertFalse(snapshot_is_fresh({**row, "snapshot_scope": "status"}, 10))

    def test_receiver_tick_groups_preserve_escapes_order_wrap_and_reserved_timestamps(self):
        def frame(tick):
            return b"\x1a2" + (tick.to_bytes(6, "big") + b"\x1a" + b"\x01" * 7).replace(b"\x1a", b"\x1a\x1a")
        modulus = 1 << 48
        mlat = int.from_bytes(b"\xff\x00MLAT", "big")
        first = frame(modulus - 60000) + frame(0) + frame(mlat)
        second = frame(60000) + frame(59999)
        data = first + second
        self.assertEqual(list(timestamp_paced_chunks(BytesIO(data), 4096, 10)), [(first, 0), (second, .01)])
        tiny = list(timestamp_paced_chunks(BytesIO(data), 1, 10))
        self.assertEqual(b"".join(chunk for chunk, _ in tiny), data)

    def test_receiver_tick_groups_reject_incomplete_or_unsupported_framing(self):
        for data in (b"\x00!", b"\x1a4", b"\x1a2", b"\x1a2\x1a3"):
            with self.assertRaises(ValueError):
                list(timestamp_paced_chunks(BytesIO(data), 4096, 10))

    def test_arm_claim_requires_owned_marker_paths_and_is_one_shot(self):
        with self.assertRaises(ValueError):
            claim_arm_environment({"RADAR_CORE_SOCKET": "/existing-service.sock"})
        with TemporaryDirectory(prefix="a01-arm-") as tmp:
            root = Path(tmp).resolve()
            env = fresh_arm_environment(root)
            with self.assertRaises(ValueError):
                claim_arm_environment({**env, "RADAR_CORE_SOCKET": "/existing-service.sock"})
            self.assertEqual(claim_arm_environment(env), root)
            with self.assertRaises(FileExistsError):
                claim_arm_environment(env)

    def test_arm_refuses_existing_paths_including_dangling_symlinks(self):
        for name in ("RADAR_CORE_SOCKET", "DB_PATH"):
            with TemporaryDirectory(prefix="a01-arm-") as tmp:
                env = fresh_arm_environment(Path(tmp).resolve())
                # Path.exists() returns false here. The check must use lexists.
                Path(env[name]).symlink_to(Path(tmp) / "absent")
                with self.assertRaises(ValueError):
                    claim_arm_environment(env)

    def test_snapshot_sender_reuses_the_open_generation_and_never_reconnects(self):
        connected = Event()
        connected.set()
        stream = object()
        client = SimpleNamespace(_conn_lock=Lock(), _connected=connected, _conn_generation=1, _wfile=stream)
        self.assertEqual(existing_sender_stream(client), (1, stream))
        worker = SimpleNamespace(poll=lambda: None)
        require_running_connection({"connected": True, "connection_generation": 1}, worker)
        connected.clear()
        with self.assertRaises(RuntimeError):
            existing_sender_stream(client)
        with self.assertRaises(RuntimeError):
            require_running_connection({"connected": False, "connection_generation": 1}, worker)
        with self.assertRaises(RuntimeError):
            require_running_connection({"connected": True, "connection_generation": 1}, SimpleNamespace(poll=lambda: 1))

    def test_memory_ids_preserve_existing_identity_without_database_writes(self):
        solver = ConfiguredSolver(None)
        solver.next_id = 7
        self.assertEqual(solver.assign_ids([{"id": None}, {"id": 7}, {"id": None}], []), [8, 7, 9])
        self.assertEqual(solver.next_id, 9)


if __name__ == "__main__":
    unittest.main()

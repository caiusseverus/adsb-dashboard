"""Run the same offline scorer entry point documented for operators."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


DIR = Path(__file__).resolve().parent
FIXTURES = DIR / "fixtures" / "aircraft_localisation_eval"
CLI = DIR.parent / "aircraft_localisation_eval.py"
FILES = ("manifest", "candidate", "truth")


def load():
    return {key: json.loads((FIXTURES / f"{key}.json").read_bytes()) for key in FILES}


def command(folder):
    return subprocess.run(
        [sys.executable, CLI, *[arg for key in FILES for arg in (f"--{key}", folder / f"{key}.json")]],
        capture_output=True, text=True, check=False, timeout=10,
    )


def custom(docs, *, retain_fingerprint=False):
    with TemporaryDirectory() as directory:
        d = Path(directory)
        docs = deepcopy(docs)
        raw = (json.dumps(docs["manifest"]) + "\n").encode()
        (d / "manifest.json").write_bytes(raw)
        for key in ("candidate", "truth"):
            if not retain_fingerprint:
                docs[key]["manifest_sha256"] = sha256(raw).hexdigest()
            (d / f"{key}.json").write_text(json.dumps(docs[key]), encoding="utf-8")
        return command(d)


class AircraftOfflineCLI(unittest.TestCase):
    def ok(self, run):
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertEqual(run.stderr, "")
        return json.loads(run.stdout)

    def invalid(self, run, fragment):
        self.assertEqual(run.returncode, 2)
        self.assertEqual(run.stdout, "")
        self.assertIn(fragment, run.stderr)
        self.assertNotIn("toy-", run.stderr)

    def test_frozen_fixture_denominators_and_early_results(self):
        run = command(FIXTURES)
        report = self.ok(run)
        pop = report["opportunities"]
        self.assertEqual((pop["total"], pop["fixes"], pop["explicit_no_fix"], pop["missing_candidate_rows"]),
                         (8, 4, 3, 1))
        self.assertEqual(pop["fix_fraction"], 0.5)
        self.assertEqual(pop["truth_available"], 5)
        self.assertEqual(pop["truth_available_without_fix"], 2)
        self.assertEqual(pop["fix_truth_unavailable_by_reason"], {"no_exact_sample": 1})
        self.assertEqual(pop["truth_unavailable_by_reason"], {
            "missing_truth_row": 1, "no_exact_sample": 1, "position_unusable": 1,
        })
        self.assertEqual(pop["no_fix_by_reason"], {
            "missing_candidate_row": 1, "no_burst": 1, "no_independent_attribution": 1, "unsafe_sync": 1,
        })
        stats = report["fix_cohorts"]
        self.assertEqual((stats["all_fixes"]["encounters_with_fix"],
                          stats["all_fixes"]["encounters_without_fix_in_window"]), (2, 2))
        self.assertEqual(stats["all_fixes"]["elapsed_to_first_available_fix_s"],
                         {"n": 2, "median": 2.125, "p90": 3.2})
        self.assertEqual((stats["two_site_tentative"]["fixes"], stats["two_site_tentative"]["truth_matched"]),
                         (2, 2))
        self.assertEqual(stats["three_plus_sites"]["elapsed_to_first_available_fix_s"],
                         {"n": 2, "median": 5.01, "p90": 7.01})
        self.assertEqual((stats["three_plus_sites"]["fixes"], stats["three_plus_sites"]["truth_matched"]),
                         (2, 1))
        self.assertNotIn("toy-", run.stdout)
        self.assertNotIn("179.999", run.stdout)
        self.assertEqual(report["mask_assurance"], "declared_withheld_not_verified_by_scorer")

    def test_dateline_sign_and_north_error(self):
        report = self.ok(command(FIXTURES))["fix_cohorts"]
        two = report["two_site_tentative"]["accuracy"]
        three = report["three_plus_sites"]["accuracy"]
        # Independent reference: equatorial arc of 0.002 deg and meridional
        # arc of 0.001 deg, in opposite east directions for the two-site fixes.
        self.assertAlmostEqual(two["horizontal_error_m"]["median"], 222.39016, places=4)
        self.assertAlmostEqual(two["median_estimate_east_of_truth_m"], 0.0, places=6)
        self.assertAlmostEqual(two["median_estimate_north_of_truth_m"], 0.0, places=6)
        self.assertAlmostEqual(three["median_estimate_north_of_truth_m"], 111.19508, places=4)
        self.assertAlmostEqual(three["median_estimate_east_of_truth_m"], 0.0, places=6)

    def test_target_truth_perturbation_changes_scores_not_candidate_coverage(self):
        baseline = self.ok(command(FIXTURES))
        doc = load()
        doc["truth"]["rows"][1]["lat"] = 45.0
        out = self.ok(custom(doc))
        self.assertEqual(out["opportunities"], baseline["opportunities"])
        for group, values in baseline["fix_cohorts"].items():
            for key in values.keys() - {"accuracy"}:
                self.assertEqual(values[key], out["fix_cohorts"][group][key])
        self.assertNotEqual(out["fix_cohorts"]["all_fixes"]["accuracy"],
                            baseline["fix_cohorts"]["all_fixes"]["accuracy"])

    def test_truth_unavailable_does_not_hide_fixes_or_claim_zero_error(self):
        doc = load()
        doc["truth"]["rows"] = []
        out = self.ok(custom(doc))
        self.assertEqual(out["opportunities"]["fixes"], 4)
        self.assertEqual(out["opportunities"]["truth_available"], 0)
        self.assertEqual(out["opportunities"]["truth_unavailable_by_reason"], {"missing_truth_row": 8})
        self.assertEqual(out["fix_cohorts"]["all_fixes"]["accuracy"]["horizontal_error_m"],
                         {"n": 0, "median": None, "p90": None})

    def test_empty_population_is_not_full_coverage(self):
        doc = load()
        doc["manifest"]["opportunities"] = []
        doc["candidate"]["rows"] = []
        doc["truth"]["rows"] = []
        out = self.ok(custom(doc))
        self.assertIsNone(out["opportunities"]["fix_fraction"])
        self.assertEqual(out["fix_cohorts"]["all_fixes"]["encounters_without_fix_in_window"], 4)

    def test_manifest_must_be_frozen_and_byte_equal(self):
        docs = load()
        docs["manifest"]["encounters"][0]["start_us"] = 100
        self.invalid(custom(docs, retain_fingerprint=True), "different frozen manifest")

    def test_declared_truth_is_not_allowed_to_be_training_or_mlat(self):
        doc = load()
        doc["candidate"]["target_positions"] = "retained"
        self.invalid(custom(doc), "must declare target positions withheld")
        doc = load()
        doc["truth"]["source"] = "mlat_consensus"
        self.invalid(custom(doc), "unsupported truth source")
        doc["truth"]["source"] = "cooperative_adsb"
        doc["manifest"]["scope"] = "consented_civilian"
        self.ok(custom(doc))

    def test_related_sites_are_not_independent_radars(self):
        doc = load()
        doc["candidate"]["rows"][1]["physical_sites"][1] = doc["candidate"]["rows"][1]["physical_sites"][0]
        self.invalid(custom(doc), "two distinct physical sites")

    def test_no_guess_on_truth_time_epoch_or_missing_rows(self):
        doc = load()
        doc["truth"]["rows"][1]["at_us"] += 1
        self.invalid(custom(doc), "does not match opportunity time exactly")
        doc = load()
        doc["truth"]["clock"]["epoch"] += 1
        self.invalid(custom(doc), "different receiver clock generation")
        doc = load()
        doc["truth"]["rows"].append(doc["truth"]["rows"][1])
        self.invalid(custom(doc), "unknown or duplicate opportunity")

    def test_fix_timing_cannot_be_negative_or_past_encounter_end(self):
        for bad in (2_999_999, 8_000_001):
            with self.subTest(value=bad):
                doc = load()
                doc["candidate"]["rows"][1]["available_us"] = bad
                self.invalid(custom(doc), "outside the evaluation window")

    def test_bad_values_and_private_extra_fields_not_echoed(self):
        doc = load()
        doc["candidate"]["rows"][1]["lat"] = float("nan")
        self.invalid(custom(doc), "invalid JSON")
        doc = load()
        doc["candidate"]["rows"][1]["identifying_name"] = "toy-private-token"
        self.invalid(custom(doc), "unexpected or missing fields")

    def test_antipodal_fix_keeps_radial_but_not_signed_direction(self):
        doc = load()
        doc["truth"]["rows"][1].update(lat=0.0, lon=0.0)
        doc["candidate"]["rows"][1].update(lat=0.0, lon=180.0)
        report = self.ok(custom(doc))["fix_cohorts"]["two_site_tentative"]["accuracy"]
        self.assertEqual(report["horizontal_error_m"]["n"], 2)
        self.assertEqual(report["signed_direction_samples"], 1)
        self.assertAlmostEqual(report["horizontal_error_m"]["p90"], 20_015_114.44, places=1)


if __name__ == "__main__":
    unittest.main()

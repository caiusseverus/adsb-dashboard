"""Exercise the documented wrapper with a real Linux sampler and replay stub."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

TOOLS = Path(__file__).resolve().parent


@unittest.skipUnless(sys.platform == "linux" and shutil.which("git") and shutil.which("bash"),
                     "Linux, Git and Bash required")
class RunCardTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.before, self.after = (self.root / x for x in ("before", "after"))
        for checkout in (self.before, self.after):
            checkout.mkdir()
            self.git(checkout, "init", "-q")
            self.git(checkout, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
                     "-c", "commit.gpgsign=false", "commit", "--allow-empty", "-qm", "Offline fixture")
        self.output = self.root / "private results"
        self.output.mkdir()
        self.tools = self.root / "sampler tools"
        self.tools.mkdir()
        for name in ("run_pi_capacity_check.sh", "pi_capacity_watch.py"):
            shutil.copyfile(TOOLS / name, self.tools / name)
        self.harness = self.root / "harness"
        (self.harness / "tools").mkdir(parents=True)
        self.replay = self.harness / "tools/configured_radar_replay.py"
        # Mirror the pinned harness's strict untracked-files check. Check both
        # checkouts during replay, after all result paths have already opened.
        self.replay.write_text(
            "import pathlib, os, subprocess, sys\n"
            "for option in ('--before', '--after'):\n"
            "    checkout = sys.argv[sys.argv.index(option) + 1]\n"
            "    assert not subprocess.check_output(['git', '-C', checkout, 'status',"
            " '--porcelain', '--untracked-files=normal'])\n"
            "pathlib.Path(os.environ['REPLAY_STARTED']).touch()\n"
            "print('{}')\n"
        )
        self.started = self.root / "started"
        self.env = {**os.environ, "HARNESS": str(self.harness), "PY": sys.executable,
                    "BEFORE": str(self.before), "AFTER": str(self.after), "OUTPUT_ROOT": str(self.output),
                    "WATCH_SECONDS": "30", "WATCH_INTERVAL_SECONDS": "1", "REPLAY_STARTED": str(self.started)}

    def git(self, checkout, *args):
        return subprocess.check_output(["git", "-C", str(checkout), *args], text=True)

    def run_card(self):
        # Launch from the tested checkout as operators are likely to do.
        return subprocess.run(["bash", str(self.tools / "run_pi_capacity_check.sh")], cwd=self.before,
                              env=self.env, capture_output=True, text=True, timeout=15)

    def test_normal_clean_from_inside_checkout(self):
        result = self.run_card()
        self.assertEqual(result.returncode, 0, result.stderr)
        (out,) = self.output.glob("pi-capacity.*")
        self.assertEqual(out.stat().st_mode & 0o777, 0o700)
        self.assertEqual((out / "host.jsonl").stat().st_mode & 0o777, 0o600)
        self.assertEqual((out / "replay.json").stat().st_mode & 0o777, 0o600)
        rows = [json.loads(line) for line in (out / "host.jsonl").read_text().splitlines()]
        self.assertEqual(rows[-1]["reason"], "signal")
        self.assertEqual(rows[-1]["samples"], len(rows) - 2)
        self.assertTrue(self.started.exists())
        for checkout in (self.before, self.after):
            self.assertEqual(self.git(checkout, "status", "--porcelain", "--untracked-files=normal"), "")

    def test_output_root_symlink_into_checkout_refused(self):
        target = self.after / "output"
        target.mkdir()
        alias = self.root / "results alias"
        alias.symlink_to(target, target_is_directory=True)
        self.env["OUTPUT_ROOT"] = str(alias)
        result = self.run_card()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("outside both tested checkouts", result.stderr)
        self.assertFalse(self.started.exists())
        self.assertEqual(list(target.iterdir()), [])

    def test_dead_before_first_sample_does_not_launch_replay(self):
        (self.tools / "pi_capacity_watch.py").write_text("raise SystemExit(23)\n")
        result = self.run_card()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("replay not started", result.stderr)
        self.assertFalse(self.started.exists())

    def test_early_sampler_death_is_nonzero_and_wait_status_retained(self):
        (self.tools / "pi_capacity_watch.py").write_text(
            "import os, pathlib, sys, time\n"
            "with open(sys.argv[2], 'w') as stream:\n"
            "    print('{\"type\":\"sample\",\"elapsed_s\":0}', file=stream, flush=True)\n"
            "    while not pathlib.Path(os.environ['REPLAY_STARTED']).exists():\n"
            "        time.sleep(.01)\n"
            "raise SystemExit(23)\n"
        )
        with self.replay.open("a") as stream:
            stream.write("import time\ntime.sleep(.5)\n")
        result = self.run_card()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("ended early", result.stderr)
        self.assertIn("exit 23", result.stderr)
        self.assertTrue(self.started.exists())

    def test_clean_duration_expiry_during_replay_is_a_failure(self):
        self.env["WATCH_SECONDS"] = "1"
        with self.replay.open("a") as stream:
            stream.write("import time\ntime.sleep(1.3)\n")
        result = self.run_card()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("ended early", result.stderr)
        self.assertTrue(self.started.exists())

    def test_zero_exit_after_signal_still_requires_footer(self):
        (self.tools / "pi_capacity_watch.py").write_text(
            "import signal, sys\n"
            "signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))\n"
            "with open(sys.argv[2], 'w') as stream:\n"
            "    print('{\"type\":\"sample\",\"elapsed_s\":0}', file=stream, flush=True)\n"
            "signal.pause()\n"
        )
        result = self.run_card()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("missing or invalid host sampler footer", result.stderr)
        self.assertTrue(self.started.exists())

    def test_replay_failure_retains_replay_status_and_stops_sampler(self):
        with self.replay.open("a") as stream:
            stream.write("raise SystemExit(17)\n")
        result = self.run_card()
        self.assertEqual(result.returncode, 17, result.stderr)
        self.assertIn("Configured replay failed", result.stderr)
        (out,) = self.output.glob("pi-capacity.*")
        self.assertEqual(json.loads((out / "host.jsonl").read_text().splitlines()[-1])["reason"], "signal")


if __name__ == "__main__":
    unittest.main()

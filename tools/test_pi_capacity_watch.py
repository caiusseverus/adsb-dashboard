"""Tests only require the standard library and no hardware."""
import json
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest

from pi_capacity_watch import cpu_percent, cpu_state, sample

CLI = Path(__file__).with_name("pi_capacity_watch.py")


class ResourceTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_units_unknowns_and_guest(self):
        p = self.root
        (p / "stat").write_text("cpu 1 2 3 4 5 6 7 8 500 600\n")
        self.assertEqual(cpu_state(p), (1, 2, 3, 4, 5, 6, 7, 8))
        (p / "meminfo").write_text("MemAvailable: 1200 kB\nSwapTotal: 0 kB\nSwapFree: 0 MB\n")
        (p / "vmstat").write_text("pswpin 4\npswpout 0\n")
        zone = p / "class/thermal/thermal_zone0"
        zone.mkdir(parents=True)
        (zone / "type").write_text("cpu-thermal\n")
        (zone / "temp").write_text("42300\n")
        _, row = sample(p, p, None)
        self.assertEqual(row["soc_temp_c"], 42.3)
        self.assertEqual(row["mem_available_kib"], 1200)
        self.assertEqual(row["swap_total_kib"], 0)
        self.assertIsNone(row["swap_free_kib"])
        self.assertEqual(row["pswpout_pages"], 0)
        (zone / "temp").write_text("--2")
        self.assertIsNone(sample(p, p, None)[1]["soc_temp_c"])
        (zone / "type").write_text("unrelated")
        _, row = sample(p, p, None)
        self.assertIsNone(row["soc_temp_c"])

    def test_percent_and_discontinuities(self):
        z = (0,) * 8
        a = (25, 0, 0, 50, 25, 0, 0, 0)
        self.assertEqual(cpu_percent(z, a), 25.0)
        self.assertIsNone(cpu_percent(a, a))
        self.assertIsNone(cpu_percent(a, z))
        self.assertIsNone(cpu_percent(z, None))

    def test_missing_or_bad_proc(self):
        self.assertEqual(set(sample(self.root, self.root, None)[1].values()), {None})
        (self.root / "stat").write_text("cpu 1 2 3 ? 5 6 7 8\n")
        self.assertIsNone(cpu_state(self.root))

    def command(self, name, duration):
        return [sys.executable, str(CLI), "--interval", "1", "--output", str(self.root / name),
                "--duration", str(duration)]

    @unittest.skipUnless(sys.platform == "linux", "Linux CLI")
    def test_real_cli_and_no_overwrite(self):
        out = self.root / "host.jsonl"
        cmd = self.command(out.name, 0.05)
        subprocess.run(cmd, check=True, timeout=5)
        original = out.read_bytes()
        self.assertEqual(out.stat().st_mode & 0o077, 0)
        rows = [json.loads(s) for s in original.splitlines()]
        self.assertEqual(rows[0]["schema"], 1)
        self.assertEqual(rows[0]["type"], "start")
        self.assertEqual(rows[-1]["reason"], "duration")
        self.assertEqual(rows[-1]["samples"], len(rows) - 2)
        self.assertGreaterEqual(rows[-1]["samples"], 2)
        self.assertIsNone(rows[1]["cpu_nonidle_pct_since_previous"])
        self.assertGreater(rows[-2]["elapsed_s"], rows[1]["elapsed_s"])
        self.assertNotEqual(subprocess.run(cmd, capture_output=True).returncode, 0)
        self.assertEqual(out.read_bytes(), original)

    @unittest.skipUnless(sys.platform == "linux", "Linux CLI")
    def test_signal_flushes_and_invalid_args_dont_create_file(self):
        cmd = self.command("host.jsonl", "nan")
        self.assertNotEqual(subprocess.run(cmd, capture_output=True).returncode, 0)
        out = self.root / "host.jsonl"
        self.assertFalse(out.exists())
        with subprocess.Popen(self.command(out.name, 3600)) as child:
            try:
                timeout = time.monotonic() + 5
                while not (out.exists() and len(out.read_bytes().splitlines()) >= 2):
                    self.assertLess(time.monotonic(), timeout)
                    time.sleep(.02)
                child.send_signal(signal.SIGTERM)
                self.assertEqual(child.wait(timeout=3), 0)
            finally:
                if child.poll() is None:
                    child.kill()
        self.assertEqual(json.loads(out.read_bytes().splitlines()[-1])["reason"], "signal")


if __name__ == "__main__":
    unittest.main()

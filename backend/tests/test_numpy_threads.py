"""Started as the service starts it, the backend does its linear algebra on one thread."""
import os
import subprocess
import sys
from pathlib import Path

CODE = """
import main, time
import numpy as np
a = np.random.default_rng(1).normal(size=(1200, 1200))
wall, cpu = time.perf_counter(), time.process_time()
for _ in range(5):
    a @ a
print((time.process_time() - cpu) / (time.perf_counter() - wall))
"""


def test_linear_algebra_keeps_to_one_core(tmp_path):
    env = {k: v for k, v in os.environ.items() if not k.endswith("_NUM_THREADS")}
    out = subprocess.run([sys.executable, "-c", CODE], cwd=Path(__file__).parents[1], capture_output=True, text=True,
                         env={**env, "DB_PATH": str(tmp_path / "s.db")}, timeout=60)
    assert out.returncode == 0, out.stderr[-2000:]
    assert float(out.stdout.split()[-1]) < 1.6

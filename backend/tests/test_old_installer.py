"""An installation from before version 1.0.0 updates with the install.sh it has, which needs these files."""
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[2]


@pytest.mark.parametrize("file", [
    "backend/.env.example", "backend/enrichment.py", "backend/native/Makefile", "backend/pyproject.toml", "backend/uv.lock",
    "frontend/package-lock.json", "radar-core/cmd/radar-core/main.go", "systemd/adsb-dashboard.service",
    "tools/fetch_airports.py", "tools/fetch_coastline.py"])
def test_what_the_old_installer_needs_is_there(file):
    assert (ROOT / file).is_file()


def test_the_old_compile_step_still_succeeds():
    subprocess.run(["bash", ROOT / "backend/build_pymodes_cython.sh"], check=True, timeout=20)

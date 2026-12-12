"""Keep the test suite off the live database.

``db`` opens ``config.DB_PATH`` when it is imported (the ``stats_db``
singleton) and runs its schema start-up there, so without this a test run
applies the working tree's migrations to ``data/adsb.db``. Point it at a
throwaway file before anything imports ``config``.
"""
import os
import tempfile
from pathlib import Path

_TEST_DATA_DIR = Path(tempfile.mkdtemp(prefix="adsb-tests-"))
os.environ["DB_PATH"] = str(_TEST_DATA_DIR / "adsb.db")


def pytest_sessionfinish(session, exitstatus):
    import shutil
    shutil.rmtree(_TEST_DATA_DIR, ignore_errors=True)

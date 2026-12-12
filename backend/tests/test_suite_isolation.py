from pathlib import Path

import config


def test_the_suite_never_opens_the_live_database():
    live = Path(config.__file__).parent / "data" / "adsb.db"
    assert Path(config.DB_PATH).resolve() != live.resolve()

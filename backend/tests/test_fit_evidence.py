"""Persistence of pin-independent per-fit diagnostics."""

import json
import sqlite3

import pytest

from radar import fit_comparison
from radar.tracks import Pin, RadarTracks
from tests.test_db import db  # noqa: F401


def wire():
    return dict(
        ts=1700000000., i=1, p=4.7, la=51., lo=1., n=500, ls=.02, hk=1.2, mv=2,
        cg=dict(src="example", epoch=0),
        ev=dict(v=1, stage="strict_phase", split_off=False, far=True, at_bound=False,
                direction=-1, timing_share=.96, first_loss_s=.018, second_loss_s=.023,
                aircraft=15, occurrences=280, sweeps=40, turns=2, arc_deg=123.,
                median_arc_deg=65., weak_us_m=.9, strong_us_m=3., weak_bearing_deg=170.,
                median_residual_s=.01, p90_residual_s=.04, capped_fraction=.02,
                search_s=[90., 520.], cohort_s=[100., 510.], support_s=[110.00000001, 500.]),
    )


def test_evidence_survives_save_retry_restart_and_pin_change(db):
    class Observer(RadarTracks):
        def add(self, iid, fit):
            self.last = super().add(iid, fit)
            return self.last

    tracks = Observer()
    msg = wire()
    tracks.on_site_fit(msg)
    assert tracks.last.fits == 1
    msg["ev"]["support_s"][0] = 0
    msg = wire()
    msg["cg"]["epoch"] = 1
    msg["ev"].pop("search_s")
    msg["ev"]["aircraft_ids"] = ["private"]
    tracks.on_site_fit(msg)
    with pytest.raises(OSError):
        tracks.save(lambda *_: (_ for _ in ()).throw(OSError()))
    tracks.save(db.save_radar_tracks)
    rows = db.load_radar_tracks()
    assert len(json.loads(rows[0]["recent_fits"])[0]) == 8
    tracks = RadarTracks()
    tracks.load(rows)
    tracks.set_pin(1, Pin(50., 3.))
    tracks.save(db.save_radar_tracks)
    first, second = db.radar_fit_comparison(1, 0, (50., 3.))["points"]
    assert first["evidence"] == dict(
        **wire()["ev"], clock=dict(src="example", epoch=0, hz=12_000_000),
        period_s=4.7, bursts=500, loss_s=.02, halves_km=1.2, model=2,
    )
    assert second["evidence"]["clock"]["epoch"] == 1
    assert second["evidence"]["search_s"] is None
    assert "aircraft_ids" not in second["evidence"]
    assert first["positions"] == second["positions"]
    assert "evidence" not in db.radar_estimated_positions()[0]


@pytest.mark.parametrize("invalid", [None, 1, "bad", {}, {"v": 2}, {"support_s": [500., 100.]},
                                     {"timing_share": float("nan")}, {"search_s": [110, 405]}])
def test_missing_or_malformed_optional_metrics_preserve_position(db, invalid):
    tracks = RadarTracks()
    msg = wire()
    if isinstance(invalid, dict) and invalid:
        msg["ev"].update(invalid)
    else:
        msg["ev"] = invalid
    for key in ("cg", "mv", "ls", "hk"):
        msg.pop(key)
    tracks.on_site_fit(msg)
    tracks.save(db.save_radar_tracks)
    point = db.radar_fit_comparison(1, 0, None)["points"][0]
    assert point["positions"]["roll20"] == [51., 1.]
    assert point["evidence"] == dict(
        clock=None, period_s=4.7, bursts=500, model=1, loss_s=None, halves_km=None,
        **({"invalid_evidence": True} if invalid is not None else {}),
    )


def test_legacy_history_migration_does_not_invent_support():
    conn = sqlite3.connect(":memory:")
    conn.execute("""CREATE TABLE radar_fit_comparison(
        track_id INTEGER, model INTEGER, seq INTEGER, ts REAL, lat REAL, lon REAL,
        base_lat REAL, base_lon REAL, n INTEGER, result TEXT,
        PRIMARY KEY(track_id,model,seq)) WITHOUT ROWID""")
    conn.execute("INSERT INTO radar_fit_comparison VALUES (1,1,1,99,50,1,50,1,1,?)",
                 (json.dumps(dict(roll100=[50, 1], geomed=[50, 1], kalman=[50, 1])),))
    fit_comparison.ensure_schema(conn)
    fit_comparison.ensure_schema(conn)
    assert fit_comparison.history(conn, 1, 0, None)["points"][0]["evidence"] is None


def test_clock_only_and_native_payload_have_identical_assignment_and_position(db):
    tracks = RadarTracks()
    for i in range(32):
        msg = wire()
        msg.update(ts=msg["ts"] + i, la=msg["la"] + i * .0001)
        for window in ("search_s", "cohort_s", "support_s"):  # each from bursts of its own
            msg["ev"][window] = [t + 1000 * i for t in msg["ev"][window]]
        tracks.on_site_fit(msg)
        msg.pop("ev")
        tracks.on_site_fit(dict(msg, i=2))
    tracks.save(db.save_radar_tracks)
    assert tracks.detail(1)["recent"] == tracks.detail(2)["recent"]
    first = db.radar_fit_comparison(1, 0, None)["points"]
    second = db.radar_fit_comparison(2, 0, None)["points"]
    assert len(first) == len(second) == 32
    for a, b in zip(first, second, strict=True):
        evidence = a.pop("evidence")
        legacy = b.pop("evidence")
        assert evidence["clock"] == legacy["clock"] == dict(src="example", epoch=0, hz=12_000_000)
        assert "support_s" not in legacy
        assert a.pop("quality")["status"] == "warming"
        assert b.pop("quality")["status"] == "unavailable"
        # The information-weighted centre uses the evidence, so it may differ in the last digits.
        for point in (a, b):
            point.pop("infoWeighted")
        assert a["positions"].pop("infoWeighted") == pytest.approx(b["positions"].pop("infoWeighted"), abs=1e-8)
        assert a == b


def fit_of(ts, start, end, epoch=0):
    """A site fit made at ts, whose bursts came from start to end (s) on the receiver clock."""
    msg = wire()
    msg["cg"]["epoch"] = epoch
    msg["ev"].update(search_s=[start, end], cohort_s=[start, end], support_s=[start, end])
    return dict(msg, ts=ts)


def listed(*fits):
    tracks = RadarTracks()
    for ts, fit in enumerate(fits, 1000):
        tracks.on_site_fit(fit_of(float(ts), *fit))
    row, = tracks.snapshot(2000.)
    return row["fits"], row["confirmed"], row["last_seen"]


def test_the_same_bursts_found_again_do_not_confirm_a_radar():
    """It went silent while others on its code went on: each search found it in the bursts still held."""
    assert listed((0., 600.), (0., 600.), (0., 600.)) == (1, False, 1000.)


def test_a_fit_counts_once_half_its_bursts_are_new():
    assert listed((0., 1800.), (600., 2400.)) == (1, False, 1000.)
    assert listed((0., 1800.), (600., 2400.), (900., 2700.)) == (2, False, 1002.)
    # A fit over a long time is not new for reaching back before the others, if they cover most of it.
    assert listed((1800., 3600.), (3600., 5400.), (0., 5400.)) == (2, False, 1001.)


def test_a_restarted_receiver_clock_makes_every_burst_new():
    assert listed((0., 1800.), (0., 1800., 1), (1900., 3600., 1)) == (3, True, 1002.)

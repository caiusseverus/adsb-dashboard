"""The list of radars: telling them apart, keeping them, and saving them."""

import math

import msgpack
import pytest

from radar.tracks import Fit, RadarTracks
from radar_core import protocol as P
from radar_core.client import RadarCoreClient
from tests.test_db import db  # noqa: F401

# Two radars on one code whose periods are only 0.56 % apart.
WEST = (4.023, 49.360, 1.170)
EAST = (4.001, 51.150, 3.240)
DAY = 86400.0


def fit(radar, ts, *, north_km=0.0, period=1.0, bursts=2000):
    period_s, lat, lon = radar
    return Fit(ts, period_s * period, lat + north_km / 111.2, lon, bursts)


def sites(tracks):
    return sorted((row["iid"], round(row["lat"], 2), round(row["lon"], 2), row["fits"]) for row in tracks.snapshot())


def test_radars_sharing_a_code_are_kept_apart():
    tracks = RadarTracks()
    for n in range(4):
        tracks.add(14, fit(WEST, 1000.0 + n))
        tracks.add(14, fit(EAST, 1000.5 + n))
    tracks.add(46, fit(WEST, 1010.0))  # the same radar on another code has its own entry

    assert sites(tracks) == [(14, 49.36, 1.17, 4), (14, 51.15, 3.24, 4), (46, 49.36, 1.17, 1)]


@pytest.mark.parametrize("other, same", [
    ({"period": 1.005}, True),    # periods wander
    ({"period": 1.02}, False),
    ({"north_km": 8.0}, True),
    ({"north_km": 20.0}, False),  # another site
])
def test_what_counts_as_the_same_radar(other, same):
    tracks = RadarTracks()
    first = tracks.add(14, fit(WEST, 1000.0))
    assert (tracks.add(14, fit(WEST, 2000.0, **other)) is first) is same


def test_a_fit_joins_the_nearest_matching_radar():
    tracks = RadarTracks()
    tracks.add(14, fit(WEST, 1000.0))
    far = tracks.add(14, fit(WEST, 1001.0, north_km=14.0))
    assert tracks.add(14, fit(WEST, 1002.0, north_km=10.0)) is far


def test_a_radar_is_confirmed_by_its_third_fit_and_ignores_an_odd_one():
    tracks = RadarTracks()
    for n, north_km in enumerate((0.0, 0.4)):
        track = tracks.add(14, fit(WEST, 1000.0 + n, north_km=north_km))
    assert not track.confirmed and track.spread_km is None

    tracks.add(14, fit(WEST, 1002.0, north_km=11.0))
    assert track.confirmed
    assert track.site[0] == pytest.approx(WEST[1] + 0.4 / 111.2)
    assert track.spread_km == pytest.approx(0.4, abs=0.01)


def test_confirmed_radars_are_numbered_for_good(db):  # noqa: F811
    tracks = RadarTracks()
    tracks.add(14, fit(WEST, 1000.0))
    for n in range(3):
        tracks.add(14, fit(EAST, 1001.0 + n))
    tracks.save(db.save_radar_tracks)

    later = RadarTracks()
    later.load(db.load_radar_tracks())
    for n in range(3):
        later.add(14, fit(WEST, 2000.0 + n))
    assert [(row["period_s"], row["number"]) for row in later.snapshot()] == [(WEST[0], 2), (EAST[0], 1)]


def test_only_recent_fits_place_a_radar():
    tracks = RadarTracks()
    for n in range(30):
        track = tracks.add(14, fit(WEST, 1000.0 + n, north_km=5.0 if n >= 10 else 0.0))
    assert track.fits == 30 and len(track.recent) == 20
    assert track.site[0] == pytest.approx(WEST[1] + 5.0 / 111.2)


def test_the_list_survives_a_restart(db):  # noqa: F811
    before = RadarTracks()
    for n in range(3):
        before.add(14, fit(WEST, 1000.0 + n, north_km=n / 10))
    before.add(14, fit(EAST, 1005.0))
    assert before.save(db.save_radar_tracks) == 2
    assert before.save(db.save_radar_tracks) == 0, "nothing changed since"

    after = RadarTracks()
    after.load(db.load_radar_tracks())
    assert after.snapshot() == before.snapshot()
    assert all(row["id"] for row in after.snapshot())

    # A radar heard again keeps its id, and the saved row follows it.
    after.add(14, fit(WEST, 2000.0))
    assert after.save(db.save_radar_tracks) == 1
    rows = db.load_radar_tracks()
    assert [(row["id"], row["fits"], row["last_seen"]) for row in rows] == [(1, 4, 2000.0), (2, 1, 1005.0)]


def test_a_failed_save_is_repeated(db):  # noqa: F811
    tracks = RadarTracks()
    tracks.add(14, fit(WEST, 1000.0))

    def broken(rows, dropped):
        raise OSError("disk full")

    with pytest.raises(OSError):
        tracks.save(broken)
    assert tracks.save(db.save_radar_tracks) == 1
    assert len(db.load_radar_tracks()) == 1


def test_only_unconfirmed_radars_are_forgotten_and_ids_are_not_reused(db):  # noqa: F811
    tracks = RadarTracks()
    for n in range(3):
        tracks.add(14, fit(WEST, 1000.0 + n))
    tracks.save(db.save_radar_tracks)
    tracks.add(14, fit(EAST, 1005.0))
    tracks.save(db.save_radar_tracks)

    tracks.add(9, fit(EAST, 1005.0 + 15 * DAY))
    tracks.save(db.save_radar_tracks)

    assert [(row["id"], row["iid"], row["fits"]) for row in db.load_radar_tracks()] == [(1, 14, 3), (3, 9, 1)]


def message(**changes):
    return {"t": P.MSG_SITE_FIT, "i": 14, "p": 4.023, "la": 49.36, "lo": 1.17, "n": 2123, "ts": 1000.25} | changes


def test_a_worker_message_reaches_the_list():
    tracks = RadarTracks()
    client = RadarCoreClient("unused", on_site_fit=tracks.on_site_fit)
    client._handle_outbound(P.dispatch(msgpack.packb(message())))

    (row,) = tracks.snapshot()
    assert (row["iid"], row["period_s"], row["lat"], row["lon"]) == (14, 4.023, 49.36, 1.17)
    assert (row["fits"], row["first_seen"], row["last_seen"], row["confirmed"]) == (1, 1000.25, 1000.25, False)


@pytest.mark.parametrize("changes", [{"la": math.nan}, {"la": 91.0}, {"lo": -181.0}, {"p": 0.0}, {"ts": math.inf}])
def test_an_impossible_fit_is_refused(changes):
    tracks = RadarTracks()
    with pytest.raises(ValueError):
        tracks.on_site_fit(message(**changes))
    assert tracks.snapshot() == []

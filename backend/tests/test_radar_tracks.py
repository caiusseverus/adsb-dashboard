"""The list of radars: telling them apart, keeping them, and saving them."""

import asyncio
import math
import threading
import time

import msgpack
import pytest

from radar.tracks import (Fit, OriginUpdates, Pin, RadarListUpdates, RadarTrack, RadarTracks, _found_together,
                          code_pin_changes)
from radar_core import protocol as P
from radar_core.client import RadarCoreClient
from tests.test_db import db  # noqa: F401

# Until 15 Dec 2026 this file also tested the code-level sync (radar/sweep.py and the modules only it
# used), removed in stage 4b-4d: test_the_route_serves_the_list_with_the_operators_pins,
# test_pin_routes_save_at_once.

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


def test_a_fit_keeps_its_evidence_when_the_worker_sends_it(db):  # noqa: F811
    tracks = RadarTracks()
    tracks.on_site_fit(message(ls=0.0083, hk=1.4))
    tracks.on_site_fit(message(ts=2000.0))  # an older worker sends none
    tracks.save(db.save_radar_tracks)
    after = RadarTracks()
    after.load(db.load_radar_tracks())

    recent = after.detail(1)["recent"]
    assert [(f["loss_s"], f["halves_km"]) for f in recent] == [(0.0083, 1.4), (None, None)]
    assert after.snapshot()[0]["median_loss_s"] == 0.0083


def test_a_fit_keeps_its_model_and_one_from_an_older_worker_counts_as_the_first(db):  # noqa: F811
    tracks = RadarTracks()
    tracks.on_site_fit(message(mv=2))
    tracks.on_site_fit(message(ts=2000.0))  # an older worker sends none
    tracks.save(db.save_radar_tracks)
    after = RadarTracks()
    after.load(db.load_radar_tracks())
    assert [f.model for f in after._tracks[0].recent] == [2, None]


def test_a_radar_saved_before_models_loads():
    row = RadarTracks()
    row.add(14, fit(WEST, 1000.0))
    saved = row.snapshot()[0]
    saved["recent_fits"] = '[[1000.0, 4.023, 49.36, 1.17, 2000, null, null]]'  # seven fields, as saved before
    after = RadarTracks()
    after.load([{**saved, "id": 1, "pin_lat": None, "pin_lon": None, "pin_note": None}])
    assert after._tracks[0].recent[0].model is None


def model_fits(tracks, old, new):
    """`old` fits of the first model at WEST, then `new` of the second 3 km north."""
    for n in range(old):
        tracks.add(14, fit(WEST, 1000.0 + n))
    for n in range(new):
        tracks.add(14, fit(WEST, 2000.0 + n, north_km=3.0)._replace(model=2))


@pytest.mark.parametrize("new, north_km, set_aside", [
    (9, 0.0, 0),    # too few of the new model: all twenty place it, mostly old
    (10, 3.0, 10),  # enough: the new model's alone
    (20, 3.0, 0),   # the old have aged out
])
def test_a_radar_is_placed_by_its_newest_fit_model_once_it_has_enough(new, north_km, set_aside):
    tracks = RadarTracks()
    model_fits(tracks, 20, new)
    (row,) = tracks.snapshot()
    assert row["lat"] == pytest.approx(WEST[1] + north_km / 111.2)
    if new >= 10:
        assert row["spread_km"] == pytest.approx(0.0, abs=1e-9)

    tracks._tracks[0].id = 7
    detail = tracks.detail(7)
    assert detail["set_aside_fits"] == set_aside
    assert len(detail["recent"]) == 20 - set_aside
    (listed,) = tracks.overview()
    assert len(listed["fit_offsets_km"]) == 20 - set_aside


def test_fits_of_the_new_model_still_join_a_radar_placed_by_the_old():
    tracks = RadarTracks()
    model_fits(tracks, 20, 15)
    assert len(tracks.snapshot()) == 1


@pytest.mark.parametrize("changes", [{"la": math.nan}, {"la": 91.0}, {"lo": -181.0}, {"p": 0.0}, {"ts": math.inf}, {"ls": math.nan}, {"hk": -1.0}, {"mv": 0}])
def test_an_impossible_fit_is_refused(changes):
    tracks = RadarTracks()
    with pytest.raises(ValueError):
        tracks.on_site_fit(message(**changes))
    assert tracks.snapshot() == []


def heard(tracks, iid, radar, times=3, **changes):
    for n in range(times):
        tracks.add(iid, fit(radar, 1000.0 + n, **changes))


def test_the_overview_compares_radars_with_pins_and_other_codes():
    tracks = RadarTracks()
    heard(tracks, 14, WEST)
    heard(tracks, 14, EAST)
    heard(tracks, 14, (9.0, 40.0, 0.0), times=1)
    heard(tracks, 46, WEST, north_km=2.0)
    heard(tracks, 58, EAST, north_km=7.4)
    heard(tracks, 70, EAST, north_km=60.0)
    for track in tracks._tracks:
        if (track.iid, round(track.period_s, 3)) in {(14, EAST[0]), (58, EAST[0])}:
            track.pin = Pin(EAST[1], EAST[2], f"pin {track.iid}")

    rows = tracks.overview()

    assert [(r["iid"], r["number"], r["also_on"]) for r in rows] == [
        (14, 1, [46]), (14, 2, [58]), (14, None, []), (46, 1, [14]), (58, 1, [14]), (70, 1, []),
    ]
    assert [r["pin"] and (r["pin"]["note"], round(r["pin"]["distance_km"], 1), r["pin"]["agrees"]) for r in rows] == [
        None, ("pin 14", 0.0, True), None, None, ("pin 58", 7.4, False), None,
    ]
    assert "recent_fits" not in rows[0]


def test_radars_pinned_apart_are_two_however_alike_they_turn():
    tracks = RadarTracks()
    for code in (3, 44, 58):
        heard(tracks, code, EAST)
    for n, track in enumerate(tracks._tracks, 1):
        track.id = n
    also_on = lambda: {r["iid"]: r["also_on"] for r in tracks.overview()}
    north = lambda km: Pin(EAST[1] + km / 111.2, EAST[2], "")
    assert also_on() == {3: [44, 58], 44: [3, 58], 58: [3, 44]}
    tracks._tracks[0].pin = north(0)
    assert also_on() == {3: [44, 58], 44: [3, 58], 58: [3, 44]}  # one pin says nothing of the others
    tracks._tracks[1].pin = north(0.33)                          # as near as the two at Dublin
    assert also_on() == {3: [58], 44: [58], 58: [3, 44]}
    assert {r["id"]: r["also_ids"] for r in tracks.overview()} == {1: [3], 2: [3], 3: [1, 2]}
    tracks._tracks[1].pin = north(0.02)                          # one place, pinned by hand twice
    assert also_on()[3] == [44, 58]


def test_a_radar_copied_onto_a_code_one_bit_away_is_marked_and_left_out_of_the_worker():
    tracks = RadarTracks()
    heard(tracks, 61, EAST, times=9)   # SI-45, the busy source
    heard(tracks, 63, EAST, times=3)   # SI-47, one bit away: a copy
    heard(tracks, 62, EAST, times=3)   # SI-46, two bits away: not a copy
    heard(tracks, 57, WEST, times=3)   # one bit away but elsewhere: not a copy
    heard(tracks, 60, (4.033, EAST[1], EAST[2]), times=3)  # one bit away, same place, 0.8 % slower: another head
    for n, track in enumerate(tracks._tracks, 1):
        track.id = n

    ghosts = {r["iid"]: r["ghost_of"] for r in tracks.overview()}
    source_id = next(t.id for t in tracks._tracks if t.iid == 61)

    assert ghosts == {61: None, 63: {"id": source_id, "iid": 61, "number": 1}, 62: None, 57: None, 60: None}
    assert sorted(tracks.radar_lists()) == [57, 60, 61, 62]
    assert next(r for r in tracks.overview() if r["iid"] == 61)["also_on"] == [60, 62]  # not 63, the copy
    assert tracks.origins({63: EAST[0]}) == {}
    assert tracks.origins({61: EAST[0]})[61]["track_id"] == source_id


def test_a_copy_needs_a_pinned_or_much_busier_source_and_is_never_pinned_itself():
    tracks = RadarTracks()
    heard(tracks, 61, EAST, times=4)
    heard(tracks, 63, EAST, times=3)   # comparable fits: both may be real
    heard(tracks, 13, WEST, times=4)
    heard(tracks, 15, WEST, times=3)   # one bit from 13, which is pinned below and busier
    heard(tracks, 29, WEST, times=9)   # one bit from 13 and busier: 13 is pinned, so neither is a copy
    for n, track in enumerate(tracks._tracks, 1):
        track.id = n
        if track.iid == 13:
            track.pin = Pin(WEST[1], WEST[2], "pin 13")

    ghosts = {r["iid"]: r["ghost_of"] and r["ghost_of"]["iid"] for r in tracks.overview()}

    assert ghosts == {13: None, 15: 13, 29: None, 61: None, 63: None}


def test_the_overview_places_each_recent_fit_from_the_fitted_place():
    tracks = RadarTracks()
    heard(tracks, 46, WEST)
    heard(tracks, 46, WEST, north_km=2.0, times=1)
    tracks._tracks[0].id = 7  # as if saved
    row = tracks.overview()[0]
    offsets = row["fit_offsets_km"]
    assert len(offsets) == row["fits"] and all(len(o) == 2 for o in offsets)
    assert "recent_fits" not in row
    assert offsets[-1][1] - offsets[0][1] == pytest.approx(2.0, abs=0.05), "the last fit lies 2 km north of the first"
    assert min(abs(e) + abs(n) for e, n in offsets) < 0.01, "the fitted place is the median, on one of the fits"
    assert tracks.detail(7)["fit_offsets_km"] == offsets, "the detail sends the same fits as the list"


def test_each_radar_on_a_code_can_have_its_own_pin(db):  # noqa: F811
    tracks = RadarTracks()
    heard(tracks, 14, WEST)
    heard(tracks, 14, EAST)
    tracks.save(db.save_radar_tracks)

    assert tracks.set_pin(1, Pin(WEST[1], WEST[2], "Rouen"))
    assert tracks.set_pin(2, Pin(EAST[1], EAST[2], "Bruges"))
    assert not tracks.set_pin(99, Pin(0.0, 0.0))
    tracks.save(db.save_radar_tracks)

    after = RadarTracks()
    after.load(db.load_radar_tracks())
    assert [(r["pin"]["note"], r["pin"]["agrees"]) for r in after.overview()] == [("Rouen", True), ("Bruges", True)]
    heard(after, 14, EAST)
    assert after.overview()[1]["pin"]["note"] == "Bruges", "new fits leave the pin alone"

    assert after.set_pin(1, None) and after.set_pin(2, None)
    after.save(db.save_radar_tracks)
    assert [row["pin_lat"] for row in db.load_radar_tracks()] == [None, None]


def test_a_pinned_radar_is_never_forgotten(db):  # noqa: F811
    tracks = RadarTracks()
    tracks.add(14, fit(WEST, 1000.0))
    tracks.save(db.save_radar_tracks)
    tracks.set_pin(1, Pin(WEST[1], WEST[2]))
    tracks.add(9, fit(EAST, 1000.0 + 15 * DAY))
    assert [row["iid"] for row in tracks.snapshot()] == [14, 9]


def test_a_slow_save_cannot_undo_a_pin(db):  # noqa: F811
    tracks = RadarTracks()
    tracks.add(14, fit(WEST, 1000.0))
    tracks.save(db.save_radar_tracks)
    tracks.add(14, fit(WEST, 1001.0))
    writing, proceed = threading.Event(), threading.Event()

    def slow(rows, dropped):
        writing.set()
        assert proceed.wait(5)
        return db.save_radar_tracks(rows, dropped)

    regular = threading.Thread(target=tracks.save, args=(slow,))
    regular.start()
    assert writing.wait(5)
    tracks.set_pin(1, Pin(WEST[1], WEST[2], "Rouen"))
    pinning = threading.Thread(target=tracks.save, args=(db.save_radar_tracks,))
    pinning.start()
    pinning.join(0.2)
    proceed.set()
    regular.join(5)
    pinning.join(5)
    assert db.load_radar_tracks()[0]["pin_note"] == "Rouen"


def test_a_table_made_before_pins_gains_them(db):  # noqa: F811
    with db._connect() as conn:
        conn.execute("DROP TABLE radar_tracks")
        conn.execute("""CREATE TABLE radar_tracks (id INTEGER PRIMARY KEY AUTOINCREMENT, iid INTEGER NOT NULL, number INTEGER,
            period_s REAL NOT NULL, lat REAL NOT NULL, lon REAL NOT NULL, spread_km REAL, fits INTEGER NOT NULL,
            first_seen REAL NOT NULL, last_seen REAL NOT NULL, recent_fits TEXT NOT NULL)""")
        conn.execute("INSERT INTO radar_tracks VALUES (7, 14, NULL, 4.0, 49.0, 1.0, NULL, 1, 1.0, 1.0, '[[1.0, 4.0, 49.0, 1.0, 9]]')")
    db._init_schema()
    tracks = RadarTracks()
    tracks.load(db.load_radar_tracks())
    assert tracks.set_pin(7, Pin(49.0, 1.0)) and tracks.save(db.save_radar_tracks) == 1
    assert db.load_radar_tracks()[0]["pin_lat"] == 49.0


# The refined beam model's origin: which radar a code's period belongs to, and where it is.

FAR = (4.010, 53.000, -1.000)    # 0.2 % from EAST: the period alone cannot tell them apart


def confirmed(tracks, iid, radar, ts=1000.0):
    for n in range(3):
        tracks.add(iid, fit(radar, ts + n))
    return next(t for t in tracks._tracks if t.iid == iid and abs(t.period_s - radar[0]) < 1e-9)


def test_the_origin_is_the_radar_nearest_in_period():
    tracks = RadarTracks()
    confirmed(tracks, 14, WEST)
    confirmed(tracks, 14, EAST)
    origins = tracks.origins({14: 4.020, 15: 4.0})
    assert list(origins) == [14]  # nothing is known on code 15
    assert (round(origins[14]["lat"], 2), origins[14]["period_s"], origins[14]["source"]) == (49.36, 4.023, "fits")
    assert tracks.origins({14: 4.001})[14]["lat"] == pytest.approx(51.15)
    assert tracks.origins({14: 4.2}) == {}  # no radar within 1 %


def test_unconfirmed_radars_give_no_origin():
    tracks = RadarTracks()
    tracks.add(14, fit(WEST, 1000.0))
    assert tracks.origins({14: 4.023}) == {}


def test_one_pin_chooses_between_radars_too_close_in_period():
    tracks = RadarTracks()
    east = confirmed(tracks, 14, EAST)
    far = confirmed(tracks, 14, FAR)
    assert tracks.origins({14: 4.0055}) == {}, "halfway between, without a pin neither is chosen"
    far.pin = Pin(53.01, -1.0, "checked")
    origin = tracks.origins({14: 4.001})[14]
    assert (origin["lat"], origin["lon"], origin["period_s"], origin["source"]) == (53.01, -1.0, 4.010, "pin")
    east.pin = Pin(51.15, 3.24, "also checked")
    assert tracks.origins({14: 4.0055}) == {}, "two pins and no clear period: neither is chosen"
    assert tracks.origins({14: 4.001})[14]["lat"] == 51.15, "two pins: the period clearly closest chooses"


def synced(track, period_s, usable=True):
    track.sync = {"ts": time.time(), "period_s": period_s, "usable": usable}


def test_radars_too_close_in_period_are_told_apart_by_their_sync():
    tracks = RadarTracks()
    east = confirmed(tracks, 14, EAST)
    far = confirmed(tracks, 14, FAR)
    synced(east, 4.00002)
    synced(far, 4.01003)
    assert round(tracks.origins({14: 4.0001})[14]["lat"], 2) == round(EAST[1], 2)
    assert round(tracks.origins({14: 4.0099})[14]["lat"], 2) == round(FAR[1], 2)
    assert tracks.origins({14: 4.005}) == {}, "halfway between, neither is clearly closer"
    assert tracks.origins({14: 3.990}) == {}, "0.25 % from the nearest sync is too far to call it that radar's"


def test_only_a_usable_sync_tells_close_radars_apart():
    tracks = RadarTracks()
    east = confirmed(tracks, 14, EAST)
    far = confirmed(tracks, 14, FAR)
    synced(east, 4.00499, usable=False)  # an unusable sync's period is ignored; its fits' 4.001 s is used
    assert tracks.origins({14: 4.0049}) == {}
    synced(east, 4.00499)
    assert round(tracks.origins({14: 4.0049})[14]["lat"], 2) == round(EAST[1], 2)


def test_two_pins_are_told_apart_by_their_sync():
    tracks = RadarTracks()
    east = confirmed(tracks, 14, EAST)
    far = confirmed(tracks, 14, FAR)
    east.pin = Pin(51.15, 3.24, "checked")
    far.pin = Pin(53.01, -1.0, "checked")
    synced(far, 4.01003)
    origin = tracks.origins({14: 4.0100})[14]
    assert (origin["lat"], origin["source"]) == (53.01, "pin")


def test_a_pin_is_preferred_to_the_fits():
    tracks = RadarTracks()
    west = confirmed(tracks, 14, WEST)
    east = confirmed(tracks, 14, EAST)
    east.pin = Pin(51.16, 3.25)
    assert tracks.origins({14: 4.023})[14]["source"] == "fits"
    assert tracks.origins({14: 4.001})[14]["lat"] == 51.16
    west.pin = Pin(49.37, 1.18)
    origin = tracks.origins({14: 4.023})[14]
    assert (origin["lat"], origin["source"]) == (49.37, "pin")


# A manual pin is authoritative. Strong disagreement is a warning only.

def fitted(tracks, iid, radar, n, *, north_km=lambda i: 0.0):
    for i in range(n):
        tracks.add(iid, fit(radar, 1000.0 + i, north_km=north_km(i)))
    track = next(t for t in tracks._tracks if t.iid == iid)
    track.id = 1  # as if saved: the worker's list holds saved radars only
    return track


@pytest.mark.parametrize("loss, flag", [(0.008, True), (0.9, False), (None, True)])
def test_disagreement_does_not_replace_a_manual_pin(loss, flag):
    tracks = RadarTracks()
    radar = fitted(tracks, 58, WEST, 10)
    radar.recent = [f._replace(loss_s=loss) for f in radar.recent]
    radar.pin = Pin(WEST[1] + 7.4 / 111.2, WEST[2], "across the airport")
    origin = tracks.origins({58: 4.023})[58]
    assert (origin["lat"], origin["source"]) == (radar.pin.lat, "pin")
    listed = tracks.radar_lists()[58][0]
    assert (listed["lat"], listed["source"]) == (radar.pin.lat, "pin")
    row = tracks.overview()[0]
    assert not row["pin"]["overridden"] and row["pin"]["fits_elsewhere"] is flag
    assert row["place"]["source"] == "pin" and row["place"]["lat"] == radar.pin.lat
    assert tracks.detail(1)["pin"] == row["pin"]
    assert row["lat"] == WEST[1] and not row["pin"]["agrees"]
    assert tracks.set_pin(1, None)
    assert tracks.radar_lists()[58][0]["source"] == "fits"


@pytest.mark.parametrize("fits, pin_km, scatter_km", [
    (9, 7.4, 0.0),    # too few fits
    (10, 4.9, 0.0),   # too close to the pin
    (12, 6.0, 2.5),   # the fits' own spread is too wide to be sure
])
def test_a_pin_holds_with_scattered_or_few_fits(fits, pin_km, scatter_km):
    tracks = RadarTracks()
    radar = fitted(tracks, 58, WEST, fits, north_km=lambda i: scatter_km * (1 if i % 2 else -1))
    radar.pin = Pin(WEST[1] + pin_km / 111.2, WEST[2])
    origin = tracks.origins({58: 4.023})[58]
    assert (origin["lat"], origin["source"]) == (radar.pin.lat, "pin")
    assert tracks.radar_lists()[58][0]["source"] == "pin"
    row = tracks.overview()[0]
    assert not row["pin"]["overridden"]
    assert row["place"] == {"lat": radar.pin.lat, "lon": radar.pin.lon, "source": "pin"}


def test_origin_updates_keep_each_codes_place():
    tracks = RadarTracks()
    confirmed(tracks, 14, WEST)
    updates = OriginUpdates(tracks)
    assert updates.place(14) is None  # nothing worked out yet
    updates.all({14: Model(4.023)})
    place = updates.place(14)
    assert (round(place["lat"], 2), place["period_s"], place["source"]) == (49.36, 4.023, "fits")
    updates.changed({14: Model(4.3)})
    assert updates.place(14) is None

# Pins belong to radars; each code takes the pin of the radar its timing follows.

def test_a_code_takes_the_pin_of_the_radar_it_follows():
    tracks = RadarTracks()
    west, east = confirmed(tracks, 14, WEST), confirmed(tracks, 14, EAST)
    west.id, east.id = 1, 2
    assert tracks.code_pins({}) == {}
    east.pin = Pin(51.15, 3.24, "Bruges")
    assert tracks.code_pins({}) == {14: east.pin}
    assert tracks.code_pins({14: 1}) == {14: east.pin}, "the followed radar has none: the pinned one"
    west.pin = Pin(49.36, 1.17, "Rouen")
    assert tracks.code_pins({14: 1}) == {14: west.pin}
    assert tracks.code_pins({14: 2}) == {14: east.pin}
    west.fits += 10
    assert tracks.code_pins({}) == {14: west.pin}, "without a followed radar, the most fitted"


def test_a_codes_old_pin_goes_to_the_one_radar_it_marks():
    tracks = RadarTracks()
    west, east = confirmed(tracks, 14, WEST), confirmed(tracks, 14, EAST)
    confirmed(tracks, 20, EAST)
    confirmed(tracks, 30, EAST)
    confirmed(tracks, 30, EAST[:1] + (EAST[1] + 0.15, EAST[2]))  # another radar 17 km away
    tracks.add(40, fit(WEST, 1000.0))  # not confirmed
    tracks._tracks[2].pin = Pin(EAST[1] + 0.2, EAST[2], "elsewhere")  # code 20's radar, 22 km off
    old = {
        14: Pin(EAST[1] + 0.005, EAST[2], "Bruges"),
        20: Pin(EAST[1], EAST[2], "Bruges too"),
        30: Pin(EAST[1], EAST[2]),
        40: Pin(WEST[1], WEST[2]),
        50: Pin(0.0, 0.0),
    }
    placed, refused = tracks.adopt_code_pins(old)
    assert list(placed) == [14]
    assert (west.pin, east.pin) == (None, old[14])
    assert refused == {
        20: "the radar already has a different pin",
        30: "more than one confirmed radar within 25 km",
        40: "no confirmed radar within 25 km",
        50: "no confirmed radar within 25 km",
    }
    assert tracks.adopt_code_pins({14: old[14]}) == ({14: None}, {}), "a second run changes nothing"


def test_only_codes_whose_pin_differs_change():
    a, b = Pin(1.0, 2.0, "a"), Pin(3.0, 4.0, "b")
    models = {1: Model(4.0, (1.0, 2.0, "a")), 2: Model(4.0, (1.0, 2.0, "a")), 3: Model(4.0), 4: Model(4.0, (9.0, 9.0, None))}
    assert code_pin_changes(models, {1: a, 2: b, 3: b}, keep={4}) == {2: b, 3: b}
    assert code_pin_changes(models, {}, keep=set()) == {1: None, 2: None, 4: None}


def test_main_moves_code_pins_to_radars_then_follows_the_list(monkeypatch):
    import main
    from radar.code_models import CodeModels

    tracks, state = RadarTracks(), CodeModels()
    west, east = confirmed(tracks, 14, WEST), confirmed(tracks, 14, EAST)
    west.id, east.id = 1, 2
    state.load([
        {"iid": 14, "period_s": 4.001, "manual_lat": EAST[1], "manual_lon": EAST[2], "manual_note": "Bruges"},
        {"iid": 50, "period_s": 4.0, "manual_lat": 0.0, "manual_lon": 0.0, "manual_note": "nowhere"},
        {"iid": 60, "period_s": 4.0},
    ])
    saved, written = [], []
    monkeypatch.setattr(main, "radar_tracks", tracks)
    monkeypatch.setattr(main, "code_models", state)
    monkeypatch.setattr(main.stats_db, "save_radar_tracks", lambda rows, dropped: saved.append(rows) or [row["id"] for row in rows])
    monkeypatch.setattr(main.stats_db, "set_radar_iid_pin", lambda iid, lat, lon, note, ts: written.append((iid, note)))
    monkeypatch.setattr(main, "_code_pins_ready", False)
    monkeypatch.setattr(main, "_code_pins_kept", set())

    assert main._refresh_code_pins() == 0, "nothing is derived before the old pins have moved"
    asyncio.run(main._adopt_code_pins())

    assert east.pin == Pin(EAST[1], EAST[2], "Bruges") and west.pin is None and saved
    assert (state.get(14).manual_lat, state.get(14).manual_note) == (EAST[1], "Bruges")
    assert state.get(50).manual_note == "nowhere", "a pin no radar could take is kept"
    assert written == [], "the copies already match"
    # The code's copy follows its radars' pins, and is written, so the next start does not
    # give a cleared or moved pin back to a radar.
    east.pin, west.pin = None, Pin(WEST[1], WEST[2], "Rouen")
    assert main._refresh_code_pins() == 1
    assert state.get(14).manual_note == "Rouen" and written == [(14, "Rouen")]
    west.pin = None
    assert main._refresh_code_pins() == 1
    assert state.get(14).manual_lat is None and written[-1] == (14, None)


class Model:
    def __init__(self, period_s, pin=None):
        self.period_s = period_s
        self.manual_lat, self.manual_lon, self.manual_note = pin or (None, None, None)


def test_origin_updates_send_everything_at_connect_then_changes():
    tracks = RadarTracks()
    confirmed(tracks, 14, WEST)
    confirmed(tracks, 14, EAST)
    updates = OriginUpdates(tracks)
    models = {14: Model(4.023), 15: Model(float("nan")), 0: Model(4.0)}
    first = updates.all(models)
    assert list(first) == ["IID_FIT_ORIGIN:14"] and set(first["IID_FIT_ORIGIN:14"]) == {"lat", "lon", "period_s"}
    assert updates.changed(models) == {}
    models[14] = Model(4.001)  # the code now follows the other radar
    assert updates.changed(models)["IID_FIT_ORIGIN:14"]["lat"] == pytest.approx(51.15)
    models[14] = Model(4.3)    # and then neither
    assert updates.changed(models) == {"IID_FIT_ORIGIN:14": None}
    assert updates.changed(models) == {}


def test_a_code_without_a_radar_has_its_own_pin_as_origin():
    tracks = RadarTracks()
    confirmed(tracks, 14, WEST)
    updates = OriginUpdates(tracks)
    pin = (52.0, 1.0, "tower")
    models = {14: Model(4.023, pin), 38: Model(4.827, pin), 39: Model(4.5)}
    origins = updates.all(models)
    assert origins["IID_FIT_ORIGIN:14"]["lat"] != 52.0, "a radar's place comes before the code's pin"
    assert origins["IID_FIT_ORIGIN:38"] == {"lat": 52.0, "lon": 1.0, "period_s": 4.827}
    assert "IID_FIT_ORIGIN:39" not in origins, "neither a radar nor a pin: no origin"
    assert updates.following() == {14: tracks.origins({14: 4.023})[14]["track_id"]}
    assert updates.place(38) is None, "the code's pin is not a radar's place"
    models[38] = Model(4.827)  # the pin is cleared
    assert updates.changed(models) == {"IID_FIT_ORIGIN:38": None}


def test_a_code_pin_that_marks_another_radar_goes_with_that_radars_period():
    # Code 38 turns at 4.827 s, but its pin is that of its 6.0 s radar (as on dev, 2026-12-13): the
    # origin keeps the radar's period, so the worker does not use it for the code's 4.827 s timing.
    tracks = RadarTracks()
    cherbourg = confirmed(tracks, 38, (6.0, 49.645, -1.469))
    cherbourg.pin = Pin(49.645, -1.469, "Cherbourg")
    updates = OriginUpdates(tracks)
    origins = updates.all({38: Model(4.827, (49.645, -1.469, "Cherbourg"))})
    assert origins["IID_FIT_ORIGIN:38"]["period_s"] == pytest.approx(6.0)


def test_code_seeds_no_longer_reach_the_worker_at_connect(monkeypatch):
    """Until 15 Dec 2026 each code's beam origin (IID_FIT_ORIGIN) and verified period
    (IID_VERIFIED_MODEL, IID_BASE_PERIOD_S) were sent at connect, to seed the code-level sync."""
    import main
    tracks = RadarTracks()
    confirmed(tracks, 14, WEST)
    monkeypatch.setattr(main, "radar_lists", RadarListUpdates(tracks))
    configs = main._radar_core_client.verified_model_configs()
    assert not [key for key in configs if key.startswith(("IID_FIT_ORIGIN:", "IID_VERIFIED_MODEL:", "IID_BASE_PERIOD_S:"))]


def test_radar_lists_send_each_codes_confirmed_radars_then_changes():
    tracks = RadarTracks()
    west, east = confirmed(tracks, 14, WEST), confirmed(tracks, 14, EAST)
    west.id, east.id = 1, 2
    tentative = tracks.add(14, fit((9.0, 40.0, 0.0), 1000.0))
    tentative.id = 3
    updates = RadarListUpdates(tracks)

    first = updates.all()
    assert list(first) == ["IID_RADARS:14"]
    assert [(r["id"], r["period_s"], r["source"]) for r in first["IID_RADARS:14"]["radars"]] == [
        (1, 4.023, "fits"), (2, 4.001, "fits"),
    ], "tentative radars get no lane"
    assert updates.changed() == {}

    east.pin = Pin(51.2, 3.3, "Bruges")
    (radar,) = [r for r in updates.changed()["IID_RADARS:14"]["radars"] if r["id"] == 2]
    assert (radar["lat"], radar["lon"], radar["source"]) == (51.2, 3.3, "pin")
    tracks._tracks = [t for t in tracks._tracks if t.iid != 14]
    assert updates.changed() == {"IID_RADARS:14": None}
    assert updates.changed() == {}


def test_radar_lists_reach_the_worker_at_connect(monkeypatch):
    import main
    tracks = RadarTracks()
    confirmed(tracks, 14, WEST).id = 7
    monkeypatch.setattr(main, "radar_lists", RadarListUpdates(tracks))
    configs = main._radar_core_client.verified_model_configs()
    assert [r["id"] for r in configs["IID_RADARS:14"]["radars"]] == [7]


def test_the_route_no_longer_marks_a_codes_timing_radar(monkeypatch):
    from radar import api
    from radar.code_models import CodeModels

    tracks = RadarTracks()
    west, east = confirmed(tracks, 14, WEST), confirmed(tracks, 14, EAST)
    west.id, east.id = 1, 2
    monkeypatch.setattr(api, "_state", CodeModels())
    monkeypatch.setattr(api, "_tracks", tracks)
    rows = asyncio.run(api.get_tracks())["tracks"]
    assert [row["id"] for row in rows] == [1, 2] and not any("timing" in row for row in rows), \
        "each radar has its own sync; until 15 Dec 2026 the radar a code's timing followed was marked"


def fingerprint(**changes):
    return {
        "t": P.MSG_RADAR_FINGERPRINT, "i": 14, "p": 4.0235, "sp": 6.45, "ex": 0.87,
        "pk": [6.45, 12.9], "ps": [0.6, 0.2], "n": 2719, "g": 9000, "rm": 5.0, "du": 31.2, "nl": 812, "ts": 2000.0,
    } | changes


def test_a_fingerprint_goes_to_the_radar_with_its_period():
    tracks = RadarTracks()
    for n in range(3):
        tracks.add(14, fit(WEST, 1000.0 + n))
        tracks.add(14, fit(EAST, 1000.5 + n))
    client = RadarCoreClient("unused", on_radar_fingerprint=tracks.on_fingerprint)
    client._handle_outbound(P.dispatch(msgpack.packb(fingerprint())))

    by_period = {round(row["period_s"], 3): row["fingerprint"] for row in tracks.snapshot()}
    assert by_period[4.001] is None
    west = by_period[4.023]
    assert (west["spacing_ms"], west["replies_per_burst"], west["burst_ms"], west["long_bursts"]) == (6.45, 5.0, 31.2, 812)
    assert west["above_chance"] == 0.87
    assert west["peaks"] == [{"ms": 6.45, "share": 0.6}, {"ms": 12.9, "share": 0.2}]
    assert west["beam_deg"] == pytest.approx(31.2 / 1000 / 4.0235 * 360)
    assert west["steady"] is None

    tracks.on_fingerprint(fingerprint(sp=6.47, ts=3800.0))
    (west,) = [row["fingerprint"] for row in tracks.snapshot() if row["fingerprint"]]
    assert (west["previous_spacing_ms"], west["steady"]) == (6.45, True)
    tracks.on_fingerprint(fingerprint(sp=2.66, ts=5600.0))
    (west,) = [row["fingerprint"] for row in tracks.snapshot() if row["fingerprint"]]
    assert west["steady"] is False


def spacing_by_period(tracks):
    return {round(row["period_s"], 3): row["fingerprint"] and row["fingerprint"]["spacing_ms"] for row in tracks.snapshot()}


def test_a_fingerprint_goes_to_the_nearest_period_even_if_that_radar_is_tentative():
    tracks = RadarTracks()
    for n in range(3):
        tracks.add(14, fit(EAST, 1000.0 + n))  # confirmed, 4.001 s
    tracks.add(14, fit(WEST, 1010.0))  # tentative, 4.023 s: 0.55 % away, within the same-period tolerance
    tracks.on_fingerprint(fingerprint(p=4.023, sp=6.45))
    assert spacing_by_period(tracks) == {4.001: None, 4.023: 6.45}


def test_one_search_keeps_the_nearer_report_and_an_older_one_is_ignored():
    tracks = RadarTracks()
    tracks.add(14, fit(WEST, 1000.0))
    tracks.on_fingerprint(fingerprint(sp=6.40, ts=1000.0))
    assert tracks.on_fingerprint(fingerprint(p=4.05, sp=9.0, ts=2000.0)) is True
    assert tracks.on_fingerprint(fingerprint(p=4.023, sp=6.45, ts=2000.0)) is True  # nearer, same search
    assert tracks.on_fingerprint(fingerprint(p=4.04, sp=8.0, ts=2000.0)) is False  # further, same search
    (fp,) = [row["fingerprint"] for row in tracks.snapshot()]
    assert (fp["spacing_ms"], fp["previous_spacing_ms"], fp["steady"]) == (6.45, 6.40, True)
    assert tracks.on_fingerprint(fingerprint(sp=2.66, ts=1500.0)) is False
    assert spacing_by_period(tracks) == {4.023: 6.45}


def test_a_report_before_its_radars_first_fit_is_held_for_it():
    tracks = RadarTracks()
    assert tracks.on_fingerprint(fingerprint(i=14, p=4.023, sp=6.45, ts=1000.0)) is False
    assert tracks.on_fingerprint(fingerprint(i=14, p=4.5, sp=9.0, ts=1000.0)) is False
    tracks.add(14, fit(WEST, 1100.0))
    assert spacing_by_period(tracks) == {4.023: 6.45}
    tracks.add(14, fit(WEST, 1000.0 + 2 * 3600.0, period=4.5 / 4.023))  # too late for the held report
    assert spacing_by_period(tracks) == {4.023: 6.45, 4.5: None}


def test_a_fingerprint_without_a_radar_is_dropped_and_a_bad_one_refused():
    tracks = RadarTracks()
    tracks.add(14, fit(WEST, 1000.0))
    assert tracks.on_fingerprint(fingerprint(i=15)) is False
    assert tracks.on_fingerprint(fingerprint(p=4.5)) is False
    assert tracks.on_fingerprint(fingerprint(du=0.0)) is True
    assert tracks.snapshot()[0]["fingerprint"]["beam_deg"] is None
    for bad in (
        {"sp": 0.0}, {"p": math.nan}, {"du": -1.0}, {"pk": [1.0], "ps": []}, {"pk": [math.nan], "ps": [0.5]},
        {"pk": [6.0], "ps": [math.inf]}, {"pk": [6.0], "ps": [1.5]}, {"pk": [-6.0], "ps": [0.5]},
        {"pk": [1.0] * 5, "ps": [0.1] * 5},
    ):
        with pytest.raises(ValueError):
            tracks.on_fingerprint(fingerprint(**bad))


def pinned_away(*, north_km, spread_km=0.1, loss_s=0.008, times=5):
    """A radar fitted ``north_km`` north of its pin, its fits ``spread_km`` either side."""
    tracks = RadarTracks()
    for n in range(times):
        lat = WEST[1] + (north_km + (spread_km if n % 2 else -spread_km)) / 111.2
        tracks.add(14, Fit(1000.0 + n, WEST[0], lat, WEST[2], 2000, loss_s))
    tracks._tracks[0].pin = Pin(WEST[1], WEST[2], "the head next door")
    return tracks.overview()[0]["pin"]


@pytest.mark.parametrize("changes, elsewhere", [
    ({"north_km": 1.9}, True),                    # good, tight fits clearly off the pin
    ({"north_km": 1.0}, False),                   # as close as correctly pinned radars sit
    ({"north_km": 1.9, "spread_km": 1.2}, False), # the fits scatter as far as the pin is off
    ({"north_km": 1.9, "loss_s": 0.030}, False),  # poor fits are no evidence against a pin
    ({"north_km": 1.9, "loss_s": None}, True),    # saved fits without their evidence still count
    ({"north_km": 1.9, "times": 2}, False),       # not confirmed yet
])
def test_good_fits_away_from_a_pin_are_flagged(changes, elsewhere):
    pin = pinned_away(**changes)
    assert pin["agrees"] and pin["fits_elsewhere"] == elsewhere


def radar_sync(radar_id, ts, **fields):
    return {
        "t": P.MSG_RADAR_SYNC, "i": 14, "ri": radar_id, "m": False, "sp": True, "su": True, "ho": False,
        "p": 4.0011, "pe": 1.2e12, "po": 211.5, "q": 0.9, "j": 1.5, "re": 0.8, "nf": 29, "nr": 0,
        "rc": 0x4869C1, "b": 138, "g": 500, "sd": 12, "ts": ts, **fields,
    }


def test_each_radars_sync_is_kept_and_served_while_fresh():
    tracks = RadarTracks()
    west, east = confirmed(tracks, 14, WEST), confirmed(tracks, 14, EAST)
    west.id, east.id = 1, 2
    client = RadarCoreClient("unused", on_radar_sync=tracks.on_radar_sync)
    client._handle_outbound(P.dispatch(msgpack.packb(radar_sync(2, 1000.0))))
    client._handle_outbound(P.dispatch(msgpack.packb(radar_sync(1, 1000.0, m=True, p=4.023, su=False, nu="loose", j=None, rc=None))))

    rows = {row["id"]: row["sync"] for row in tracks.snapshot(now=1010.0)}
    assert rows[2] == {
        "ts": 1000.0, "age_s": 10.0, "main": False, "present": True, "usable": True, "holdover": False,
        "period_s": 4.0011, "phase_epoch_us": 1.2e12, "phase_offset_deg": 211.5, "quality": pytest.approx(0.9), "jitter_deg": 1.5, "residual_deg": pytest.approx(0.8),
        "sync_frames": 29, "rejected_frames": 0, "ref_icao": "4869C1", "bursts": 138, "gated": 500, "seeded": 12,
        "not_usable": None, "sync_model": None,
    }
    assert rows[1]["main"] and not rows[1]["usable"] and rows[1]["jitter_deg"] is None and rows[1]["ref_icao"] is None
    assert rows[1]["not_usable"] == "loose", "why a sync is not usable is kept"
    assert rows[2]["sync_model"] is None, "older workers do not say which model"
    assert all(row["sync"] is None for row in tracks.snapshot(now=1031.0)), "stale once the worker stops sending"

    assert tracks.on_radar_sync(radar_sync(2, 1005.0, p=4.0012))
    assert tracks.snapshot(now=1010.0)[1]["sync"]["period_s"] == 4.0012, "the latest replaces the one before"
    assert not tracks.on_radar_sync(radar_sync(9, 1001.0)), "no such radar"
    assert not tracks.on_radar_sync({**radar_sync(1, 1001.0), "i": 15}), "a radar on another code"
    assert tracks.on_radar_sync(radar_sync(2, 1006.0, sm="disciplined", su=False, nu="model_filling"))
    sync = tracks.snapshot(now=1010.0)[1]["sync"]
    assert sync["sync_model"] == "disciplined" and sync["not_usable"] == "model_filling"
    assert tracks.on_radar_sync(radar_sync(2, 1007.0, sm="other"))
    assert tracks.snapshot(now=1010.0)[1]["sync"]["sync_model"] is None, "an unknown model is not passed on"
    for bad in ({"p": -1.0}, {"j": float("nan")}, {"ts": float("inf")}, {"po": float("nan")}):
        with pytest.raises(ValueError):
            tracks.on_radar_sync({**radar_sync(2, 1002.0), **bad})


def test_a_radars_sync_is_in_its_detail_and_not_saved(db):  # noqa: F811
    tracks = RadarTracks()
    track = confirmed(tracks, 14, EAST)
    track.id = 2
    import time
    tracks.on_radar_sync(radar_sync(2, time.time() + 3600))
    assert tracks.detail(2)["sync"] is None, "a sync from the future is not current"
    tracks.on_radar_sync(radar_sync(2, time.time()))
    assert tracks.detail(2)["sync"]["period_s"] == 4.0011
    assert "sync" not in track.to_row()


def test_radar_lists_count_each_codes_tentative_radars():
    tracks = RadarTracks()
    confirmed(tracks, 14, WEST).id = 1
    tracks.add(14, fit(EAST, 1000.0)).id = 2
    tracks.add(9, fit(WEST, 1000.0)).id = 3
    lists = RadarListUpdates(tracks).all()
    assert lists["IID_RADARS:14"]["tentative"] == 1 and [r["id"] for r in lists["IID_RADARS:14"]["radars"]] == [1]
    assert lists["IID_RADARS:9"] == {"radars": [], "tentative": 1}, "a code with only tentative radars is listed too"


HISTOGRAM = {"hb": [129, 130, 258], "hc": [700, 300, 200]}  # gaps of 6.45 and 12.9 ms, in 50 us bins from 1


def test_a_radars_pulse_pattern_is_saved_and_sent_back_to_the_worker(db):  # noqa: F811
    before = RadarTracks()
    for n in range(3):
        before.add(14, fit(WEST, 1000.0 + n))
    before.save(db.save_radar_tracks)
    client = RadarCoreClient("unused", on_radar_fingerprint=before.on_fingerprint)
    client._handle_outbound(P.dispatch(msgpack.packb(fingerprint(**HISTOGRAM))))
    assert before.save(db.save_radar_tracks) == 1, "a new fingerprint is saved"

    after = RadarTracks()
    after.load(db.load_radar_tracks())
    row = after.snapshot()[0]
    assert "pattern" not in row, "the page does not need the histogram"
    assert row["fingerprint"] == before.snapshot()[0]["fingerprint"] and row["fingerprint"]["spacing_ms"] == 6.45
    assert "pattern" not in row["fingerprint"]
    radar = after.radar_lists()[14][0]
    assert radar["pattern"] == {"bins": [129, 130, 258], "counts": [700, 300, 200]}

    # A later fingerprint without a histogram (an older worker) keeps the saved one.
    after.on_fingerprint(fingerprint(ts=3000.0))
    assert after.radar_lists()[14][0]["pattern"] == radar["pattern"]


def test_a_radars_beam_width_sent_to_the_worker_is_the_median_of_its_last_readings(db):  # noqa: F811
    tracks = RadarTracks()
    for n in range(3):
        tracks.add(14, fit(WEST, 1000.0 + n))
    tracks.save(db.save_radar_tracks)
    degree = 4.0235 / 360 * 1000  # ms the beam takes to turn 1 deg
    ts = iter(range(2000, 20000, 600))

    def read(beam, **changes):
        assert tracks.on_fingerprint(fingerprint(du=beam * degree, ts=float(next(ts)), **changes))
        return tracks.radar_lists()[14][0].get("beam_deg")

    assert read(8.0) is None and read(15.6) is None, "one or two readings are not enough"
    assert read(40.0, nl=29) is None, "nor is one from too few long bursts"
    assert read(9.0) == 9.0
    assert read(3.0) == pytest.approx(8.5)  # one odd reading hardly moves it

    tracks.save(db.save_radar_tracks)
    tracks = RadarTracks()
    tracks.load(db.load_radar_tracks())
    assert tracks.radar_lists()[14][0]["beam_deg"] == pytest.approx(8.5), "kept over a restart"
    for _ in range(9):
        beam = read(4.0)
    assert beam == 4.0 and len(tracks._tracks[0].fingerprint["earlier_beams"]) == 8


def test_a_radar_without_a_pattern_is_listed_without_one():
    tracks = RadarTracks()
    for n in range(3):
        tracks.add(14, fit(WEST, 1000.0 + n))
    tracks._tracks[0].id = 1
    assert "pattern" not in tracks.radar_lists()[14][0]


@pytest.mark.parametrize("bad", [
    {"hb": [130, 129], "hc": [1, 1]},          # out of order
    {"hb": [129, 129], "hc": [1, 1]},          # repeated
    {"hb": [0], "hc": [1]},                    # bins count from 1
    {"hb": [1201], "hc": [1]},                 # past 60 ms
    {"hb": [129], "hc": [0]},                  # an empty bin listed
    {"hb": [129, 130], "hc": [1]},             # unequal lengths
    {"hb": [129.5], "hc": [1]},                # not a bin number
    {"hb": [], "hc": []},                      # nothing
    {"hb": [129]},                             # counts missing
])
def test_an_impossible_histogram_is_refused(bad):
    tracks = RadarTracks()
    tracks.add(14, fit(WEST, 1000.0))
    with pytest.raises(ValueError):
        tracks.on_fingerprint(fingerprint(**bad))


def test_a_table_made_before_patterns_gains_them(db):  # noqa: F811
    with db._connect() as conn:
        conn.execute("DROP TABLE radar_tracks")
        conn.execute("""CREATE TABLE radar_tracks (id INTEGER PRIMARY KEY AUTOINCREMENT, iid INTEGER NOT NULL, number INTEGER,
            period_s REAL NOT NULL, lat REAL NOT NULL, lon REAL NOT NULL, spread_km REAL, fits INTEGER NOT NULL,
            first_seen REAL NOT NULL, last_seen REAL NOT NULL, recent_fits TEXT NOT NULL,
            pin_lat REAL, pin_lon REAL, pin_note TEXT)""")
        conn.execute("INSERT INTO radar_tracks VALUES (7, 14, 1, 4.0235, 49.0, 1.0, NULL, 3, 1.0, 1.0, "
                     "'[[1.0, 4.0235, 49.0, 1.0, 9]]', NULL, NULL, NULL)")
    db._init_schema()
    tracks = RadarTracks()
    tracks.load(db.load_radar_tracks())
    assert tracks.snapshot()[0]["fingerprint"] is None
    assert tracks.on_fingerprint(fingerprint(**HISTOGRAM)) is True
    assert tracks.save(db.save_radar_tracks) == 1
    assert db.load_radar_tracks()[0]["pattern"] == '{"bins": [129, 130, 258], "counts": [700, 300, 200]}'


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("delta", [0.0, 0.0001])
def test_shared_code_identity_and_ambiguous_periods(reverse, delta):
    tracks = RadarTracks()
    sites = [(11, (4.0 - delta, *WEST[1:])), (22, (4.0 + delta, *EAST[1:]))]
    by_id = {}
    for rid, site in sites[:: -1 if reverse else 1]:
        for n in range(3):
            track = tracks.add(14, fit(site, 1000 + n))
        track.id = rid
        by_id[rid] = track
    assert tracks.origins({14: 4.0}) == {}
    assert not tracks.on_fingerprint(fingerprint(p=4.0))
    assert not tracks.on_fingerprint(fingerprint(p=4.0, ri=999))
    assert not tracks.on_fingerprint(fingerprint(i=13, p=4.0, ri=11))
    assert not tracks.on_fingerprint(fingerprint(p=4.0, ri=11, la=EAST[1], lo=EAST[2]))
    assert tracks.on_fingerprint(fingerprint(p=4.0, ri=11, fi=7))
    assert by_id[11].fingerprint["radar_id"] == 11
    assert by_id[11].fingerprint["family_id"] == 7
    assert by_id[22].fingerprint is None
    assert tracks.on_fingerprint(fingerprint(p=4.0, la=EAST[1], lo=EAST[2], sp=2.66))
    assert by_id[22].fingerprint["spacing_ms"] == 2.66
    assert not tracks._held_prints


def test_provisional_fit_fingerprint_waits_for_its_site():
    tracks = RadarTracks()
    wrong = tracks.add(14, fit((4.0, *WEST[1:]), 1000))
    assert not tracks.on_fingerprint(fingerprint(p=4.0, la=EAST[1], lo=EAST[2]))
    right = tracks.add(14, fit((4.0, *EAST[1:]), 2001))
    assert wrong.fingerprint is None
    assert right.fingerprint["fit_lat"] == EAST[1]
    for bad in ({"ri": 0}, {"ri": True}, {"fi": -1}, {"la": 12.0}, {"la": math.nan, "lo": 0.0}):
        with pytest.raises(ValueError):
            tracks.on_fingerprint(fingerprint(**bad))


def test_sync_origin_roundtrip_and_legacy_worker():
    tracks = RadarTracks()
    track = confirmed(tracks, 14, WEST)
    track.id = 1
    origin = dict(lat=0.0, lon=0.0, adopted_at=900.0, generation=2**62 + 1, source="pin")
    msg = radar_sync(1, 1000.0, **{"or": origin})
    assert tracks.on_radar_sync(P.dispatch(msgpack.packb(msg)))
    assert track.sync["origin"] == {**origin, "generation": str(2**62 + 1)}
    for bad in ({"lat": math.nan}, {"lon": 181}, {"generation": 0}, {"source": "other"}, {"adopted_at": None}):
        with pytest.raises(ValueError):
            tracks.on_radar_sync({**msg, "or": {**origin, **bad}})
    assert tracks.on_radar_sync(radar_sync(1, 1005.0))
    assert "origin" not in track.sync


@pytest.mark.parametrize("order", [(1, -1), (-1, 1)])
def test_equidistant_site_fit_does_not_update_or_duplicate_a_track(order, caplog):
    tracks = RadarTracks()
    for sign in order:
        for n in range(3):
            tracks.add(7, Fit(1000 + n, 4, sign * 0.08, 0, 500))
    before = tracks.snapshot()
    assert tracks.add(7, Fit(1010, 4, 0, 0, 500)) is None
    assert "Ambiguous site fit on IID 7" in caplog.text
    assert tracks.snapshot() == before
    # Keep the existing nearest-site policy when the distances genuinely differ.
    nearer = tracks.add(7, Fit(1011, 4, 0.001, 0, 500))
    assert nearer.site[0] > 0 and nearer.fits == 4


def test_rolling_place_records_observed_medians_not_pin_moves_or_raw_fits(db, monkeypatch):
    clock = [2000.0]
    monkeypatch.setattr("radar.tracks.time.time", lambda: clock[0])
    tracks = RadarTracks()
    for i, north in enumerate((0, 2, 4, 6)):
        clock[0] = 2000.0 + i
        track = tracks.add(14, fit(WEST, 1000.0 + i, north_km=north))
        if i < 2:
            assert track.place_history == []
    tracks.save(db.save_radar_tracks)
    assert "place_history" not in tracks.snapshot()[0]
    unpinned = tracks.detail(track.id)["rolling_place_history"]
    assert [p["distance_km"] for p in unpinned] == [None, None]
    assert [p["north_km"] for p in unpinned] == pytest.approx([-1, 0])
    assert tracks.set_pin(track.id, Pin(WEST[1], WEST[2]))
    pinned = tracks.detail(track.id)
    assert [p["ts"] for p in pinned["rolling_place_history"]] == [2002, 2003]
    assert [p["new_segment"] for p in pinned["rolling_place_history"]] == [True, False]
    assert [p["distance_km"] for p in pinned["rolling_place_history"]] == pytest.approx([2, 3], abs=.01)
    assert tracks.set_pin(track.id, Pin(WEST[1] + 3 / 111.2, WEST[2]))
    revised = tracks.detail(track.id)["rolling_place_history"]
    assert [p["ts"] for p in revised] == [2002, 2003]
    assert [p["distance_km"] for p in revised] == pytest.approx([1, 0], abs=.01)
    assert [p["north_km"] for p in revised] == pytest.approx([-1, 0])
    assert [p["east_km"] for p in revised] == [0, 0]
    tracks.save(db.save_radar_tracks)

    after = RadarTracks()
    after.load(db.load_radar_tracks())
    assert after.detail(track.id)["rolling_place_history"] == revised
    clock[0] = 2050
    after.add(14, fit(WEST, 1004.0, north_km=3))
    # An identical rolling estimate can be directly observed after restart.
    assert after.detail(track.id)["rolling_place_history"][-1] == {
        "ts": 2050, "distance_km": pytest.approx(0), "new_segment": True,
        "north_km": pytest.approx(0), "east_km": 0,
    }
    clock[0] = 2040
    after.add(14, fit(WEST, 1005.0, north_km=3))
    assert after.detail(track.id)["rolling_place_history"][-1]["new_segment"] is True


def test_rolling_place_history_bounded_and_legacy_or_corrupt_data_not_backfilled(db, monkeypatch):
    clock = [2000.0]
    monkeypatch.setattr("radar.tracks.time.time", lambda: clock[0])
    tracks = RadarTracks()
    for i in range(300):
        clock[0] = 2000.0 + i
        track = tracks.add(14, fit(WEST, 1000.0 + i))
    tracks.save(db.save_radar_tracks)
    tracks.set_pin(track.id, Pin(WEST[1], WEST[2]))
    assert len(tracks.detail(track.id)["rolling_place_history"]) == 256
    assert tracks.detail(track.id)["rolling_place_history"][0]["ts"] == 2044.0
    tracks.save(db.save_radar_tracks)
    record = db.load_radar_tracks()[0]
    del record["place_history"]
    legacy = RadarTracks()
    legacy.load([record])
    assert legacy.detail(track.id)["rolling_place_history"] == []
    record["place_history"] = '[[' + '9' * 400 + ',0,0,false]]'
    legacy.load([record])
    assert legacy.detail(track.id)["rolling_place_history"] == []


def test_rolling_place_history_from_real_track_detail_route(db, monkeypatch):
    import json
    from fastapi import FastAPI
    from radar import api

    tracks = RadarTracks()
    for i in range(3):
        track = tracks.add(14, fit(WEST, 1000.0 + i))
    tracks.save(db.save_radar_tracks)
    monkeypatch.setattr(api, "_tracks", tracks)
    app = FastAPI()
    app.include_router(api.router)

    async def get():
        output = []

        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message):
            output.append(message)

        await app({
            "type": "http", "method": "GET", "scheme": "http", "path": f"/api/radar/tracks/{track.id}",
            "query_string": b"", "headers": [], "server": ("test", 80),
        }, receive, send)
        assert output[0]["status"] == 200
        return json.loads(output[1]["body"])

    unpinned = asyncio.run(get())["rolling_place_history"]
    assert len(unpinned) == 1
    assert unpinned[0]["distance_km"] is None
    assert unpinned[0]["east_km"] == unpinned[0]["north_km"] == 0
    tracks.set_pin(track.id, Pin(WEST[1], WEST[2]))
    current = asyncio.run(get())
    rows = current["rolling_place_history"]
    assert len(rows) == 1
    assert rows[0]["ts"] > 1002.0
    assert rows[0]["distance_km"] == 0.0
    assert rows[0]["new_segment"] is True
    assert "place_history" not in current


# One radar split in two (20 Dec 2026): the halves are joined by RadarTracks.merge_splits.

def halves(north_km=14.0, pin=None):
    """One radar's fits split into two confirmed entries north_km apart, with ids 1 (south) and 2."""
    tracks = RadarTracks()
    south, north = (
        RadarTrack(14, id=radar_id, number=radar_id, fits=3, first_seen=1000.0, last_seen=1002.0,
                   recent=[fit(EAST, 1000.0 + n + 0.5 * (radar_id - 1), north_km=km + 0.3 * n) for n in range(3)])
        for radar_id, km in ((1, 0.0), (2, north_km))
    )
    tracks._tracks = [south, north]
    if pin:
        tracks.set_pin(north.id, pin)
    return tracks, south, north


def both_synced(tracks, ts, *, offset=0.0, period=1.0, usable=(True, True)):
    for radar_id, extra, ok in ((1, 0.0, usable[0]), (2, offset, usable[1])):
        tracks.on_radar_sync(radar_sync(radar_id, ts, i=14, su=ok, p=4.0011 * (period if radar_id == 2 else 1.0),
                                        po=211.5 + extra))


def every_minute(tracks, minutes, start=5000.0, **sync):
    merges = []
    for m in range(minutes):
        ts = start + 60.0 * m
        both_synced(tracks, ts, **sync)
        merges += tracks.merge_splits(ts)
    return merges


def test_halves_whose_beams_turn_together_for_ten_minutes_are_joined():
    tracks, south, north = halves()
    assert every_minute(tracks, 10, offset=2.0) == []  # nine minutes of agreement are not enough
    [merge] = every_minute(tracks, 2, start=5600.0, offset=2.0)
    assert (merge["how"], merge["kept"], merge["gone"], merge["gone_fits"]) == ("beam", 1, 2, 3)
    assert [t.id for t in tracks._tracks] == [1] and tracks._tracks[0].fits == 6
    rows, dropped = [], []
    tracks.save(lambda r, d: (rows.extend(r), dropped.extend(d), [1])[2])
    assert dropped == [2] and [r["id"] for r in rows] == [1]


@pytest.mark.parametrize("sync", [
    {"offset": 40.0},                  # two beams
    {"offset": 2.0, "period": 1.0005},  # pointing together now, but turning at different rates
])
def test_entries_that_point_or_turn_apart_are_never_joined(sync):
    tracks, *_ = halves(north_km=8.0)  # close enough for the place rule
    assert every_minute(tracks, 3, **sync) == []
    assert every_minute(tracks, 30, start=9000.0, usable=(True, False)) == []  # not even once one goes quiet
    assert len(tracks._tracks) == 2


@pytest.mark.parametrize("sync", [
    {"offset": 0.0},                    # beams together, turning as one, for as long as watched
    {"offset": 0.0, "period": 1.0002},
    {"usable": (True, False)},
])
def test_two_far_radars_of_nearly_one_period_stay_two(sync):
    # Approach radars in North America: Cleveland and Cincinnati share II-3, 0.02 % apart in period.
    tracks, south, north = halves(north_km=150.0)
    assert every_minute(tracks, 30, **sync) == []
    assert tracks.add(14, fit(EAST, 9000.0, north_km=149.0, period=1.0002)) is north
    assert tracks.add(14, fit(EAST, 9001.0, north_km=1.0, period=1.0002)) is south
    assert len(tracks._tracks) == 2


def test_an_entry_without_a_usable_sync_joins_a_close_one_and_the_pinned_one_is_kept():
    tracks, south, north = halves(north_km=8.0, pin=Pin(51.2, 3.24, "radar"))
    assert every_minute(tracks, 10, usable=(True, False)) == []  # watched ten minutes first
    [merge] = every_minute(tracks, 1, start=5600.0, usable=(True, False))
    assert (merge["how"], merge["kept"], merge["gone"]) == ("site", north.id, south.id)
    assert tracks._tracks == [north] and north.fits == 6


def test_after_a_restart_entries_that_point_apart_are_kept_apart_before_the_place_rule_can_join_them():
    tracks, *_ = halves(north_km=8.0)
    assert tracks.merge_splits(5000.0) == []  # the first minute: no syncs yet
    assert every_minute(tracks, 3, start=5060.0, offset=40.0) == []
    assert every_minute(tracks, 30, start=6000.0, usable=(True, False)) == []


def test_far_entries_need_their_beams_and_two_places_pinned_are_never_joined():
    tracks, *_ = halves(north_km=40.0)
    assert every_minute(tracks, 20, usable=(True, False)) == []
    tracks, south, north = halves(north_km=8.0, pin=Pin(51.2, 3.24, "radar"))
    tracks.set_pin(south.id, Pin(51.15, 3.24, "another"))
    assert every_minute(tracks, 20, offset=1.0) == []


# A distant radar's halves lie further apart than its join distance (25 Dec 2026, Gavere and Geneva from Germany).

def test_a_half_that_never_keeps_a_sync_joins_from_further_than_the_join_distance():
    tracks, south, north = halves(north_km=20.0)
    assert max(south.join_km, north.join_km) < 20.0
    assert every_minute(tracks, 10, usable=(True, False)) == []
    [merge] = every_minute(tracks, 1, start=5600.0, usable=(True, False))
    assert (merge["how"], merge["kept"], merge["gone"]) == ("site", 1, 2)


@pytest.mark.parametrize("stop", ["silence", "reset", "moved"])
def test_beams_that_agreed_before_do_not_join(stop):
    """Five samples agreed, then came nothing more to say so: the two may be 60 km apart by now."""
    tracks, south, north = halves(north_km=60.0)
    assert every_minute(tracks, 6) == []
    if stop == "reset":
        tracks.reset_timing()
    elif stop == "moved":
        north.pin = Pin(north.site[0] + 0.02, north.site[1], None)
    if stop == "silence":
        assert not any(tracks.merge_splits(5300.0 + 60 * m) for m in range(1, 12))
        assert every_minute(tracks, 9, start=6000.0) == []
    else:
        assert every_minute(tracks, 9, start=5360.0) == []
    [merge] = every_minute(tracks, 12, start=6540.0 if stop == "silence" else 5900.0)  # agreeing again for ten minutes
    assert merge["how"] == "beam"


def test_a_place_shown_again_is_not_a_find():
    """The known radar's last result arrived late, just before the new entry's first: still no search found both."""
    tracks, radar, copy = halves(north_km=33.0)
    for n, t in enumerate((radar, copy)):
        t.recent = [fit(EAST, 1000.0 + 5400 * n + 1800 * k, north_km=33.0 * n) for k in range(3)]
        t.found = [f.ts for f in t.recent]
    radar.place_history = [(6390.0, *radar.site, False)]
    assert not _found_together(copy, radar)


def test_when_a_radar_was_found_outlasts_a_restart(db):  # noqa: F811
    tracks = RadarTracks()
    for n in range(25):  # more than are kept as recent fits
        track = tracks.add(14, fit(EAST, 1000.0 + 1800 * n))
    tracks.save(db.save_radar_tracks)
    again = RadarTracks()
    again.load(db.load_radar_tracks())
    assert again._tracks[0].found == track.found == [1000.0 + 1800 * n for n in range(25)]


def test_halves_at_a_steady_angle_their_places_explain_are_joined():
    tracks, *_ = halves(north_km=20.0)
    [merge] = every_minute(tracks, 12, offset=17.0)
    assert merge["how"] == "beam"
    tracks, *_ = halves(north_km=20.0)
    assert every_minute(tracks, 3, offset=17.0) == []
    [merge] = every_minute(tracks, 12, start=5180.0, offset=17.0, usable=(True, False))  # nor does it veto the place rule
    assert merge["how"] == "site"


@pytest.mark.parametrize("north_km, offset", [
    (20.0, 45.0),  # more than 20 km can explain
    (40.0, 17.0),  # too far apart to be halves by place: the plain beam limit holds
])
def test_a_wider_angle_or_distance_keeps_entries_apart(north_km, offset):
    tracks, *_ = halves(north_km=north_km)
    assert every_minute(tracks, 20, offset=offset) == []
    assert every_minute(tracks, 20, start=9000.0, usable=(True, False)) == []


def test_radars_on_one_code_with_their_own_pulse_spacing_stay_two_however_close():
    tracks, south, north = halves(north_km=20.0)
    south.fingerprint, north.fingerprint = ({"spacing_ms": s, "ts": 1.0, "period_s": 4.0} for s in (6.95, 6.76))
    assert every_minute(tracks, 20, usable=(True, False)) == []


def far_copy(north_km=33.0, spacing=6.823, found_with=None):
    """A radar found every 15 min but for two hours, and another entry found three times in those hours."""
    tracks, radar, copy = halves(north_km=north_km)
    radar.fingerprint, copy.fingerprint = ({"spacing_ms": s, "ts": 1.0, "period_s": 4.0} for s in (6.849, spacing))
    radar.recent = [fit(EAST, 10_000.0 + 900 * n) for n in (*range(10), *range(18, 28))]
    copy.recent = [fit(EAST, 21_000.0 + 1500 * n, north_km=north_km) for n in range(3)]
    if found_with is not None:
        copy.recent.append(fit(EAST, 10_000.0 + 900 * 20 + found_with, north_km=north_km))
    radar.fits, copy.fits = 264, len(copy.recent)
    radar.found, copy.found = ([f.ts for f in t.recent] for t in (radar, copy))
    return tracks


@pytest.mark.parametrize("sync", [
    {"usable": (True, False)}, {"usable": (False, True)}, {"offset": 25.0},
    {"offset": 70.0, "period": 1.0003},  # it took the radar's bursts, whose own sync wandered off
])
def test_a_far_copy_found_only_while_its_radar_was_not_is_joined(sync):
    [merge] = every_minute(far_copy(), 12, start=40_000.0, **sync)
    assert (merge["kept"], merge["gone"]) == (1, 2)


@pytest.mark.parametrize("other", [
    {"found_with": 60.0},   # both found in one search: two radars
    {"found_with": 470.0},  # and in one that took long
    {"spacing": 6.76},      # its own pulse spacing
    {"north_km": 55.0},     # as far off as real radars may stand
])
def test_a_far_radar_of_its_own_is_not_joined(other):
    assert every_minute(far_copy(**other), 30, start=40_000.0, usable=(True, False)) == []


def test_a_far_entry_found_too_seldom_is_not_joined():
    tracks = far_copy()
    del tracks._tracks[1].recent[0]
    assert every_minute(tracks, 30, start=40_000.0, usable=(True, False)) == []


def test_a_far_copy_is_watched_ten_minutes_before_it_is_joined():
    assert every_minute(far_copy(), 10, start=40_000.0, usable=(True, False)) == []


def known_and_new(north_km=33.0, spacing=6.823, together=None):
    """A known radar, and fits of another entry every 15 min after it was last found."""
    tracks = RadarTracks()
    for ts in range(1_000, 9_900, 900):
        known = tracks.add(14, fit(EAST, ts))
    known.fingerprint = {"spacing_ms": 6.849, "ts": 1.0, "period_s": 4.0}
    for n in range(4):
        new = tracks.add(14, fit(EAST, 10_500.0 + 900 * n, north_km=north_km))
        new.fingerprint = {"spacing_ms": spacing, "ts": 1.0, "period_s": 4.0} if spacing else None
        if together == n:
            tracks.add(14, fit(EAST, 10_560.0 + 900 * n))
    for n, track in enumerate(tracks._tracks, 1):
        track.id, track.place_history = n, []  # recorded at today's time, not the fits'
    return tracks, known, new


@pytest.mark.parametrize("spacing", [6.823, None])
def test_a_new_entry_that_may_be_a_known_radar_is_held_back(spacing):
    tracks, known, new = known_and_new(spacing=spacing)
    assert new.fits == 4 and new.held and not new.confirmed and new.number is None
    assert [(row["held"], row["confirmed"]) for row in tracks.snapshot()] == [(False, True), (True, False)]
    assert RadarTrack.from_row(new.to_row()).held and not RadarTrack.from_row(known.to_row()).held


@pytest.mark.parametrize("other", [
    {"together": 0},           # one search found both
    {"together": 3},
    {"spacing": 6.76},         # its own pulse spacing
    {"north_km": 55.0},
])
def test_a_radar_told_from_its_neighbour_is_listed(other):
    tracks, known, new = known_and_new(**other)
    tracks.merge_splits(14_000.0)
    assert new.confirmed and new.number == 2


def test_a_held_radar_is_listed_when_the_known_one_has_been_gone_for_a_day():
    tracks, known, new = known_and_new()
    for ts in (50_000.0, 90_000.0):
        tracks.add(14, fit(EAST, ts, north_km=33.0))
        assert new.held
    tracks.add(14, fit(EAST, 97_000.0, north_km=33.0))
    assert new.confirmed and new.number == 2


def test_a_held_copy_joins_its_radar_once_that_is_found_again():
    tracks, known, new = known_and_new()
    assert every_minute(tracks, 12, start=14_000.0, usable=(True, False)) == []
    tracks.add(14, fit(EAST, 14_800.0))
    [merge] = every_minute(tracks, 2, start=14_820.0, usable=(True, False))
    assert (merge["kept"], merge["gone"], merge["gone_fits"]) == (1, 2, 4) and len(tracks._tracks) == 1


def test_two_unconfirmed_entries_do_not_join_from_afar():
    tracks, south, north = halves(north_km=20.0)
    south.fits = north.fits = 1
    assert every_minute(tracks, 20, usable=(True, False)) == []


@pytest.mark.parametrize("sync, how", [
    ({"offset": 1.0}, "beam"),
    ({"usable": (True, False)}, "site"),
])
def test_entries_pinned_at_one_place_are_joined(sync, how):
    # SI-36 (21 Dec 2026): one radar, two entries, the same pin copied to both 2 m apart.
    tracks, south, north = halves(north_km=8.0, pin=Pin(51.15, 3.24, "radar"))
    tracks.set_pin(south.id, Pin(51.15002, 3.24, "radar"))
    [merge] = every_minute(tracks, 12, **sync)
    assert (merge["how"], merge["kept"], merge["gone"]) == (how, 1, 2)
    assert [t.pin for t in tracks._tracks] == [Pin(51.15002, 3.24, "radar")]


def test_one_shared_pin_does_not_join_entries_that_point_apart():
    tracks, south, north = halves(north_km=8.0, pin=Pin(51.15, 3.24, "radar"))
    tracks.set_pin(south.id, Pin(51.15, 3.24, "radar"))
    assert every_minute(tracks, 20, offset=40.0) == []


def test_a_joined_radar_takes_fits_within_three_spreads():
    tracks = RadarTracks()
    track = None
    for n, north_km in enumerate((0.0, 5.0, -5.0, 5.0, -5.0)):
        track = tracks.add(14, fit(EAST, 1000.0 + n, north_km=north_km))
    assert track.spread_km == pytest.approx(5.0, abs=0.1) and track.join_km == pytest.approx(15.0, abs=0.3)
    assert tracks.add(14, fit(EAST, 1010.0, north_km=14.0)) is track
    assert tracks.add(14, fit(EAST, 1011.0, north_km=25.0)) is not track


# One radar at two speeds (20 Dec 2026): Arleuf on II-7 switches between 7.78 and 7.855 s.

ARLEUF = (7.855, 47.078, 4.024)
SLOW = 7.782 / 7.855  # its other speed, as a factor of ARLEUF's period
PRINT = {"spacing_ms": 8.473, "ts": 1.0, "period_s": 7.855}


def test_a_radar_s_speeds_come_from_its_recent_fits_newest_first():
    track = RadarTrack(7, recent=[fit(ARLEUF, 1000.0 + n, period=f) for n, f in enumerate((1, 1.0002, 1, SLOW, SLOW))])
    assert [round(s, 3) for s in track.speeds] == [7.782, 7.855]
    one_fit_off = RadarTrack(7, recent=[fit(ARLEUF, 1000.0 + n, period=f) for n, f in enumerate((1, 1, 1.008, 1))])
    assert [round(s, 3) for s in one_fit_off.speeds] == [7.855]  # a speed needs two fits
    wandering = RadarTrack(1, recent=[fit((4.782, 50.4, -5.0), 1000.0 + n, period=1 + 0.0011 * n) for n in range(5)])
    assert len(wandering.speeds) == 1  # 0.44 % of steady wander is one speed


def test_a_fit_at_a_radar_s_other_speed_joins_it():
    tracks = RadarTracks()
    track = None
    for n, f in enumerate((1, 1, SLOW, SLOW, 1)):
        track = tracks.add(7, fit(ARLEUF, 1000.0 + n, period=f))
    # 1.1 % from its current period (7.855 s), but within 1 % of its other speed: the fit that started a second entry
    assert tracks.add(7, fit(ARLEUF, 1010.0, period=7.767 / 7.855)) is track
    assert len(tracks._tracks) == 1


def two_speeds(*, prints=(PRINT, PRINT), north_km=4.0):
    """Arleuf's two entries: 81 at 7.855 s and 157 at 7.782 s, north_km apart."""
    tracks = RadarTracks()
    fast, slow = (
        RadarTrack(7, id=radar_id, number=number, fits=3, first_seen=1000.0, last_seen=1002.0, fingerprint=fp,
                   recent=[fit(ARLEUF, 1000.0 + n, period=f, north_km=km) for n in range(3)])
        for radar_id, number, f, km, fp in ((81, 3, 1.0, 0.0, prints[0]), (157, 4, SLOW, north_km, prints[1]))
    )
    tracks._tracks = [fast, slow]
    return tracks, fast, slow


def arleuf_minutes(tracks, minutes, start=5000.0, usable=(True, False), offset=0.0):
    merges = []
    for m in range(minutes):
        ts = start + 60.0 * m
        tracks.on_radar_sync(radar_sync(81, ts, i=7, su=usable[0], p=7.855, po=100.0))
        tracks.on_radar_sync(radar_sync(157, ts, i=7, su=usable[1], p=7.782, po=100.0 + offset))
        merges += tracks.merge_splits(ts)
    return merges


def test_one_radar_at_two_speeds_is_joined_after_ten_minutes():
    tracks, fast, slow = two_speeds()
    assert arleuf_minutes(tracks, 10) == []
    [merge] = arleuf_minutes(tracks, 1, start=5600.0)
    assert (merge["how"], merge["kept"], merge["gone"]) == ("speed", 81, 157)
    assert tracks._tracks == [fast] and [round(s, 3) for s in fast.speeds] == [7.782, 7.855]  # its newest fit first
    [radar] = tracks.radar_lists()[7]
    assert [round(s, 3) for s in radar["speeds_s"]] == [7.782, 7.855]
    # both on its beam for a moment (the slower entry briefly locked to it) does not keep them apart
    tracks, *_ = two_speeds()
    assert len(arleuf_minutes(tracks, 11, usable=(True, True), offset=3.0)) == 1


@pytest.mark.parametrize("case", ["apart", "no_print", "other_spacing", "far"])
def test_two_speeds_are_not_joined_without_one_pattern_one_place_and_one_beam_at_a_time(case):
    prints = {"no_print": (PRINT, None), "other_spacing": (PRINT, {**PRINT, "spacing_ms": 6.669})}.get(case, (PRINT, PRINT))
    tracks, *_ = two_speeds(prints=prints, north_km=40.0 if case == "far" else 4.0)
    sync = {"usable": (True, True), "offset": 90.0} if case == "apart" else {}
    assert arleuf_minutes(tracks, 3, **sync) == []
    assert arleuf_minutes(tracks, 30, start=9000.0) == []
    assert len(tracks._tracks) == 2


def test_a_radar_at_one_speed_sends_no_speeds():
    tracks, *_ = two_speeds()
    assert all("speeds_s" not in radar for radar in tracks.radar_lists()[7])


# A radar that changes code (Ferrara recording, 21 Dec 2026): Ulm went from SI-54 (raw 70) to SI-23 (raw 39).

ULM = (4.9988, 48.2153, 9.9105)
ULM_PRINT = {"spacing_ms": 9.036, "ts": 1.0, "period_s": 4.9988}
CHANGE = 20000.0


def on_code(tracks, radar_id, iid, first, fits=8, *, gap=600.0, spacing=9.038, number=1, **where):
    """A saved radar at Ulm on a code, fitted every ``gap`` seconds from ``first``."""
    track = RadarTrack(iid, id=radar_id, number=number,
                       fingerprint=None if spacing is None else {**ULM_PRINT, "spacing_ms": spacing})
    for n in range(fits):
        track.add(fit(ULM, first + gap * n, **where))
    tracks._tracks.append(track)
    return track


def changed(**new):
    """Ulm on code 70 until CHANGE, then on 39 from 10 min later."""
    tracks = RadarTracks()
    old = on_code(tracks, 1, 70, CHANGE - 4200.0, spacing=9.036, number=2)
    new = on_code(tracks, 2, 39, CHANGE + 600.0, **{"number": 5, "north_km": 1.0, **new})
    return tracks, old, new


def follow(tracks, start=CHANGE + 5400.0, minutes=12, usable=()):
    changes = []
    for m in range(minutes):
        for track in list(tracks._tracks):
            if track.id in usable:
                tracks.on_radar_sync(radar_sync(track.id, start + 60.0 * m, i=track.iid, p=4.9988))
        changes += tracks.follow_code_changes(start + 60.0 * m)
    return changes


def test_a_radar_that_changes_code_keeps_its_id_pin_and_history(db):
    tracks, old, new = changed()
    tracks.set_pin(1, Pin(48.2153, 9.9105, "Ulm"))
    tracks._unsaved.update(tracks._tracks)
    for track in tracks._tracks:
        track.id = None
    tracks.save(db.save_radar_tracks)
    assert (old.id, new.id) == (1, 2)
    updates = RadarListUpdates(tracks)
    assert set(updates.all()) == {"IID_RADARS:39", "IID_RADARS:70"}

    [change] = follow(tracks, usable=(2,))
    assert (change["radar"], change["from_iid"], change["from_number"], change["iid"], change["number"],
            change["gone"]) == (1, 70, 2, 39, 5, 2)
    assert tracks._tracks == [old]
    assert (old.iid, old.number, old.fits, old.pin.note, old.first_seen) == (39, 5, 16, "Ulm", CHANGE - 4200.0)
    assert old.sync is None  # the worker's lane on the old code
    sent = updates.changed()
    assert sent["IID_RADARS:70"] is None and [r["id"] for r in sent["IID_RADARS:39"]["radars"]] == [1]
    assert set(tracks.code_pins({})) == {39}
    # later fits and syncs on the new code are this radar's
    assert tracks.add(39, fit(ULM, CHANGE + 9000.0)) is old
    assert tracks.on_radar_sync(radar_sync(1, CHANGE + 9000.0, i=39)) and not tracks.on_radar_sync(radar_sync(1, CHANGE, i=70))
    tracks.save(db.save_radar_tracks)
    assert [(r["id"], r["iid"], r["number"], r["pin_note"]) for r in db.load_radar_tracks()] == [(1, 39, 5, "Ulm")]


def test_a_radar_that_changes_back_is_still_the_same_entry():
    tracks, old, _ = changed()
    assert len(follow(tracks)) == 1
    on_code(tracks, 3, 70, CHANGE + 20000.0)
    [change] = follow(tracks, start=CHANGE + 26000.0)
    assert (change["radar"], change["from_iid"], change["iid"]) == (1, 39, 70) and tracks._tracks == [old]


def test_a_change_to_a_code_one_bit_away_is_followed_though_it_looks_like_a_copy():
    tracks = RadarTracks()
    old = on_code(tracks, 1, 70, CHANGE - 11400.0, fits=20)
    on_code(tracks, 2, 71, CHANGE + 600.0, fits=4)
    assert next(r for r in tracks.overview() if r["id"] == 2)["ghost_of"]["id"] == 1
    assert len(follow(tracks)) == 1 and old.iid == 71


@pytest.mark.parametrize("new", [
    {"spacing": 9.2}, {"spacing": None},        # another pulse spacing, or none known yet
    {"north_km": 15.0}, {"period": 1.003},      # another place, another turn rate
    {"fits": 2},                                # not confirmed
])
def test_a_different_or_unproven_radar_on_another_code_is_not_a_change(new):
    tracks, *_ = changed(**new)
    assert follow(tracks) == [] and len(tracks._tracks) == 2


def test_a_radar_still_heard_on_its_old_code_has_not_changed():
    tracks, *_ = changed()
    assert follow(tracks, usable=(1, 2)) == []            # its sync is still good
    tracks, *_ = changed()
    assert follow(tracks, start=CHANGE + 2000.0) == []    # silent for too short a time
    tracks, old, _ = changed()
    old.add(fit(ULM, CHANGE + 3600.0))                    # both codes at once, or a copy: they overlap
    assert follow(tracks, start=CHANGE + 30000.0) == []


def test_a_rarely_fitted_radar_must_be_silent_longer():
    tracks = RadarTracks()
    old = on_code(tracks, 1, 70, 1000.0, fits=4, gap=7200.0)
    on_code(tracks, 2, 39, old.last_seen + 600.0)
    assert follow(tracks, start=old.last_seen + 5 * 7200.0) == []
    assert len(follow(tracks, start=old.last_seen + 6 * 7200.0)) == 1


def test_after_a_restart_a_change_waits_ten_minutes_for_syncs():
    tracks, *_ = changed()
    assert follow(tracks, minutes=10) == []
    assert len(follow(tracks, start=CHANGE + 6000.0, minutes=1)) == 1


def test_pins_at_two_places_are_two_radars():
    tracks, *_ = changed()
    tracks.set_pin(1, Pin(48.2153, 9.9105))
    tracks.set_pin(2, Pin(48.2253, 9.9105))
    assert follow(tracks) == []


def test_two_copies_of_one_radar_one_after_the_other_are_not_a_change():
    # II-15/1 then II-12/1 on our own list: both copies of II-14/3.
    tracks = RadarTracks()
    on_code(tracks, 1, 14, 1000.0, fits=20, gap=1800.0)
    on_code(tracks, 2, 15, 9000.0, fits=4)
    on_code(tracks, 3, 12, 14000.0, fits=3)
    assert follow(tracks, start=60000.0) == [] and len(tracks._tracks) == 3


def test_nothing_moves_when_two_radars_could_be_the_one():
    tracks, *_ = changed()
    on_code(tracks, 3, 41, CHANGE + 900.0)
    assert follow(tracks) == [] and len(tracks._tracks) == 3


def test_a_copy_of_the_radar_on_its_new_code_does_not_hide_the_change():
    tracks, old, _ = changed(fits=12)
    copy = on_code(tracks, 3, 39 ^ 1, CHANGE + 900.0, fits=3)
    assert len(follow(tracks, start=CHANGE + 8000.0)) == 1
    assert old.iid == 39 and tracks._tracks == [old, copy]


# The place from all of a radar's fits (``use_centres``); joining still goes by its recent fits.

def _centre(track_id, lat, lon, n=30):
    return {"id": track_id, "n": n, "ts": 1.0, "positions": {"infoWeighted": [lat, lon], "roll20": [0.0, 0.0]}}


def _saved_radar(db, fits=4, code=14, radar=WEST):  # noqa: F811
    tracks = RadarTracks()
    for n in range(fits):
        track = tracks.add(code, fit(radar, 1000.0 + n))
    tracks.save(db.save_radar_tracks)
    return tracks, track


def test_the_place_comes_from_all_fits_once_there_are_enough(db):  # noqa: F811
    tracks, track = _saved_radar(db)
    assert tracks.overview()[0]["fitted_by"] == "recent_fits"
    tracks.use_centres([_centre(track.id, 49.37, 1.18)])
    row = tracks.overview()[0]
    assert (row["lat"], row["lon"], row["fitted_by"]) == (49.37, 1.18, "all_fits")
    assert (row["place"]["lat"], row["place"]["source"]) == (49.37, "fits")
    assert row["fit_offsets_km"][0][1] == pytest.approx(-1.112, abs=.01)  # from the shown place
    assert tracks.radar_lists()[14][0]["lat"] == 49.37
    assert tracks.origins({14: WEST[0]})[14]["lat"] == 49.37
    for none in ([_centre(track.id, 49.37, 1.18, n=2)], []):
        tracks.use_centres(none)
        assert tracks.overview()[0]["fitted_by"] == "recent_fits"
        assert tracks.detail(track.id)["lat"] == pytest.approx(WEST[1])


def test_a_pin_still_goes_first_and_is_compared_with_the_new_place(db):  # noqa: F811
    tracks, track = _saved_radar(db)
    tracks.use_centres([_centre(track.id, WEST[1] + 2 / 111.2, WEST[2])])
    tracks.set_pin(track.id, Pin(WEST[1], WEST[2]))
    row = tracks.overview()[0]
    assert row["place"] == {"lat": WEST[1], "lon": WEST[2], "source": "pin"}
    assert row["pin"]["distance_km"] == pytest.approx(2, abs=.01)
    assert tracks.radar_lists()[14][0]["lat"] == WEST[1]


def test_joining_fits_and_spread_ignore_the_new_place(db):  # noqa: F811
    tracks, track = _saved_radar(db)
    spread, join = track.spread_km, track.join_km
    tracks.use_centres([_centre(track.id, WEST[1] + 1, WEST[2])])  # 111 km off
    assert (track.spread_km, track.join_km) == (spread, join)
    assert tracks.add(14, fit(WEST, 2000.0, north_km=5)) is track
    assert tracks.add(14, fit(WEST, 2001.0, north_km=111)) is not track


def test_place_history_records_the_new_place_and_starts_a_segment(db):  # noqa: F811
    tracks, track = _saved_radar(db)
    before = len(track.place_history)
    tracks.use_centres([_centre(track.id, 49.37, 1.18)])  # at startup: nothing new was observed
    assert len(track.place_history) == before
    tracks.add(14, fit(WEST, 1010.0))
    assert len(track.place_history) == before  # waits for the save
    later = track.place_history[-1][0] + 60
    tracks.use_centres([_centre(track.id, 49.38, 1.18)], later)
    tracks.use_centres([_centre(track.id, 49.38, 1.18)], later + 60)  # unchanged
    tracks.use_centres([_centre(track.id, 49.39, 1.18)], later + 120)
    assert track.place_history[before:] == [(later, 49.38, 1.18, True), (later + 120, 49.39, 1.18, False)]


def test_places_from_the_database_survive_a_restart_without_moved_events(db):  # noqa: F811
    from radar.history import MOVE_EVERY_S, RadarHistory

    tracks = RadarTracks()
    evidence = dict(v=1, weak_bearing_deg=0., strong_us_m=.05, weak_us_m=.01, occurrences=40, median_residual_s=.004)
    for n in range(40):
        track = tracks.add(14, fit(WEST, 1000.0 + n, north_km=0 if n < 20 else 5))
        track._comparison[-1][-1].update(evidence)
    tracks.save(db.save_radar_tracks)
    assert track.site[0] == pytest.approx(WEST[1] + 5 / 111.2)

    after = RadarTracks()
    after.load(db.load_radar_tracks())
    after.use_centres(db.radar_estimated_positions())
    row = after.overview()[0]
    assert row["fitted_by"] == "all_fits" and WEST[1] + 1 / 111.2 < row["lat"] < WEST[1] + 4 / 111.2
    history = RadarHistory()
    now = 2_000_000_000.0
    assert [e["kind"] for e in history.observe([{**row, "last_seen": now}], now)] == ["restarted"]
    history.saved(1)
    later = now + MOVE_EVERY_S + 60
    assert history.observe([{**after.overview()[0], "last_seen": later}], later) == []


def test_a_merge_keeps_the_kept_radars_place(db):  # noqa: F811
    tracks, track = _saved_radar(db)
    other = RadarTrack(14, id=99)
    other.add(fit(WEST, 5000.0, north_km=3))
    tracks._tracks.append(other)
    tracks.use_centres([_centre(track.id, 49.37, 1.18), _centre(99, 49.5, 1.2)])
    tracks._merge(track, other, "site", 5001.0)
    assert track.place == (49.37, 1.18)


def test_a_radar_is_placed_by_all_its_fits(db, monkeypatch):  # noqa: F811
    import main

    tracks, track = _saved_radar(db)
    monkeypatch.setattr(main, "radar_tracks", tracks)
    monkeypatch.setattr(main, "stats_db", db)
    assert track.centre is None
    main._refresh_radar_places()
    assert track.centre == pytest.approx(WEST[1:], abs=1e-6)


# A copy placed away from its source (SI-59/2, 23 Dec 2026) is known by its beam: RadarTracks.watch_copies.

def misplaced_copy(north_km=17.5, copy_iid=75):
    """A busy radar on code 74 (id 1) and a quiet one north_km away (id 2)."""
    tracks = RadarTracks()
    heard(tracks, 74, EAST, times=12)
    heard(tracks, copy_iid, EAST, north_km=north_km)
    for n, track in enumerate(tracks._tracks, 1):
        track.id = n
    return tracks


def watched(tracks, minutes, *, start=5000.0, copy_iid=75, gap=lambda m: 2.0, usable=False, new_burst=lambda m: True):
    found, burst = [], None
    for m in range(minutes):
        ts = start + 60.0 * m
        source = radar_sync(1, ts, i=74, su=True, p=4.0011, po=211.5)
        if burst is None or new_burst(m):
            burst = {"pe": source["pe"] + m, "po": 211.5 + gap(m)}
        tracks.on_radar_sync(source)
        tracks.on_radar_sync(radar_sync(2, ts, i=copy_iid, su=usable, p=4.0011, **burst))
        found += tracks.watch_copies(ts)
    return found


def ghost_ids(tracks):
    return {r["id"]: r["ghost_of"]["id"] for r in tracks.overview() if r["ghost_of"]}


def test_a_misplaced_copy_is_found_by_its_beam_and_stays_out_of_the_worker():
    tracks = misplaced_copy()
    assert watched(tracks, 45) == [] and ghost_ids(tracks) == {}  # 44 minutes are not enough
    [copy] = watched(tracks, 1, start=5000.0 + 45 * 60.0)
    assert (copy["radar"], copy["source"], round(copy["km"], 1)) == (2, 1, 17.5)
    assert ghost_ids(tracks) == {2: 1} and sorted(tracks.radar_lists()) == [74]
    # Its own page names the radar it copies, so that it does not read as a radar that lost its sync.
    assert tracks.detail(2)["ghost_of"] == {"id": 1, "iid": 74, "number": 1} and tracks.detail(1)["ghost_of"] is None
    # Its sync has ended, as the worker no longer follows it.
    assert tracks.watch_copies(90000.0) == [] and ghost_ids(tracks) == {2: 1}
    tracks.set_pin(2, Pin(51.3, 3.24, "a real radar"))
    assert ghost_ids(tracks) == {} and sorted(tracks.radar_lists()) == [74, 75]


def test_a_copy_may_point_elsewhere_now_and_then():
    assert len(watched(misplaced_copy(), 46, gap=lambda m: 107.0 if m in (18, 19) else 2.0)) == 1


@pytest.mark.parametrize("place, sync", [
    ({"north_km": 46.0}, {}),                                    # two real radars turning in step
    ({}, {"usable": True}),                                      # it keeps a sync of its own
    ({}, {"gap": lambda m: 0.2 * abs(m - 60)}),                  # drifting past: within 5 deg for 50 minutes
    ({}, {"gap": lambda m: 40.0}),
    ({}, {"new_burst": lambda m: m % 10 == 0}),                  # too few bursts heard
    ({"copy_iid": 73}, {"copy_iid": 73}),                        # two bits away
])
def test_a_radar_is_not_taken_for_a_copy(place, sync):
    tracks = misplaced_copy(**place)
    assert watched(tracks, 120, **sync) == [] and ghost_ids(tracks) == {}


def test_a_usable_sync_starts_the_watch_for_a_copy_again():
    tracks = misplaced_copy()
    assert watched(tracks, 40) == []
    assert watched(tracks, 1, start=5000.0 + 40 * 60.0, usable=True) == []
    assert watched(tracks, 40, start=5000.0 + 41 * 60.0) == []


# Where a radar's pulses put it (pulse_place.py)

def by_pulses(lat, lon, error_km=0.12):
    return {"lat": lat, "lon": lon, "error_km": error_km, "blocks": 5, "of": 6, "ts": 1000}


def test_where_the_pulses_put_a_radar_is_shown_beside_its_place(db):  # noqa: F811
    import json

    tracks, track = _saved_radar(db)
    plain = tracks.overview()[0]
    assert plain["pulse"] is None
    tracks.use_pulse_places({track.id: by_pulses(WEST[1] + 0.54 / 111.2, WEST[2]), 99: by_pulses(1, 1)})
    row = tracks.overview()[0]
    assert row["pulse"]["distance_km"] == pytest.approx(0.54, abs=0.01) and row["pulse"]["check_pin"] is False  # no pin
    assert {**row, "pulse": None} == plain and tracks.detail(track.id)["pulse"] == row["pulse"]
    json.dumps(tracks.overview())
    tracks.save(db.save_radar_tracks)                       # not stored with the radar
    tracks.use_pulse_places({track.id: {"refused": "too_little", "blocks": 1, "of": 6}})
    assert tracks.overview()[0]["pulse"] is None


@pytest.mark.parametrize("km, error_km, check", [(0.29, 0.11, False), (0.35, 0.2, False), (0.59, 0.15, True)])
def test_a_pin_the_pulses_contradict_is_to_be_checked(db, km, error_km, check):  # noqa: F811
    tracks, track = _saved_radar(db)
    tracks.set_pin(track.id, Pin(WEST[1], WEST[2]))
    tracks.use_pulse_places({track.id: by_pulses(WEST[1] + km / 111.2, WEST[2], error_km)})
    row = tracks.overview()[0]
    assert row["pulse"]["check_pin"] is check and row["place"]["source"] == "pin"


def test_the_pulse_places_are_read_every_ten_minutes_and_for_a_new_receiver_position(db, monkeypatch):  # noqa: F811
    import main

    tracks, track = _saved_radar(db)
    asked, clock = [], [100.0]
    monkeypatch.setattr(main, "radar_tracks", tracks)
    monkeypatch.setattr(main, "stats_db", db)
    monkeypatch.setattr(main, "_pulse_places_read", None)
    monkeypatch.setattr(main.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(db, "radar_pulse_places", lambda rx: asked.append(rx) or {track.id: by_pulses(49.36, 1.17)})
    monkeypatch.setattr(main.config, "RECEIVER_LAT", 51.0)
    monkeypatch.setattr(main.config, "RECEIVER_LON", 0.0)
    main._refresh_pulse_places()
    clock[0] += 599
    main._refresh_pulse_places()
    assert asked == [(51.0, 0.0)] and track.pulse is not None
    clock[0] += 1
    main._refresh_pulse_places()
    monkeypatch.setattr(main.config, "RECEIVER_LON", 0.5)
    main._refresh_pulse_places()
    assert asked == [(51.0, 0.0), (51.0, 0.0), (51.0, 0.5)]
    monkeypatch.setattr(main.config, "RECEIVER_LAT", None)
    main._refresh_pulse_places()
    assert len(asked) == 3 and track.pulse is None


@pytest.mark.parametrize("failed_before", [False, True])
def test_a_refresh_does_not_undo_the_switch(db, monkeypatch, failed_before):  # noqa: F811
    import threading

    import db as db_module
    import main
    from radar import api

    tracks, track, answers = pulse_timed(db)
    clock = [100.0]
    monkeypatch.setattr(api, "_tracks", tracks)
    monkeypatch.setattr(db_module, "stats_db", db)
    monkeypatch.setattr(main, "radar_tracks", tracks)
    monkeypatch.setattr(main, "stats_db", db)
    monkeypatch.setattr(main, "_pulse_places_read", None)
    monkeypatch.setattr(main.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(main.config, "RECEIVER_LAT", 51.0)
    monkeypatch.setattr(main.config, "RECEIVER_LON", 0.0)
    monkeypatch.setattr(db, "radar_pulse_places", lambda rx: answers)
    main._refresh_pulse_places()
    assert track.pulse_site is not None                             # on, as saved

    saved, turning = db.get_pulse_places_enabled, []

    def turned_off_right_after():
        was = saved()
        turning.append(threading.Thread(target=api.set_pulse_places_mode, args=[api.PulsePlacesPayload(enabled=False)]))
        turning[-1].start()
        turning[-1].join(0.3)
        return was

    monkeypatch.setattr(db, "get_pulse_places_enabled", turned_off_right_after)
    if failed_before:
        monkeypatch.setattr(main, "_pulse_places_read", None)       # the first read of the places failed
    clock[0] += 600
    main._refresh_pulse_places()
    turning[-1].join(5)
    assert not saved() and track.pulse is not None and track.pulse_site is None


def test_places_for_another_receiver_position_must_be_good_enough_anew(db):  # noqa: F811
    tracks, track, answers = pulse_timed(db)
    tracks.use_pulse_places(answers, True)
    poorer = {track.id: {**answers[track.id], "error_km": 0.45}}
    tracks.use_pulse_places(poorer)
    assert track.pulse_site is not None                             # held, by the same receiver position
    [change] = tracks.use_pulse_places(poorer, receiver_moved=True)
    assert track.pulse_site is None and change["to"] is None


def test_a_radar_on_another_code_leaves_the_place_of_its_old_pulses():
    tracks, old, _ = changed()
    old.recent = [f._replace(lat=f.lat + (-1) ** n * 0.006) for n, f in enumerate(old.recent)]
    at = old.place
    tracks.use_pulse_places({1: by_pulses(at[0] + 0.004, at[1], 0.05)}, True)
    assert old.pulse_site is not None
    assert len(follow(tracks)) == 1
    assert old.pulse is None and old.pulse_site is None and old.pulse_by is None and tracks.radar_lists()[39][0]["source"] == "fits"


def pulse_timed(db, *, pinned=False, km=0.54, error_km=0.12):  # noqa: F811
    """A radar whose fits scatter by 1 km, and what its pulses say: km north of its fits' place."""
    tracks = RadarTracks()
    for n in range(4):
        track = tracks.add(14, fit(WEST, 1000.0 + n, north_km=(-1) ** n))
    tracks.save(db.save_radar_tracks)
    if pinned:
        tracks.set_pin(track.id, Pin(WEST[1] + 1, WEST[2]))
    lat, lon = track.place
    return tracks, track, {track.id: by_pulses(lat + km / 111.2, lon, error_km)}


def test_a_radar_without_a_pin_stands_where_its_pulses_put_it_while_that_is_on(db):  # noqa: F811
    import json

    tracks, track, answers = pulse_timed(db)
    before = tracks.overview(), tracks.radar_lists(), tracks.origins({14: WEST[0]})
    assert tracks.use_pulse_places(answers) == []                   # off: shown only
    assert tracks.overview()[0]["pulse"]["used"] is None
    assert (tracks.radar_lists(), tracks.origins({14: WEST[0]})) == before[1:]
    changes = tracks.use_pulse_places(answers, True)
    at = answers[track.id]["lat"], answers[track.id]["lon"]
    assert [(c["radar"], c["from"], c["to"]) for c in changes] == [(track.id, None, at)]
    assert changes[0]["km"] == pytest.approx(0.54, abs=0.01)
    row = tracks.overview()[0]
    assert row["place"] == {"lat": at[0], "lon": at[1], "source": "pulses"} and row["pulse"]["used"] == list(at)
    json.dumps(row)
    listed = tracks.radar_lists()[14][0]
    assert (listed["lat"], listed["lon"], listed["source"]) == (round(at[0], 4), round(at[1], 4), "pulses")
    assert tracks.origins({14: WEST[0]})[14]["lat"] == at[0]
    assert (row["lat"], row["lon"]) == (before[0][0]["lat"], before[0][0]["lon"])           # its fits' place stays
    assert (track.site, track.join_km) == (RadarTrack.from_row(track.to_row()).site, track.join_km)
    tracks.set_pulses_in_use(False)
    assert (tracks.radar_lists(), tracks.origins({14: WEST[0]})) == before[1:]


def test_a_pin_comes_before_the_pulses(db):  # noqa: F811
    tracks, track, answers = pulse_timed(db, pinned=True)
    assert tracks.use_pulse_places(answers, True) == []
    assert tracks.overview()[0]["place"]["source"] == tracks.radar_lists()[14][0]["source"] == "pin"
    assert tracks.overview()[0]["pulse"]["used"] is None
    tracks.set_pin(track.id, None)
    assert tracks.overview()[0]["place"]["source"] == "pulses"      # at once, when the pin goes


def test_a_pulse_place_is_taken_when_good_held_when_steady_and_dropped_when_poor(db):  # noqa: F811
    tracks, track, answers = pulse_timed(db, error_km=0.31)
    assert track.spread_km == pytest.approx(1, abs=0.01)
    first = answers[track.id]

    def now(**changes):
        tracks.use_pulse_places({track.id: {**first, **changes}}, True)
        return track.pulse_site

    assert now() is None                                            # not known well enough
    at = now(error_km=0.29)
    assert at == (first["lat"], first["lon"])
    assert now(error_km=0.49, lat=first["lat"] + 0.09 / 111.2) == at    # less sure, and a small step
    assert now(lat=first["lat"] + 0.12 / 111.2) == (first["lat"] + 0.12 / 111.2, first["lon"])
    assert now(error_km=0.51) is None
    assert now(error_km=0.1) is not None
    assert tracks.use_pulse_places({track.id: {"refused": "moved", "blocks": 9, "of": 9}})[0]["to"] is None
    track.recent = [f._replace(lat=WEST[1]) for f in track.recent]
    assert now(error_km=0.1) is None                                # its fits agree better than that


def test_the_switch_for_pulse_places_is_saved_and_works_at_once(db, monkeypatch):  # noqa: F811
    import db as db_module
    from radar import api

    tracks, _, answers = pulse_timed(db)
    tracks.use_pulse_places(answers)
    monkeypatch.setattr(api, "_tracks", tracks)
    monkeypatch.setattr(db_module, "stats_db", db)
    assert api.get_pulse_places_mode() == {"enabled": True}
    for enabled, source in (True, "pulses"), (False, "fits"):
        assert api.set_pulse_places_mode(api.PulsePlacesPayload(enabled=enabled)) == {"enabled": enabled}
        assert api.get_pulse_places_mode() == {"enabled": enabled}
        assert asyncio.run(api.get_tracks())["tracks"][0]["place"]["source"] == source


def by_shared(lat, lon, error_km=0.12, **changes):
    return {"lat": lat, "lon": lon, "error_km": error_km, "blocks": 5, "pairs": 9000, "ts": 1000, "alike": None,
            "day_before": None, **changes}


def test_shared_pulses_place_a_radar_that_has_no_sequence(db):  # noqa: F811
    import json

    tracks, track, answers = pulse_timed(db)
    shared = {track.id: by_shared(answers[track.id]["lat"] + 0.3 / 111.2, answers[track.id]["lon"])}
    assert tracks.use_pulse_places({}, shared=shared) == []         # off: shown only
    row = tracks.overview()[0]["pulse"]
    assert (row["by"], row["used"]) == ("shared", None) and "day_before" not in row
    [change] = tracks.use_pulse_places({}, True, shared=shared)
    assert change["by"] == "shared" and change["km"] == pytest.approx(0.84, abs=0.01)
    row = tracks.overview()[0]
    assert row["place"]["source"] == tracks.radar_lists()[14][0]["source"] == "pulses"
    json.dumps(row)
    [change] = tracks.use_pulse_places(answers, shared=shared)      # a sequence comes first
    assert change["by"] == "sequence" and tracks.overview()[0]["pulse"]["by"] == "sequence"
    [change] = tracks.use_pulse_places({}, shared=shared)           # and when it goes, those take over
    assert change["by"] == "shared" and track.pulse_site == (shared[track.id]["lat"], shared[track.id]["lon"])
    [change] = tracks.set_pulses_in_use(False)
    assert change["by"] is None and tracks.overview()[0]["place"]["source"] == "fits"


def test_a_change_from_one_kind_to_the_other_needs_a_good_place_but_no_small_move(db):  # noqa: F811
    tracks, track, answers = pulse_timed(db)
    tracks.use_pulse_places(answers, True)
    at, lat, lon = track.pulse_site, answers[track.id]["lat"], answers[track.id]["lon"]
    assert tracks.use_pulse_places({}, shared={track.id: by_shared(lat + 0.05 / 111.2, lon)}) == []
    assert (track.pulse_site, track.pulse_by) == (at, "shared")
    assert tracks.use_pulse_places({}, shared={track.id: by_shared(lat, lon, 0.45)}) == []      # held
    tracks.use_pulse_places(answers, shared={track.id: by_shared(lat, lon, 0.45)})
    assert track.pulse_by == "sequence"
    tracks.use_pulse_places({}, shared={track.id: by_shared(lat, lon, 0.45)})
    assert track.pulse_site is None                                 # not good enough to be taken anew


@pytest.mark.parametrize("km, taken", [(14, True), (16, False)])
def test_shared_pulses_far_from_the_fits_are_not_used(db, km, taken):  # noqa: F811
    tracks, track, _ = pulse_timed(db)
    lat, lon = track.place
    tracks.use_pulse_places({}, True, shared={track.id: by_shared(lat + km / 111.2, lon)})
    assert (track.pulse_site is not None) is taken and (tracks.overview()[0]["pulse"] is not None) is taken


def test_shared_pulses_do_not_lead_a_radar_away_step_by_step(db):  # noqa: F811
    tracks, track, _ = pulse_timed(db)
    lat, lon = track.place
    for km in range(4, 40, 4):                                      # each step from where it was taken to stand
        tracks.use_pulse_places({}, True, shared={track.id: by_shared(lat + km / 111.2, lon)})
        assert (track.pulse_site is not None) is (km <= 15)


@pytest.mark.parametrize("apart_km, off_km, pinned_km, taken", [
    (100, 4, None, True), (100, 6, None, False), (50, 0.5, None, False), (100, 100, None, False),
    (50, 0.5, 100, True), (100, 0.5, 50, False)])
def test_with_a_look_alike_the_fits_must_bear_it_out(db, apart_km, off_km, pinned_km, taken):  # noqa: F811
    tracks, track, _ = pulse_timed(db)
    lat, lon = track.place
    for n in range(4):
        twin = tracks.add(14, fit(WEST, 2000.0 + n, north_km=apart_km + (-1) ** n))
    tracks.save(db.save_radar_tracks)
    assert twin is not track
    if pinned_km:
        tracks.set_pin(twin.id, Pin(lat + pinned_km / 111.2, lon))
    tracks.use_pulse_places({}, True, shared={track.id: by_shared(lat + off_km / 111.2, lon, alike=twin.id)})
    assert (track.pulse_site is not None) is taken


def test_a_look_alike_no_longer_listed_leaves_the_fits(db):  # noqa: F811
    tracks, track, answers = pulse_timed(db)
    place = answers[track.id]
    tracks.use_pulse_places({}, True, shared={track.id: by_shared(place["lat"], place["lon"], alike=99)})
    assert track.pulse_site is None


@pytest.mark.parametrize("before_km, since_km, check", [
    (None, None, False), (0.1, 0.6, False), (0.6, 0.1, False), (0.6, 0.6, True)])
def test_shared_pulses_doubt_a_pin_only_a_day_long(db, before_km, since_km, check):  # noqa: F811
    tracks, track = _saved_radar(db)
    tracks.set_pin(track.id, Pin(WEST[1], WEST[2]))
    before, since = (km and {"lat": WEST[1] + km / 111.2, "lon": WEST[2], "error_km": 0.2} for km in (before_km, since_km))
    tracks.use_pulse_places({}, shared={
        track.id: by_shared(WEST[1] + 0.58 / 111.2, WEST[2], 0.2, day_before=before, day_since=since)})
    row = tracks.overview()[0]
    assert row["pulse"]["check_pin"] is check and row["place"]["source"] == "pin" and row["pulse"]["used"] is None


def test_shared_places_are_read_only_while_they_are_recorded(db, monkeypatch):  # noqa: F811
    import main

    tracks, track, answers = pulse_timed(db)
    place = answers[track.id]
    monkeypatch.setattr(main, "radar_tracks", tracks)
    monkeypatch.setattr(main, "stats_db", db)
    monkeypatch.setattr(main.config, "RECEIVER_LAT", 51.0)
    monkeypatch.setattr(main.config, "RECEIVER_LON", 0.0)
    monkeypatch.setattr(db, "radar_pulse_places", lambda rx: {})
    monkeypatch.setattr(db, "radar_pair_places", lambda rx: {track.id: by_shared(place["lat"], place["lon"])})
    for recorded in (False, True, False):
        monkeypatch.setattr(main.config, "RECORD_PAIR_PLACES", recorded)
        monkeypatch.setattr(main, "_pulse_places_read", None)
        main._refresh_pulse_places()
        assert (track.pulse_site is not None) is recorded


def with_look_alike(db, apart_km=100):  # noqa: F811
    """A radar placed by the pulses it shares, and one that turns alike apart_km from it."""
    tracks, track, _ = pulse_timed(db)
    for n in range(4):
        twin = tracks.add(14, fit(WEST, 2000.0 + n, north_km=apart_km + (-1) ** n))
    tracks.save(db.save_radar_tracks)
    lat, lon = track.place
    return tracks, track, twin, {track.id: by_shared(lat + 0.5 / 111.2, lon, alike=twin.id)}


def test_a_look_alike_is_where_its_pulses_put_it_too(db):  # noqa: F811
    tracks, track, twin, shared = with_look_alike(db, 65)
    tracks.use_pulse_places({}, True, shared=shared)
    assert track.pulse_site is not None
    far, near = ({twin.id: by_pulses(track.place[0] + km / 111.2, track.place[1])} for km in (66, 55))
    tracks.use_pulse_places(far, shared=shared)
    assert track.pulse_site is not None and twin.pulse_site is not None
    tracks.use_pulse_places(near, shared=shared)                    # it moves in the round that looks at it
    assert track.pulse_site is None and twin.pulse_site is not None
    tracks.use_pulse_places(near, shared=shared)
    assert track.pulse_site is None


def test_a_pin_on_the_look_alike_counts_at_once(db):  # noqa: F811
    tracks, track, twin, shared = with_look_alike(db, 50)
    lat, lon = track.place
    tracks.use_pulse_places({}, True, shared=shared)
    assert track.pulse_site is None
    tracks.set_pin(twin.id, Pin(lat + 100 / 111.2, lon))
    assert track.pulse_site is not None
    tracks.set_pin(twin.id, None)
    assert track.pulse_site is None and tracks.overview()[0]["pulse"] is None


def test_shared_pulses_of_the_code_it_had_before_are_not_its_own():
    tracks, old, _ = changed()
    old.recent = [f._replace(lat=f.lat + (-1) ** n * 0.006) for n, f in enumerate(old.recent)]
    at = old.place
    said = {1: by_shared(at[0] + 0.004, at[1], 0.05, code=old.iid)}
    tracks.use_pulse_places({}, True, shared=said)
    assert old.pulse_by == "shared"
    assert len(follow(tracks)) == 1
    assert old.shared is None and old.pulse_site is None
    tracks.use_pulse_places({}, shared=said)                        # as saved, the change of code not yet
    assert old.shared is None and old.pulse_site is None


def test_places_read_while_the_receiver_is_moved_are_not_used(db, monkeypatch):  # noqa: F811
    import main

    tracks, track, answers = pulse_timed(db)
    monkeypatch.setattr(main, "radar_tracks", tracks)
    monkeypatch.setattr(main, "stats_db", db)
    monkeypatch.setattr(main, "_pulse_places_read", None)
    monkeypatch.setattr(main.config, "RECORD_PAIR_PLACES", False)
    monkeypatch.setattr(main.config, "RECEIVER_LAT", 51.0)
    monkeypatch.setattr(main.config, "RECEIVER_LON", 0.0)

    def moved_meanwhile(receiver):
        main.config.RECEIVER_LON = 0.5
        return answers if receiver == (51.0, 0.0) else {}
    monkeypatch.setattr(db, "radar_pulse_places", moved_meanwhile)
    main._refresh_pulse_places()
    assert track.pulse is None and main._pulse_places_read is None
    main._refresh_pulse_places()
    assert main._pulse_places_read[1] == (51.0, 0.5) and track.pulse is None


def test_every_radar_that_turns_alike_counts_not_only_the_one_named(db):  # noqa: F811
    tracks, track, twin, shared = with_look_alike(db)
    tracks.use_pulse_places({}, True, shared=shared)
    assert track.pulse_site is not None
    for n in range(4):
        near = tracks.add(14, fit(WEST, 3000.0 + n, north_km=40 + (-1) ** n))
    near.held = False                                               # not a copy
    assert near not in (track, twin) and near.confirmed
    tracks.use_pulse_places({}, shared=shared)
    assert track.pulse_site is None
    tracks.use_pulse_places({}, shared={track.id: {**shared[track.id], "alike": None}})
    assert track.pulse_site is None                                 # nor when the blocks named none


def test_a_shared_place_goes_at_once_when_the_fits_leave_it(db):  # noqa: F811
    tracks, track, answers = pulse_timed(db)
    place = answers[track.id]
    tracks.use_pulse_places({}, True, shared={track.id: by_shared(place["lat"], place["lon"])})
    lat, lon = track.place
    [change] = tracks.use_centres([{"id": track.id, "n": 99, "positions": {"infoWeighted": [lat - 20 / 111.2, lon]}}])
    assert change["to"] is None and tracks.radar_lists()[14][0]["source"] == "fits"


def test_blocks_of_another_turn_are_not_this_radars(db):  # noqa: F811
    tracks, track, answers = pulse_timed(db)
    place = answers[track.id]
    for off, taken in (0.004, True), (0.006, False):
        said = by_shared(place["lat"], place["lon"], turn_s=track.period_s * (1 + off))
        tracks.use_pulse_places({}, True, shared={track.id: said})
        assert (track.pulse_site is not None) is taken


def test_shared_places_that_fail_leave_those_by_sequence(db, monkeypatch):  # noqa: F811
    import main

    tracks, track, answers = pulse_timed(db)
    monkeypatch.setattr(main, "radar_tracks", tracks)
    monkeypatch.setattr(main, "stats_db", db)
    monkeypatch.setattr(main, "_pulse_places_read", None)
    monkeypatch.setattr(main.config, "RECORD_PAIR_PLACES", True)
    monkeypatch.setattr(main.config, "RECEIVER_LAT", 51.0)
    monkeypatch.setattr(main.config, "RECEIVER_LON", 0.0)
    said = {track.id: by_shared(answers[track.id]["lat"], answers[track.id]["lon"])}
    tracks.use_pulse_places({}, shared=said)

    def fails(receiver):
        raise ValueError
    monkeypatch.setattr(db, "radar_pulse_places", lambda rx: answers)
    monkeypatch.setattr(db, "radar_pair_places", fails)
    main._refresh_pulse_places()
    assert track.pulse_by == "sequence" and track.shared is not None  # and those known before stay


def test_a_tentative_radar_of_another_turn_does_not_bar_a_shared_place(db):  # noqa: F811
    tracks, track, answers = pulse_timed(db)
    place = answers[track.id]
    tracks.add(14, fit(WEST, 4000.0, north_km=10, period=1.7))      # not saved yet: no id
    tracks.use_pulse_places({}, True, shared={track.id: by_shared(place["lat"], place["lon"])})
    assert track.pulse_site is not None


def test_a_radar_named_by_older_blocks_counts_too(db):  # noqa: F811
    tracks, track, twin, shared = with_look_alike(db, 40)
    said = {**shared[track.id], "alike": None, "named": [twin.id]}
    twin.iid = 15                                                   # listed on another code since
    tracks.use_pulse_places({}, True, shared={track.id: said})
    assert track.pulse_site is None


@pytest.mark.parametrize("code, km", [(14, 4), (15, 8)])           # it may go further once on another code
def test_two_look_alikes_are_weighed_the_same_in_any_order(db, code, km):  # noqa: F811
    for turned in False, True:
        tracks, track, twin, shared = with_look_alike(db, 62)
        if turned:
            tracks._tracks.reverse()
        lat, lon = twin.place
        twin.iid = code
        toward = by_shared(lat - km / 111.2, lon, alike=track.id if code == 14 else None, code=code)
        tracks.use_pulse_places({}, True, shared={**shared, twin.id: toward})
        assert track.pulse_site is None                             # 58 km from where the other may stand

"""Faults in the list of radars found by the review of 26 Dec 2026."""

import asyncio
import inspect
import threading
from typing import Annotated

import pytest
from pydantic import TypeAdapter, ValidationError

from radar import api, fit_comparison
from radar.activity import CodeActivity
from radar.code_models import CodeModels
from radar.tracks import _MODEL_MIN_FITS, Fit, Pin, RadarListUpdates, RadarTracks, code_pin_changes
from tests.test_db import db  # noqa: F401
from tests.test_radar_tracks import EAST, WEST, confirmed


def add(tracks, iid, count, *, lat=50.0, lon=1.0, ts=1000.0, step=10.0, **more):
    for n in range(count):
        track = tracks.add(iid, Fit(ts + n * step, 4.0, lat, lon, 1000, **more))
    return track


def halves(db):
    """A radar listed twice, 0.15 degrees apart: 3 fits stored and 10 not saved yet."""
    tracks = RadarTracks()
    a = add(tracks, 7, 3, lon=0.0)
    b = add(tracks, 7, 6, lat=50.15, lon=0.0, ts=1005.0)
    tracks.save(db.save_radar_tracks)
    add(tracks, 7, 4, lat=50.15, lon=0.0, ts=1100.0)
    return tracks, a, b


def stored(db, track_id):
    return [tuple(r) for r in db._connect().execute(
        "SELECT seq, n, lat FROM radar_fit_comparison WHERE track_id=? ORDER BY seq", (track_id,))]


def test_joined_radars_keep_both_ones_fits(db):  # noqa: F811
    tracks, a, b = halves(db)
    for now in (2000.0, 2700.0):
        merges = tracks.merge_splits(now)
    assert merges[0]["kept"] == a.id and merges[0]["gone_fits"] == 10
    late = Fit(3000.0, 4.0, 50.15, 0.0, 1000)
    tracks.add(7, late)  # before the save: its number is already the joined radar's

    def fails(rows, dropped):
        raise OSError("locked")
    with pytest.raises(OSError):
        tracks.save(fails)
    tracks.save(db.save_radar_tracks)
    tracks.use_centres(db.radar_estimated_positions())

    rows = stored(db, a.id)
    assert [r[0] for r in rows] == [r[1] for r in rows] == list(range(1, 15)) and a.fits == 14
    assert [r[2] for r in rows[:4]] == [50.0, 50.15, 50.0, 50.15], "in the order heard"
    assert stored(db, b.id) == []
    assert a.place[0] > 50.1, "placed by all of them, not by its own three"
    tracks.add(7, late)
    tracks.save(db.save_radar_tracks)
    assert stored(db, a.id)[-1][:2] == (15, 15)
    # Nothing is left to do again, and a restart gives the same.
    assert not a._joined and stored(db, a.id)[:14] == rows


def test_joined_radars_keep_their_old_fits_too(db):  # noqa: F811
    tracks, a, b = halves(db)
    tracks.save(db.save_radar_tracks)
    with db._connect() as conn:
        conn.execute("""INSERT INTO radar_fit_old SELECT track_id, model, seq, ts, lat, lon, 4.0, 1000, NULL, NULL
                        FROM radar_fit_comparison WHERE track_id=? AND seq<=4""".replace(
            "4.0, 1000, NULL, NULL", ", ".join("NULL" for _ in fit_comparison.EVIDENCE_FIELDS)), (b.id,))
        conn.execute("DELETE FROM radar_fit_comparison WHERE track_id=? AND seq<=4", (b.id,))
    for now in (2000.0, 2700.0):
        tracks.merge_splits(now)
    tracks.save(db.save_radar_tracks)
    assert stored(db, a.id)[-1][:2] == (13, 13)
    assert db._connect().execute("SELECT count(*) FROM radar_fit_old WHERE track_id=?", (a.id,)).fetchone()[0] == 4


def test_a_radar_on_the_180th_meridian_is_one_radar():
    tracks = RadarTracks()
    for n, lon in enumerate((179.99, -179.99, 179.98)):
        track = tracks.add(5, Fit(1000.0 + n, 4.0, 0.0, lon, 100))
    assert track.fits == 3 and track.site == (0.0, pytest.approx(179.99))
    track.id = 1
    assert max(abs(f["east_km"]) for f in tracks.detail(1)["recent"]) < 3
    tracks.add(5, Fit(1010.0, 4.0, 0.0, -179.98, 100))
    tracks.add(5, Fit(1011.0, 4.0, 0.0, -179.97, 100))
    assert track.site[1] == pytest.approx(-179.99)


@pytest.fixture
def pins(monkeypatch):
    """main.py's pin copies with a stored code pin near both radars of code 14, so given to neither."""
    import main

    tracks, state, rows = RadarTracks(), CodeModels(), {}
    west, near = confirmed(tracks, 14, WEST), confirmed(tracks, 14, (WEST[0] + 0.001, WEST[1] + 0.15, WEST[2]))
    west.id, near.id = 1, 2
    state.load([{"iid": 14, "manual_lat": WEST[1], "manual_lon": WEST[2], "manual_note": "old"}])
    monkeypatch.setattr(main, "radar_tracks", tracks)
    monkeypatch.setattr(main, "code_models", state)
    monkeypatch.setattr(main.stats_db, "save_radar_tracks", lambda saved, dropped: [row["id"] for row in saved])
    monkeypatch.setattr(main.stats_db, "set_radar_iid_pin", lambda iid, lat, *_: rows.__setitem__(iid, lat))
    monkeypatch.setattr(main, "_code_pins_ready", False)
    monkeypatch.setattr(main, "_code_pins_kept", set())
    asyncio.run(main._adopt_code_pins())
    monkeypatch.setattr(api, "_tracks", tracks)
    monkeypatch.setattr(api, "_on_pins_changed", main._refresh_code_pins)
    main.test_rows = rows
    yield main
    del main.test_rows


def test_an_old_code_pin_goes_when_the_operator_edits_its_code(pins):
    assert pins._code_pins_kept == {14} and pins._refresh_code_pins() == 0
    asyncio.run(api.delete_track_pin(1))
    assert pins.test_rows == {14: None} and pins.code_models.get(14).manual_lat is None


def test_a_pin_copy_that_could_not_be_written_is_tried_again(pins, monkeypatch):
    write = pins.stats_db.set_radar_iid_pin

    def fails(*_):
        raise OSError("locked")
    monkeypatch.setattr(pins.stats_db, "set_radar_iid_pin", fails)
    assert asyncio.run(api.delete_track_pin(1)) == {"id": 1, "persisted": False}
    monkeypatch.setattr(pins.stats_db, "set_radar_iid_pin", write)
    assert pins._refresh_code_pins() == 1 and pins.test_rows == {14: None}
    assert asyncio.run(api.delete_track_pin(1))["persisted"]


def test_a_code_never_stored_gets_its_radars_pin():
    pin = Pin(1.0, 2.0)
    assert code_pin_changes({}, {7: pin, 8: pin}, keep={8}) == {7: pin}


def test_pinning_a_copy_ends_its_being_a_copy():
    tracks = RadarTracks()
    source, copy = add(tracks, 6, 9), add(tracks, 7, 3, lat=50.15)
    source.id, copy.id = 6, 7
    for change in (lambda: tracks.set_pin(7, None), lambda: tracks.add(6, Fit(2000.0, 4.02, 50.0, 1.0, 1000))):
        tracks._copies = {7: 6}
        assert 7 not in tracks.radar_lists()
        change()
        tracks.watch_copies(3000.0)
        assert 7 in tracks.radar_lists() and not tracks._copies
        source.recent = source.recent[:-1]


def test_a_worker_that_kept_running_is_told_which_codes_have_radars(monkeypatch):
    import main
    tracks = RadarTracks()
    confirmed(tracks, 14, EAST).id = 1
    tracks.add(20, Fit(1000.0, 6.0, 50.0, 1.0, 100))
    monkeypatch.setattr(main, "radar_lists", RadarListUpdates(tracks))
    assert main._radar_core_client.verified_model_configs()["RADAR_CODES"] == [14, 20]


def test_no_second_list_is_begun_when_the_first_cannot_be_read(monkeypatch, db):  # noqa: F811
    import main
    saved = RadarTracks()
    add(saved, 7, 3).pin = Pin(50.0, 1.0, "mast")
    saved.save(db.save_radar_tracks)

    tracks = RadarTracks()
    monkeypatch.setattr(main, "radar_tracks", tracks)
    monkeypatch.setattr(main, "code_models", CodeModels())
    monkeypatch.setattr(main, "stats_db", db)
    load = db.load_radar_tracks

    def fails():
        raise OSError("locked")
    monkeypatch.setattr(db, "load_radar_tracks", fails)
    asyncio.run(main._load_radars())
    assert tracks.held and add(tracks, 7, 3) is None and tracks.snapshot() == []
    monkeypatch.setattr(db, "load_radar_tracks", load)
    asyncio.run(main._load_radars())
    add(tracks, 7, 1, ts=2000.0)
    assert [(t["id"], t["fits"], t["pin_note"]) for t in tracks.snapshot()] == [(1, 4, "mast")]


@pytest.mark.parametrize("text", ["[", "[]", "null", "[[1]]", '[["a","b","c","d",1]]'])
def test_one_radar_with_unreadable_fits_is_kept_at_its_place(text):
    tracks = RadarTracks()
    good, bad = add(tracks, 7, 3), add(tracks, 8, 3)
    good.id, bad.id = 1, 2
    bad.pin = Pin(50.0, 1.0)
    later = RadarTracks()
    later.load([good.to_row(), {**bad.to_row(), "recent_fits": text}])
    assert later.radar_lists().keys() == {7, 8}
    assert add(later, 8, 1, ts=2000.0).id == 2


def test_no_pin_warning_while_the_place_comes_from_a_new_model():
    tracks = RadarTracks()
    track = add(tracks, 7, 20, loss_s=0.001, model=1)
    track.id, track.pin = 1, Pin(50.0, 1.0)

    def warned():
        assert tracks.overview()[0]["pin"]["fits_elsewhere"] == tracks.detail(1)["pin"]["fits_elsewhere"]
        return tracks.detail(1)["pin"]["fits_elsewhere"]
    track.centre = (50.08, 1.0)
    assert warned()
    add(tracks, 7, 3, lat=50.08, ts=2000.0, loss_s=0.1, model=2)
    assert not warned()
    add(tracks, 7, _MODEL_MIN_FITS, lat=50.08, ts=3000.0, loss_s=0.001, model=2)
    assert warned()


@pytest.mark.parametrize("radar", [0, 2**63])
def test_an_impossible_radar_in_the_events_filter_is_refused(radar):
    limits = inspect.signature(api.get_radar_events).parameters["radar"].default
    with pytest.raises(ValidationError):
        TypeAdapter(Annotated[int, *limits.metadata]).validate_python(radar)


def test_a_slow_reader_does_not_drop_a_newer_minute():
    now, reading, resume = [59.999], threading.Event(), threading.Event()

    def clock():
        t = now[0]
        if threading.current_thread() is reader:
            reading.set()
            resume.wait(1)
        return t
    reader = None
    activity = CodeActivity(clock)
    reader = threading.Thread(target=activity.summary)
    reader.start()
    reading.wait(5)
    now[0] = 60.001
    adder = threading.Thread(target=activity.add, args=([(0, 7, "ABCDEF")],))
    adder.start()
    adder.join(0.2)
    resume.set()
    adder.join(5), reader.join(5)
    assert activity.summary()[7]["aircraft"] == 1

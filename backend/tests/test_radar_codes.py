"""The codes table: what each code hears, which radars it has, and its timing; and one radar's detail."""

import asyncio

import pytest

from radar.activity import WINDOW_MIN, CodeActivity
from radar.codes import summarise_codes
from radar.tracks import Fit, Pin, RadarTracks


class Clock:
    def __init__(self, t):
        self.t = t

    def __call__(self):
        return self.t


def replies(iid, icaos):
    return [(0, iid, icao, -20.0) for icao in icaos]


def test_replies_and_aircraft_are_counted_per_code_over_the_window():
    clock = Clock(6000.0)  # the start of a minute
    activity = CodeActivity(clock)
    activity.add(replies(14, ["a", "b", "a"]) + replies(0, ["c"]) + replies(2, ["a"]))
    clock.t += 60
    activity.add(replies(14, ["c"]))
    clock.t += 60

    summary = activity.summary()
    assert set(summary) == {2, 14}, "code 0 is not a radar"
    assert summary[14] == {"replies_per_min": 2.0, "aircraft": 3, "last_heard": 6060.0}
    assert summary[2]["replies_per_min"] == 0.5


def test_quiet_minutes_lower_the_rate_and_old_ones_drop_out():
    clock = Clock(6000.0)
    activity = CodeActivity(clock)
    activity.add(replies(14, ["a"] * 30))
    clock.t += 3 * 60  # three minutes with nothing at all
    assert activity.summary()[14]["replies_per_min"] == 10.0
    clock.t += WINDOW_MIN * 60
    assert activity.summary() == {}


def radar(iid, number, *, confirmed=True, pin=None, last_seen=1000.0, id=None, spacing=None, sync=None):
    return {
        "id": id, "iid": iid, "number": number, "confirmed": confirmed,
        "pin": pin, "last_seen": last_seen, "fingerprint": None if spacing is None else {"spacing_ms": spacing},
        "sync": sync,
    }


def test_each_code_summarises_its_radars_and_their_syncs():
    radars = [
        radar(14, 1, id=1, pin={"agrees": True}, last_seen=900.0, spacing=6.45, sync={"present": True, "usable": False, "holdover": True}),
        radar(14, 2, id=2, pin={"agrees": False}, last_seen=1200.0,
              sync={"present": True, "usable": True, "sync_frames": 0, "rejected_frames": 0, "bursts": 0, "sync_model": None}),
        radar(14, None, confirmed=False, last_seen=1300.0, spacing=2.66),
        radar(20, 1, id=3),
    ]
    unresolvable = {33: "too few replies"}
    activity = {14: {"replies_per_min": 120.0, "aircraft": 9, "last_heard": 5.0}, 41: {"replies_per_min": 1.0, "aircraft": 1, "last_heard": 4.0}}

    rows = {row["iid"]: row for row in summarise_codes(activity, radars, unresolvable)}

    assert list(rows) == [14, 20, 33, 41]
    assert rows[14] == {
        "iid": 14, "replies_per_min": 120.0, "aircraft": 9, "last_heard": 5.0,
        "radars": 2, "tentative": 1, "pinned": 2, "pin_checked": 1, "last_fit": 1300.0,
        "unresolvable_reason": None, "search": None,
        "radar_syncs": [
            {"id": 1, "number": 1, "state": "holdover", "sync_frames": None, "rejected_frames": None, "bursts": None, "sync_model": None},
            # Review 23.4: the counts come with the state from one report, here a reset just after it locked.
            {"id": 2, "number": 2, "state": "synced", "sync_frames": 0, "rejected_frames": 0, "bursts": 0, "sync_model": None},
        ],
        "spacings": [{"id": 1, "number": 1, "spacing_ms": 6.45}],
    }
    assert rows[20]["radar_syncs"] == [  # no sync from the worker
        {"id": 3, "number": 1, "state": "none", "sync_frames": None, "rejected_frames": None, "bursts": None, "sync_model": None},
    ]
    # A code has no sync of its own.
    assert "timing" not in rows[20] and "timing_follows" not in rows[20] and rows[20]["replies_per_min"] is None
    assert (rows[33]["radar_syncs"], rows[33]["unresolvable_reason"], rows[33]["last_fit"]) == ([], "too few replies", None)
    assert rows[41]["radars"] == 0


def test_a_radars_detail_places_its_fits_around_its_pin():
    tracks = RadarTracks()
    for n, north in enumerate((0.0, 1.0, 2.0)):
        tracks.add(14, Fit(1000.0 + n, 4.0, 51.0 + north / 111.2, 1.0, 1500 + n))
    tracks._tracks[0].id = 7
    row = tracks.detail(7)
    assert row["relative_to"] == "place" and row["pin"] is None
    assert [round(fit["north_km"], 3) for fit in row["recent"]] == [-1.0, 0.0, 1.0]
    assert row["recent"][0]["bursts"] == 1500 and "recent_fits" not in row

    assert row["fingerprint"] is None
    tracks.on_fingerprint({
        "i": 14, "p": 4.0, "sp": 7.09, "ex": 0.9, "pk": [], "ps": [], "n": 900, "g": 2000, "rm": 4.0, "du": 20.0, "ts": 1003.0,
    })
    assert tracks.detail(7)["fingerprint"]["spacing_ms"] == 7.09

    tracks.set_pin(7, Pin(51.0, 1.0 - 2 / 70.0, "mast"))  # about 2 km west
    row = tracks.detail(7)
    assert row["relative_to"] == "pin" and row["pin"]["note"] == "mast"
    assert row["place_offset"]["east_km"] == pytest.approx(2.0, abs=0.05)
    assert row["recent"][1]["distance_km"] == pytest.approx(row["pin"]["distance_km"])
    assert tracks.detail(99) is None


def test_the_routes_serve_a_radar_and_the_codes(monkeypatch):
    from fastapi import HTTPException
    from radar import api
    from radar.code_models import CodeModels

    tracks, state, clock = RadarTracks(), CodeModels(), Clock(6000.0)
    for n in range(3):
        tracks.add(14, Fit(1000.0 + n, 4.0, 51.0, 1.0, 1500))
    tracks._tracks[0].id = 7
    state.load([{"iid": 14}, {"iid": 52, "unresolvable_reason": "no coherent bursts"}])
    activity = CodeActivity(clock)
    activity.add(replies(14, ["a", "b"]))
    clock.t += 60
    monkeypatch.setattr(api, "_state", state)
    monkeypatch.setattr(api, "_tracks", tracks)
    monkeypatch.setattr(api, "_code_activity", activity)

    detail = asyncio.run(api.get_track(7))
    assert (detail["id"], len(detail["recent"])) == (7, 3) and "timing" not in detail
    with pytest.raises(HTTPException):
        asyncio.run(api.get_track(8))
    (code,) = [row for row in asyncio.run(api.get_codes())["codes"] if row["iid"] == 14]
    assert (code["radars"], code["aircraft"], code["replies_per_min"]) == (1, 2, 2.0)
    # A code marked unresolvable is listed with its reason, from its stored model, even if not heard.
    marked = {row["iid"]: row for row in asyncio.run(api.get_codes())["codes"]}
    assert (marked[14]["unresolvable_reason"], marked[52]["unresolvable_reason"]) == (None, "no coherent bursts")


def test_activity_buckets_late_observations_without_refreshing_last_heard():
    clock = Clock(6305.0)
    activity = CodeActivity(clock)
    activity.add(replies(14, ["new"]), observed_at=[6300.0])
    activity.add(replies(14, ["late"]) + replies(7, ["expired"]), observed_at=[6120.0, 5980.0])
    summary = activity.summary()
    assert set(summary) == {14}
    assert (summary[14]["last_heard"], summary[14]["aircraft"]) == (6300.0, 2)
    clock.t = 6480.0  # delayed observation is now outside the retained minutes
    assert activity.summary()[14]["aircraft"] == 1

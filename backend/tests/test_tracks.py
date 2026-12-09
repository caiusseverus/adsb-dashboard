import track_store
import tracks


def record(store, icao, ts):
    store.record(icao, 90.0, 25.0, 30_000, 51.0, -1.0, False, False, False, False, now=ts)


def test_updates_advance_cursor_and_report_expiration(monkeypatch):
    now = 10_000
    monkeypatch.setattr(track_store.time, "time", lambda: now)
    store = track_store.TrackStore()
    record(store, "AA0001", now - 1800)
    record(store, "AA0001", now - 5)
    record(store, "AA0002", now - 5)
    first = store.get_track_updates()
    assert first["reset"] is True
    assert first["first_sequences"] == {"AA0001": 1, "AA0002": 3}
    assert [p["seq"] for p in first["tracks"]["AA0001"]] == [1, 2]

    now += 5
    record(store, "AA0001", now)
    store.expire({"AA0001"})
    update = store.get_track_updates(first["cursor"])
    assert update["reset"] is False
    assert update["first_sequences"] == {"AA0001": 2}
    assert [p["seq"] for p in update["tracks"]["AA0001"]] == [4]
    assert store.get_track_updates(update["cursor"])["tracks"] == {}


def test_updates_after_expire_and_reappearance_use_new_first_sequence(monkeypatch):
    now = 10_000
    monkeypatch.setattr(track_store.time, "time", lambda: now)
    store = track_store.TrackStore()
    record(store, "AA0001", now)
    first = store.get_track_updates()
    store.expire(set())
    now += 5
    record(store, "AA0001", now)
    update = store.get_track_updates(first["cursor"])
    assert update["first_sequences"] == {"AA0001": 2}
    assert update["tracks"]["AA0001"][0]["seq"] == 2


def test_updates_preserve_deque_limit_and_retry_the_same_cursor(monkeypatch):
    now = 10_000
    monkeypatch.setattr(track_store.time, "time", lambda: now)
    store = track_store.TrackStore()
    for offset in range(-1800, 0, 5):
        record(store, "AA0001", now + offset)
    first = store.get_track_updates()
    assert len(first["tracks"]["AA0001"]) == 360

    record(store, "AA0001", now)
    update = store.get_track_updates(first["cursor"])
    assert update["first_sequences"] == {"AA0001": 2}
    assert [point["seq"] for point in update["tracks"]["AA0001"]] == [361]
    assert store.get_track_updates(first["cursor"]) == update


def test_update_route_resets_on_new_store_and_keeps_legacy_shape(monkeypatch):
    now = 10_000
    monkeypatch.setattr(track_store.time, "time", lambda: now)
    old = track_store.TrackStore()
    record(old, "AA0001", now)
    old_cursor = old.get_track_updates()["cursor"]

    store = track_store.TrackStore()
    record(store, "AA0001", now)
    record(store, "AA0002", now)
    monkeypatch.setattr(tracks, "_track_store", store)
    result = tracks.get_track_updates(cursor=old_cursor, icao="aa0001")
    legacy = tracks.get_tracks()

    assert result["reset"] is True
    assert set(result["tracks"]) == {"AA0001"}
    assert set(legacy) == {"AA0001", "AA0002"}
    point = result["tracks"]["AA0001"][0]
    assert point.pop("seq") == 1
    assert point == legacy["AA0001"][0]

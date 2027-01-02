"""Integrity and matching checks for the private Mode A/C catalogue."""
import json
import os
import stat

import pytest

import config
from mode_ac import api
from mode_ac.catalog import Catalog, MAX_SITES

RX = (51, 0)
BASE = dict(lat=49.04, lon=1.23, period_s=4.624, last_seen=100, aircraft=52)
SPACED = dict(BASE, method="spacing-v1", spacings_ms=[7.145, 14.285])


@pytest.mark.parametrize("payload", [
    b"", bytes(200), b"[]", b"{}", b'{"tracks": {}, "next": 2}',
    b'{"tracks": [{"id":"ac-1"}], "next": 2}', b'{"tracks":[],"next":null}',
])
@pytest.mark.parametrize("reader_first", [True, False])
def test_corruption_kept_and_page_and_merge_recover(tmp_path, monkeypatch, caplog, payload, reader_first):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    catalog = Catalog(tmp_path)
    catalog.path.write_bytes(payload)
    if reader_first:
        assert api.overview()["tracks"] == []
    catalog.merge([BASE], RX, (0, 1800))
    assert api.overview()["tracks"][0]["lat"] == BASE["lat"]
    saved, = tmp_path.glob("mode-ac-sites.json.corrupt-*")
    assert saved.read_bytes() == payload
    assert str(saved) in caplog.text


def test_write_syncs_file_before_replacement_and_directory_after(tmp_path, monkeypatch):
    events = []
    replace = os.replace

    def save(src, dst):
        events.append("replace")
        replace(src, dst)

    monkeypatch.setattr(os, "replace", save)
    monkeypatch.setattr(os, "fsync", lambda fd: events.append(
        "directory" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file"))
    catalog = Catalog(tmp_path)
    catalog.merge([BASE], RX)
    assert events == ["file", "replace", "directory"]


def test_failed_write_leaves_original_pin_usable(tmp_path, monkeypatch):
    catalog = Catalog(tmp_path)
    catalog.merge([BASE], RX)
    catalog.pin("ac-1", 52, 2, "pin")

    def fail(fd):
        raise OSError("failed flush")

    monkeypatch.setattr(os, "fsync", fail)
    with pytest.raises(OSError):
        catalog.pin("ac-1", 53, 3, "changed")
    assert catalog.tracks()[0]["pin_note"] == "pin"
    assert not catalog.path.with_suffix(".tmp").exists()


def test_daytime_changes_and_distant_period_gate(tmp_path):
    catalog = Catalog(tmp_path)
    # Four Évreux observations, including the largest period change.
    for j, (lat, lon, period) in enumerate([
        (49.04149, 1.23857, 4.623887),
        (49.02937, 1.23458, 4.641740),
        (49.03370, 1.22276, 4.633695),
        (49.03065, 1.21608, 4.623856),
    ]):
        catalog.merge([dict(BASE, lat=lat, lon=lon, period_s=period, last_seen=j*7200)], RX)
    track, = catalog.tracks()
    assert len(track["history"]) == 4
    catalog.merge([dict(BASE, lat=49.08, period_s=4.635)], RX)
    assert len(catalog.tracks()) == 2


@pytest.mark.parametrize("pins", [(), ("ac-2",), ("ac-1", "ac-2")])
def test_migrate_only_unambiguous_legacy_split(tmp_path, pins):
    catalog = Catalog(tmp_path)
    old = dict(BASE, period_s=4.633695)
    recent = dict(BASE, period_s=4.623856, last_seen=8000)
    catalog.merge([old, recent], RX)
    for key in pins:
        catalog.pin(key, 50, 2, key)
    data = json.loads(catalog.path.read_text())
    del data["version"]
    catalog.path.write_text(json.dumps(data))
    catalog.merge([dict(BASE, lat=51)], RX)
    sites = catalog.tracks()[:-1]
    assert [s["pin_note"] for s in sites if s["pin_lat"]] == list(pins)
    assert len(sites) == max(1, len(pins))
    if len(sites) == 1:
        assert [r["last_seen"] for r in sites[0]["history"]] == [8000, 100]


def test_close_simultaneous_heads_survive_restarts(tmp_path):
    fits = [BASE, dict(BASE, period_s=4.634, lat=49.041)]
    Catalog(tmp_path).merge(fits, RX)
    catalog = Catalog(tmp_path)
    catalog.merge(fits[::-1], RX)
    assert [s["period_s"] for s in catalog.tracks()] == [r["period_s"] for r in fits]


def test_expire_only_single_unpinned_observations(tmp_path):
    catalog = Catalog(tmp_path)
    catalog.merge([BASE, dict(BASE, lon=3), dict(BASE, lon=4)], RX)
    catalog.pin("ac-1", 50, 2)
    catalog.merge([dict(BASE, lon=3, last_seen=8000)], RX)
    catalog.merge([dict(BASE, lon=6, last_seen=31*86400)], RX)
    assert [s["id"] for s in catalog.tracks()] == ["ac-1", "ac-2", "ac-4"]


def test_spacing_adds_metadata_without_replacing_rotation_or_shadow(tmp_path):
    catalog = Catalog(tmp_path)
    catalog.merge([BASE], RX, (0, 1800))
    before = catalog.tracks()[0]
    shadow = tmp_path / "mode-ac-shadow.json"
    payload = shadow.read_bytes()
    catalog.merge([dict(SPACED, lat=49.041), dict(SPACED, lon=3)], RX, (0, 1800))
    site, extra = catalog.tracks()
    assert all(site[k] == v for k, v in before.items())
    assert site["spacings_ms"] == SPACED["spacings_ms"]
    assert extra["method"] == "spacing-v1"
    assert shadow.read_bytes() == payload
    catalog.pin(extra["id"], 50, 2, "kept")
    catalog.merge([dict(BASE, lon=3)], RX, (0, 1800))
    extra = catalog.tracks()[1]
    assert extra["method"] == "pulse5-v1"
    assert extra["pin_note"] == "kept" and len(extra["history"]) == 1


def test_spacing_cannot_displace_rotation_at_capacity(tmp_path):
    catalog = Catalog(tmp_path)
    catalog.merge([dict(BASE, lon=i) for i in range(MAX_SITES)], RX)
    before = catalog.tracks()
    catalog.merge([dict(SPACED, lon=100)], RX)
    assert catalog.tracks() == before

"""Each radar's own timing, kept for the radar page (stage 4b-2)."""
import sys
import asyncio
import json
import shutil
import subprocess
from pathlib import Path

import msgpack
import pytest
from fastapi import HTTPException

import radar.api as radar_api
from radar.radar_timing import BURST_WINDOW_S, HISTORY_S, MAX_FRAMES, SYNC_KEEP_EVERY_S, RadarTiming
from radar.tracks import RadarTracks, _radar_sync
from radar_core import protocol as P
from radar_core.client import RadarCoreClient
from tests.test_radar_tracks import EAST, WEST, confirmed, radar_sync


class Clock:
    def __init__(self, now=1000.0):
        self.now = now

    def __call__(self):
        return self.now


def burst(icao, route, *lanes, cu=5e6):
    return {"t": P.MSG_BURST_FIRED, "i": 14, "c": icao, "cu": cu, "rt": route,
            "ln": [{"ri": ri, "r": r, "u": u} for ri, r, u in lanes]}


def test_a_radars_sync_history_keeps_a_sample_every_15s_and_every_change():
    clock = Clock()
    timing = RadarTiming(clock)
    for step in range(12):  # every 5 s for a minute, as the worker sends them
        clock.now = 1000.0 + 5 * step
        timing.on_radar_sync(2, _radar_sync(radar_sync(2, clock.now)))
    clock.now = 1061.0
    timing.on_radar_sync(2, _radar_sync(radar_sync(2, 1061.0, su=False, nu="loose")))
    timing.on_radar_sync(2, _radar_sync(radar_sync(2, 1061.0)))  # not newer: dropped
    history = timing.timing(2)["sync_history"]
    assert [h["ts"] for h in history] == [1000.0, 1015.0, 1030.0, 1045.0, 1061.0]
    assert SYNC_KEEP_EVERY_S == 15.0
    assert history[-1]["usable"] is False and history[-1]["not_usable"] == "loose"
    assert history[0]["period_s"] == 4.0011 and history[0]["ref_icao"] == "4869C1"

    clock.now = 1061.0 + HISTORY_S + 1
    timing.on_radar_sync(2, _radar_sync(radar_sync(2, clock.now)))
    assert [h["ts"] for h in timing.timing(2)["sync_history"]] == [clock.now], "older than 2 h: gone"


def test_each_burst_is_kept_on_every_lane_it_fed_with_its_own_miss():
    clock = Clock()
    timing = RadarTiming(clock)
    timing.on_burst(burst(0x4869C1, "gated", (2, 1.5, True)))
    timing.on_burst(burst(0x4869C2, "seeded", (2, -3.0, False), (5, None, False)))
    timing.on_burst({"t": P.MSG_BURST_FIRED, "i": 14, "c": 1, "cu": 1.0, "rt": "off_beam"})  # fed none: nothing kept
    two, five = timing.timing(2), timing.timing(5)
    assert [(b["icao"], b["residual_deg"], b["route"], b["usable"]) for b in two["bursts"]] == [
        ("4869C1", 1.5, "gated", True), ("4869C2", -3.0, "seeded", False),
    ]
    assert [(b["residual_deg"], b["route"]) for b in five["bursts"]] == [(None, "seeded")]
    assert two["routes"] == {"sorted": 0, "sole": 0, "gated": 1, "seeded": 1}
    assert five["population"]["no_position"] == 1 and five["population"]["all"]["n"] == 0
    assert timing.stats()["bursts"] == 2 and timing.stats()["burst_lanes"] == 3


def test_the_page_asks_only_for_new_bursts_and_is_told_to_start_again_after_a_gap():
    clock = Clock()
    timing = RadarTiming(clock)
    for k in range(3):
        timing.on_burst(burst(k + 1, "sole", (2, float(k), True)))
    first = timing.timing(2)
    epoch = first["cursor"]["epoch"]
    assert epoch and first["cursor"] == {"epoch": epoch, "seq": 3, "delta": False, "reset": False}
    timing.on_burst(burst(9, "sole", (2, 0.5, True)))
    delta = timing.timing(2, since_seq=3, cursor_epoch=epoch)
    assert [b["seq"] for b in delta["bursts"]] == [4] and delta["cursor"]["delta"]
    assert timing.timing(2, since_seq=9, cursor_epoch=epoch)["cursor"]["reset"], "a cursor ahead of the radar's: start again"

    clock.now += BURST_WINDOW_S + 1  # all four fall out of the window
    timing.on_burst(burst(9, "sole", (2, 0.5, True)))
    gap = timing.timing(2, since_seq=3, cursor_epoch=epoch)
    assert gap["cursor"]["reset"] and [b["seq"] for b in gap["bursts"]] == [5]


def test_population_and_anchor_are_worked_out_from_the_radars_own_misses():
    timing = RadarTiming(Clock())
    for k in range(10):  # a steady aircraft and a scattered one
        timing.on_burst(burst(0xAAAAAA, "gated", (2, 0.4 + 0.01 * k, True)))
        timing.on_burst(burst(0xBBBBBB, "gated", (2, -6.0 + 1.5 * k, True)))
    timing.on_burst(burst(0xCCCCCC, "seeded", (2, 40.0, False)))  # far off the beam, while starting
    timing.on_radar_sync(2, _radar_sync(radar_sync(2, 1000.0, rc=0xAAAAAA)))
    t = timing.timing(2)
    pop = t["population"]
    # Off the beam is beyond 10°: only the 40° burst; the scattered aircraft stays within ±7.5°.
    assert pop["all"]["n"] == 21 and pop["all"]["off_beam"] == 1
    assert pop["while_usable"]["n"] == 20 and pop["while_usable"]["off_beam"] == 0
    anchor = t["anchor"]
    assert anchor["ref_icao"] == "AAAAAA" and anchor["aircraft"] == 3
    assert [c["icao"] for c in anchor["candidates"]] == ["AAAAAA", "BBBBBB"], "too few bursts: not a candidate"
    assert anchor["candidates"][0]["reference"] and not anchor["candidates"][1]["reference"]
    assert anchor["candidates"][0]["mad_deg"] < 0.05 < anchor["candidates"][1]["mad_deg"]


def test_a_radars_frames_are_kept_and_the_latest_served_whole():
    timing = RadarTiming(Clock())
    for index in range(MAX_FRAMES + 5):
        timing.on_radar_frame({
            "t": P.MSG_FRAME_READY, "i": 14, "ri": 2, "fi": index, "p": 4.0011, "rc": 0x4869C1, "q": "good",
            "obs": [{"c": 0xAAAAAA, "la": 51.0, "lo": 1.0, "a": 5e6, "n": 2, "pa": 0.4, "ip": False}],
        })
    timing.on_radar_frame({"t": P.MSG_FRAME_READY, "i": 14, "fi": 1})  # untagged: not a radar's
    t = timing.timing(2)
    assert len(t["frames"]) == MAX_FRAMES and t["frames"][-1]["frame_index"] == MAX_FRAMES + 4
    assert t["frames"][-1]["n_obs"] == 1 and "observations" not in t["frames"][-1]
    assert t["latest_frame"]["observations"][0]["icao"] == "AAAAAA"


def test_radars_no_longer_listed_are_forgotten():
    timing = RadarTiming(Clock())
    timing.on_burst(burst(1, "sole", (2, 0.0, True)))
    timing.on_burst(burst(1, "sole", (3, 0.0, True)))
    assert timing.prune({2}) == 1
    assert timing.timing(3)["bursts"] == [] and len(timing.timing(2)["bursts"]) == 1


def test_the_worker_messages_reach_each_radars_timing():
    # As main wires them: a sync tracks accepted, a burst, a radar's frame.
    tracks = RadarTracks()
    west, east = confirmed(tracks, 14, WEST), confirmed(tracks, 14, EAST)
    west.id, east.id = 1, 2
    timing = RadarTiming(Clock())

    def on_radar_sync(message):
        if tracks.on_radar_sync(message):
            timing.on_radar_sync(int(message["ri"]), _radar_sync(message))

    client = RadarCoreClient(
        "unused", on_radar_sync=on_radar_sync, on_burst_fired=timing.on_burst, on_radar_frame=timing.on_radar_frame,
    )
    for message in (
        radar_sync(2, 1000.0), radar_sync(9, 1000.0),  # 9: no such radar
        burst(0x4869C1, "gated", (2, 1.0, True)),
        {"t": P.MSG_FRAME_READY, "i": 14, "ri": 2, "fi": 3, "p": 4.0, "rc": 1, "obs": [], "q": "good"},
    ):
        client._handle_outbound(P.dispatch(msgpack.packb(message)))
    t = timing.timing(2)
    assert len(t["sync_history"]) == 1 and len(t["bursts"]) == 1 and len(t["frames"]) == 1
    assert timing.timing(9)["sync_history"] == []


def test_the_endpoint_serves_a_known_radar_only(monkeypatch):
    tracks = RadarTracks()
    east = confirmed(tracks, 14, EAST)
    east.id = 2
    timing = RadarTiming(Clock())
    timing.on_burst(burst(1, "sole", (2, 0.5, True)))
    monkeypatch.setattr(radar_api, "_tracks", tracks)
    monkeypatch.setattr(radar_api, "_radar_timing", timing)
    payload = asyncio.run(radar_api.get_track_timing(2, since_seq=0, window_s=900.0, history_s=7200.0))
    assert payload["id"] == 2 and len(payload["bursts"]) == 1
    with pytest.raises(HTTPException):
        asyncio.run(radar_api.get_track_timing(7, since_seq=0, window_s=900.0, history_s=7200.0))


def test_origin_changes_survive_sync_sampling_without_relabelling_older_models():
    clock = Clock()
    timing = RadarTiming(clock)
    origin = dict(lat=50.0, lon=1.0, generation=1, source="fits", adopted_at=999.0)
    for ts, current in (
        (1000, origin),
        (1005, origin),
        (1010, {**origin, "generation": 2}),
        (1015, {**origin, "generation": 2, "source": "pin"}),
        (1020, {**origin, "generation": 2, "source": "pin"}),
        (1025, None),
        (1030, None),
    ):
        clock.now = ts
        timing.on_radar_sync(2, _radar_sync(radar_sync(2, ts, **{"or": current})))
    saved = timing.timing(2)["sync_history"]
    assert [e["ts"] for e in saved] == [1000, 1010, 1015, 1025]
    assert [e["origin"]["generation"] for e in saved[:3]] == ["1", "2", "2"]
    assert saved[2]["origin"]["source"] == "pin" and "origin" not in saved[3]
    saved[0]["origin"]["lat"] = 51.0
    assert timing.timing(2)["sync_history"][0]["origin"]["lat"] == 50.0


def test_cursor_replay_for_backend_restart_legacy_client_and_foreign_radar(monkeypatch):
    clock = Clock()
    tracks = RadarTracks()
    confirmed(tracks, 14, EAST).id = 2
    monkeypatch.setattr(radar_api, "_tracks", tracks)
    old = RadarTiming(clock)
    old.on_burst(burst(1, "sole", (3, 0.0, True)))
    foreign = old.timing(3)["cursor"]["epoch"]
    for icao in range(1, 4):
        old.on_burst(burst(icao, "sole", (2, 0.0, True)))
    start = old.timing(2)
    initial = start["cursor"]
    assert old.timing(2, since_seq=initial["seq"], cursor_epoch=foreign)["cursor"]["reset"]
    assert len(old.timing(2, since_seq=initial["seq"])["bursts"]) == 3  # old frontend

    clock.now += 1
    fresh = RadarTiming(clock)
    for icao in range(11, 16):
        fresh.on_burst(burst(icao, "sole", (2, 0.0, True)))
    monkeypatch.setattr(radar_api, "_radar_timing", fresh)
    replay = asyncio.run(radar_api.get_track_timing(
        2, since_seq=initial["seq"], cursor_epoch=initial["epoch"], window_s=900.0, history_s=7200.0,
    ))
    assert replay["cursor"]["seq"] == 5 and replay["cursor"]["reset"] and not replay["cursor"]["delta"]
    assert [p["icao"] for p in replay["bursts"]] == ["00000B", "00000C", "00000D", "00000E", "00000F"]

    # Exercise the actual JS merge on the actual two backend payloads.
    # Python-only installations still run all backend assertions above.
    node = shutil.which("node")
    if node is not None:
        module = (Path(__file__).resolve().parents[2] / "frontend/src/utils/radarTiming.js").as_uri()
        subprocess.run(
            [node, "--input-type=module", "-e",
             f"""import {{ mergeTiming }} from '{module}';
                 import {{ readFileSync }} from 'node:fs';
                 import assert from 'node:assert/strict';
                 const [cached, replay] = JSON.parse(readFileSync(0, 'utf8'));
                 assert.deepEqual(mergeTiming(cached, replay).bursts, replay.bursts);"""],
            input=json.dumps([start, replay]), text=True, check=True,
        )


def test_cursor_epoch_also_changes_when_one_radar_is_forgotten():
    timing = RadarTiming(Clock())
    timing.on_burst(burst(1, "sole", (2, 0.0, True)))
    cursor = timing.timing(2)["cursor"]
    assert timing.prune(keep_ids={3}) == 1
    timing.on_burst(burst(2, "sole", (2, 0.0, True)))
    restored = timing.timing(2, since_seq=cursor["seq"], cursor_epoch=cursor["epoch"])
    assert restored["cursor"]["reset"] and restored["cursor"]["epoch"] != cursor["epoch"]
    assert [b["icao"] for b in restored["bursts"]] == ["000002"]


def test_a_burst_without_a_beam_to_miss_still_had_a_position():
    timing = RadarTiming(Clock())
    timing.on_burst(burst(1, "sole", (2, None, False)) | {"la": 1.0, "lo": 2.0})
    timing.on_burst(burst(2, "sole", (2, None, False)))
    assert timing.timing(2)["population"]["no_position"] == 1


def test_a_kept_burst_reads_back_as_it_came():
    from radar.radar_timing import _pack, _unpack
    for burst in ((1, 1798729408.123456, 86400e6 + 0.0833, 0xFFFFFF, -179.99999999, "sorted", True, True),
                  (2**40, 0.5, 0.0, 0, None, "", False, True), (3, 1.0, 2.5, 5, 0.0, "a new route", True, False)):
        kept = _pack(*burst)
        assert _unpack(kept) == burst and isinstance(_unpack(kept)[6], bool)
        assert sys.getsizeof(kept) < 80

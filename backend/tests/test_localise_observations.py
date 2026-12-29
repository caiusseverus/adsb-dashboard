"""Phase 3 receiver-time buffer and eligibility policy."""
import pytest

from radar.localise_observations import Freshness, ObservationStore, target_eligibility


def event(seq, **changes):
    return {
        "seq": seq, "burst_id": seq, "icao": 0x401ABC, "code": 7,
        "centroid_us": seq * 1e6, "duration_us": 9830, "replies": 2, "received_s": 1000 + seq,
        "gaps_us": [9830], "reason": "used", "method": "spacing", "candidates": [101, 102],
        "radar_id": 101, "period_s": 4.0, "recurrences": 0, "tentative": 0,
        "lat": 51.0, "lon": -0.1, "origin_source": "pin", "origin_generation": 2**63 + 1,
        "model_generation": 1, "phase_source": "frame", "phase_epoch_us": 100_000,
        "phase_offset_deg": 1.5, "effective_period_s": 4.0, "sync_age_s": 2.0,
        "usable": True, "bearing_deg": 0.0, **changes,
    }


def batch(*events, **changes):
    return {"version": 1, "receiver": "local", "session": "a", "epoch": 1,
            "generation": 1, "dropped": 0, "events": list(events), **changes}


def test_observations_in_event_order_bounded_lateness_and_sequence_gaps():
    store = ObservationStore(clock=lambda: 0)
    first = event(1, centroid_us=5e6)
    # A later sequence can have an earlier centroid.
    assert store.ingest_batch(batch(first, event(3, centroid_us=3e6), event(4, centroid_us=2.99e6),
                                    event(5, burst_id=1), dropped=3)) == 2
    assert store.ingest_batch(batch(first, dropped=3)) == 0
    assert [e["seq"] for e in store.snapshot()] == [3, 1]
    assert store.stats()["late"] == 1
    assert store.stats()["duplicates"] == 2
    assert store.stats()["sequence_gaps"] == 1
    assert store.stats()["worker_dropped"] == 3


def test_rejections_without_phase_are_retained_and_nested_fields_are_detached():
    store = ObservationStore()
    failed = dict(seq=1, burst_id=1, icao=123, code=7, replies=1, reason="unlisted", centroid_us=0, candidates=[])
    ok = event(2)
    assert store.ingest_batch(batch(failed, ok)) == 2
    failed["candidates"].append(1)
    assert store.snapshot(123)[0]["candidates"] == []
    gone = store.snapshot()[1]
    gone["gaps_us"].clear()
    restored = store.snapshot(ok["icao"])[0]
    assert restored["gaps_us"] == [9830]
    assert restored["origin_generation"] == 2**63 + 1
    assert restored["bearing_deg"] == 0
    assert restored["site_id"] == 101


def test_bad_batch_and_malformed_used_observations_do_not_reach_solver():
    store = ObservationStore()
    assert store.ingest_batch(batch(event(1), version=3)) == 0
    assert store.ingest_batch(batch(event(1), epoch=None)) == 0
    assert store.ingest_batch(batch(event(1, bearing_deg=None), event(2, usable=False),
                                    event(3, centroid_us=float("nan")), event(4, lat=91),
                                    event(5, model_generation=None), event(6))) == 1
    assert [e["seq"] for e in store.snapshot()] == [6]
    assert store.stats()["invalid"] == 5


def test_session_epoch_catalogue_reconnect_and_out_of_order_batches():
    store = ObservationStore()
    store.ingest_batch(batch(event(1)))
    store.ingest_batch(batch(event(2, centroid_us=10), epoch=2))
    assert store.ingest_batch(batch(event(3), epoch=1)) == 0
    assert [r["seq"] for r in store.snapshot()] == [2]
    store.ingest_batch(batch(event(4), epoch=2, generation=2))
    assert store.ingest_batch(batch(event(5), epoch=2, generation=1)) == 0
    assert [r["seq"] for r in store.snapshot()] == [4]
    store.reconnect()
    assert store.snapshot() == []
    assert store.ingest_batch(batch(event(4), epoch=2, generation=2)) == 0
    assert store.ingest_batch(batch(event(1), session="b")) == 1
    assert store.ingest_batch(batch(event(6), epoch=2, generation=2)) == 0
    assert [r["session"] for r in store.snapshot()] == ["b"]


def test_origin_and_model_change_retire_only_that_lane_and_freeze_old_evidence():
    store = ObservationStore()
    store.ingest_batch(batch(event(1), event(2, radar_id=102, lat=52.0)))
    frozen = store.snapshot()
    store.ingest_batch(batch(event(3, model_generation=2), event(4)))
    assert [r["seq"] for r in store.snapshot()] == [2, 3]
    store.ingest_batch(batch(event(5, model_generation=2, origin_generation=2**63 + 2, lat=52.0)))
    assert [r["seq"] for r in store.snapshot()] == [2, 5]
    assert [r["site_id"] for r in store.snapshot()] == [101, 101]
    assert [r["site_id"] for r in frozen] == [101, 102]
    assert store.stats()["old_model"] == 1


def test_site_components_and_operator_override():
    store = ObservationStore()
    # A and C are >3 km apart. B links the two into a single component.
    rows = [event(1), event(2, radar_id=103, lat=51.04), event(3, radar_id=102, lat=51.02)]
    store.ingest_batch(batch(*rows))
    assert store.sites()["assignments"] == {101: 101, 102: 101, 103: 101}
    old = store.sites()["revision"]
    store.set_site_overrides({101: 81, 102: 81, 103: 82})
    assert store.snapshot() == []
    store.ingest_batch(batch(*[dict(r, seq=r["seq"] + 3) for r in rows]))
    assert store.sites()["revision"] > old
    assert [r["site_id"] for r in store.snapshot()] == [81, 82, 81]
    overrides = store.sites()["overrides"]
    overrides.clear()
    assert store.sites()["overrides"][103] == 82
    with pytest.raises(ValueError):
        store.set_site_overrides({0: 1})


def test_age_limits_follow_receiver_time_and_expire_during_silence():
    now = [4.0]
    store = ObservationStore(history_s=5, clock=lambda: now[0])
    store.ingest_batch(batch(event(1), event(2), event(7)))
    assert [r["seq"] for r in store.snapshot()] == [2, 7]
    now[0] += 5.1
    assert store.snapshot() == []
    assert store.stats()["bytes"] == 0
    assert store.stats()["expired"] == 3


def test_large_stream_is_bounded_by_count_and_bytes():
    store = ObservationStore(max_events=128, max_bytes=32_768, clock=lambda: 0)
    for start in range(1, 20_001, 32):
        store.ingest_batch(batch(*(event(i, centroid_us=i*1000) for i in range(start, start + 32))))
        stats = store.stats()
        assert stats["events"] <= 128 and stats["bytes"] <= 32_768
    assert stats["events"] < 128  # bytes bind first
    assert stats["evicted"] == 20_000 - stats["events"]
    assert len(store.snapshot()) == stats["events"]
    tiny = ObservationStore(max_events=2)
    tiny.ingest_batch(batch(event(1), event(2), event(3)))
    assert [r["seq"] for r in tiny.snapshot()] == [2, 3]
    too_small = ObservationStore(max_bytes=32)
    assert too_small.ingest_batch(batch(event(1))) == 0
    assert too_small.stats()["oversize"] == 1


def test_contract_limits_and_unexpected_private_fields():
    store = ObservationStore()
    assert not store.ingest_batch(batch(event(1), version=True))
    assert not store.ingest_batch(batch(*[event(i + 1) for i in range(33)]))
    assert store.ingest_batch(batch(event(1, gaps_us=[12]*9), event(2, candidates=[1]*33),
                                    event(3, target_lat=51.9, target_lon=1.2))) == 1
    assert not {"target_lat", "target_lon"}.intersection(store.snapshot()[0])


def aircraft(**changes):
    return {"icao": "401ABC", "age": 1, "msg_count": 7, "altitude": 9100, "last_alt_age": 2,
            "pos_confident": False, "last_pos_age": None, "mlat": False, **changes}


def test_eligibility_live_restore_and_intermittent_mlat():
    store = ObservationStore()
    icao = 0x401ABC
    never = store.target(icao, aircraft())
    assert never.eligible and never.reason == "never_positioned"
    assert never.altitude_ft == 9100 and never.altitude_source == "barometric"
    half = store.target(icao, aircraft(adsb_sent_s=2))
    assert half.eligible and half.reason == "incomplete_adsb" and half.sends_adsb and not never.sends_adsb
    for mlat, limit in [(False, 60), (True, 15)]:
        row = aircraft(mlat=mlat, last_pos_age=limit+1, pos_confident=True, lat=51.2, lon=0.0)
        stale = store.target(icao, row)
        assert stale.eligible and stale.reason == ("intermittent_mlat" if mlat else "stale_adsb")
        assert not stale.sends_adsb          # a relayed position is not its own
        row["last_pos_age"] = limit
        restored = store.target(icao, row)
        assert (restored.eligible, restored.reason) == ((True, "mlat") if mlat else (False, "fresh_adsb"))
        assert "lat" not in restored.__slots__
    assert not store.target(icao, aircraft(last_pos_age=3, pos_confident=False)).eligible  # its first ADS-B position
    assert not store.target(icao, aircraft(mlat_age_s=12, adsb_age_s=32)).eligible
    assert store.target(icao, aircraft(mlat_age_s=12, adsb_age_s=900, adsb_sent_s=900)).sends_adsb  # MLAT has it, but it has sent its own
    assert target_eligibility(icao, aircraft(mlat_age_s=12), Freshness(mlat_s=10)).reason == "intermittent_mlat"


@pytest.mark.parametrize("fields", [
    {"on_ground": True}, {"altitude": "ground"}, {"alt_baro": "ground"},
    {"age": -1}, {"age": 32}, {"address_conflict": True}, {"icao": "BADBAD"},
    {"msg_count": 1}, {"last_pos_age": -1, "pos_confident": True},
])
def test_ground_bad_addresses_and_stale_contacts_are_not_eligible(fields):
    assert not target_eligibility(0x401ABC, aircraft(**fields)).eligible


@pytest.mark.parametrize("fields", [
    {"last_alt_age": 16}, {"altitude": None, "alt_geom": 9000},
    {"altitude_reliable": False}, {"altitude": float("nan")}, {"last_alt_age": None},
])
def test_missing_or_untrusted_altitude_does_not_block_bearings(fields):
    result = target_eligibility(0x401ABC, aircraft(**fields))
    assert result.eligible and result.altitude_ft is None and result.altitude_source is None


def test_zero_altitude_is_a_warning_not_a_refusal():
    low = target_eligibility(0x401ABC, dict(aircraft(), altitude=0))
    assert low.eligible and low.maybe_ground and low.altitude_ft == 0
    assert not target_eligibility(0x401ABC, dict(aircraft(), altitude=0, on_ground=False)).maybe_ground
    assert not target_eligibility(0x401ABC, aircraft()).maybe_ground


def beam(**changes):
    return {"radar_id": 101, "code": 7, "lat": 51.0, "lon": -0.1, "pinned": True, "period_s": 4.0,
            "epoch_us": 1e6, "offset_deg": 350.0, "fit_deg": 0.4, "beam_deg": 3.0, **changes}


def test_version_two_carries_arrivals_and_beams():
    store = ObservationStore(history_s=5, clock=lambda: 0)
    assert store.ingest_batch(batch(event(1, first_us=995_085.0, gaps_us=[1000.0] * 16), version=2)) == 1
    assert store.snapshot()[0]["first_us"] == 995_085.0
    assert store.ingest_batch(batch(event(2, gaps_us=[1000.0] * 17), version=2)) == 0
    for at in (1e6, 2e6, 8e6):
        assert store.ingest_batch(batch(version=2, beams_at_us=at, beams=[beam(), beam(radar_id=102, period_s=0)])) == 0
    reports = store.beams()
    assert list(reports) == [101] and [b.at_us for b in reports[101]] == [8e6]
    assert reports[101][0].azimuth(2e6) == pytest.approx(80)
    assert store.stats()["invalid_beams"] == 3
    store.ingest_batch(batch(version=2, beams_at_us=9e6, beams=[beam(lat=52.0)]))
    assert [b.lat for b in store.beams()[101]] == [52.0]  # a moved radar's old beams go
    store.ingest_batch(batch(version=2, epoch=2))
    assert store.beams() == {}


def test_a_beam_says_when_a_burst_last_agreed_with_it():
    store = ObservationStore(history_s=5, clock=lambda: 0)
    beams = [beam(), beam(radar_id=102, agreed_us=4e5), beam(radar_id=103, agreed_us="soon")]
    store.ingest_batch(batch(version=2, beams_at_us=1e6, beams=beams))
    assert {i: r[-1].agreed_us for i, r in store.beams().items()} == {101: None, 102: 4e5}
    assert store.stats()["invalid_beams"] == 1


@pytest.mark.parametrize("change", [
    {"code": None}, {"code": 256}, {"replies": None}, {"reason": "waiting", "lat": None}, {"reason": "waiting", "period_s": None},
])
def test_an_event_the_locator_could_not_read_is_refused(change):
    seen = []
    store = ObservationStore(on_event=seen.append)
    assert store.ingest_batch(batch({**event(1), **change}, event(2))) == 1
    assert [e["seq"] for e in seen] == [2] and store.stats()["invalid"] == 1

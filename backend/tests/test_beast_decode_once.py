"""Rejections are final, even when a later frame could confirm the address."""
from types import SimpleNamespace
from queue import Queue
import asyncio
import sys

import pytest

import aircraft_state as state


def message(raw="8D43621D58C382D690C8AC2863A7", timestamp=120):
    return {"raw": bytes.fromhex(raw), "signal": 70, "timestamp": timestamp}


def test_batch_rejections_are_never_retried_under_lock(monkeypatch):
    monkeypatch.setattr(state, "_NATIVE_DECODE", True)
    receiver = state.AircraftState()
    attempts = []

    def decode_one(*args, **kwargs):
        attempts.append(receiver._lock.locked())
        return {"df": 17, "addr": 0x43621D, "correctedbits": 0}

    monkeypatch.setattr(state._decode_cffi, "decode_message", decode_one)
    receiver._native_batch_decoder = SimpleNamespace(decode_batch=lambda items, **kwargs: [None] * len(items))
    receiver.process_messages_batch([(message(), None)] * 128)
    assert attempts == []
    assert not receiver._aircraft
    assert receiver.get_beast_decode_stats()["rejected_by_reason"]["native_rejected"] == {"17": 128}


def test_single_native_rejection_passes_timestamp_once(monkeypatch):
    monkeypatch.setattr(state, "_NATIVE_DECODE", True)
    receiver = state.AircraftState()
    calls = []

    def decode(raw, signal, timestamp=0, **kwargs):
        calls.append((signal, timestamp, receiver._lock.locked()))

    monkeypatch.setattr(state._decode_cffi, "decode_message", decode)
    receiver.process_message(message(timestamp=state._MLAT_TS_MARKER), "network")
    assert calls == [(70, state._MLAT_TS_MARKER, False)]
    assert receiver._mlat_total == 1


def test_fallback_diagnostics_and_batch_accounting(monkeypatch):
    monkeypatch.setattr(state, "_NATIVE_DECODE", False)
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    receiver = state.AircraftState()
    receiver.process_messages_batch([
        (message("20000510F6DF1A"), None),
        (message("5D40621D4F94D0"), None),
        (message("20000510F6DF1A"), None),
        (message(), None), (message(""), None),
    ])
    stats = receiver.get_beast_decode_stats()
    assert stats["accepted_by_df"] == {"4": 1, "11": 1}
    assert stats["rejected_by_reason"] == {
        "unconfirmed_address": {"4": 1}, "invalid_parity": {"17": 1},
        "invalid_length": {"unknown": 1},
    }
    assert stats["accepted"] + stats["rejected"] == receiver._total == 5


def test_perf_shows_live_ingest_counters(monkeypatch):
    import beast_client
    import debug

    receiver = state.AircraftState()
    receiver.process_message(message(""))
    monkeypatch.setitem(sys.modules, "main", SimpleNamespace(
        state=receiver, _msg_queue=Queue(), _radar_queue=Queue()))
    monkeypatch.setattr(beast_client, "malformed_bytes", 5)
    stats = asyncio.run(debug.get_perf())["beast_ingest"]
    assert stats["malformed_bytes"] == 5
    assert stats["reconnect_discarded_bytes"] >= 0
    assert stats["mode_ac_skipped"] >= 0
    assert stats["decode"]["rejected"] == 1


@pytest.mark.skipif(not state._NATIVE_DECODE, reason="native library unavailable")
def test_native_rejection_categories_preserve_default_contract():
    decoder = state._decode_cffi
    inputs = [(item["raw"], 40, 12) for item in (
        message(), message("00000000000000"), message("38000000000000"),
    )]
    batcher = decoder.DecodeBatcher()
    assert batcher.decode_batch(inputs) == [None] * 3
    reasons = batcher.decode_batch(inputs, explain_rejections=True)
    assert reasons == [decoder.decode_message(*item, explain_rejections=True) for item in inputs]
    if reasons != ["native_rejected"] * 3:  # old native libraries expose only -1
        assert reasons == ["invalid_parity", "empty_payload", "unsupported_df"]


@pytest.mark.parametrize("failure", ["exception", "incomplete"])
def test_batch_api_failure_recovers_outside_lock(monkeypatch, failure):
    monkeypatch.setattr(state, "_NATIVE_DECODE", True)
    receiver = state.AircraftState()
    calls = []

    def broken_batch(items, **kwargs):
        if failure == "exception":
            raise RuntimeError("batch unavailable")
        return [None]

    def decode_one(raw, signal, timestamp, **kwargs):
        assert not receiver._lock.locked()
        calls.append(timestamp)
        if timestamp == 12:
            raise RuntimeError("bad decoder result")
        return {"df": 11, "iid": 7, "addr": 0x40621D, "correctedbits": 0}

    receiver._native_batch_decoder = SimpleNamespace(decode_batch=broken_batch)
    monkeypatch.setattr(state._decode_cffi, "decode_message", decode_one)
    events = receiver.process_messages_batch([(message("5D40621D4F94D7", t), None) for t in (12, 24)])
    assert calls == [12, 24]
    # The rejected frame still established receiver time, without emitting an event.
    assert [event[:3] for event in events] == [(12, 7, "40621D")]
    stats = receiver.get_beast_decode_stats()
    assert stats["native_batch_errors"] == stats["native_single_errors"] == 1
    assert stats["rejected_by_reason"] == {"native_error": {"11": 1}}

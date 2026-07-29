"""
Round-trip tests for the radar_core protocol layer (Python side).

These tests verify that:
  1. Every message type encodes and decodes without error.
  2. All field values survive the encode→decode cycle exactly.
  3. Optional (None) fields round-trip as None.
  4. Framing (write_frame / read_frame) correctly length-prefixes payloads.
  5. Oversized frames are rejected.

The tests are deliberately independent of the network layer — they work
against in-memory buffers so they can run without a socket or radar-core process.
"""

import io
import struct

import pytest

from radar_core import protocol as P


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _frame_rt(payload: bytes) -> bytes:
    buf = io.BytesIO()
    P.write_frame(buf, payload)
    buf.seek(0)
    return P.read_frame(buf)


def _encode_decode(msg_bytes: bytes) -> dict:
    return P.dispatch(msg_bytes)


# ---------------------------------------------------------------------------
# Framing
# ---------------------------------------------------------------------------

class TestFraming:
    def test_empty_payload(self):
        assert _frame_rt(b"") == b""

    def test_single_byte(self):
        assert _frame_rt(b"\x42") == b"\x42"

    def test_1kb_payload(self):
        data = bytes(range(256)) * 4
        assert _frame_rt(data) == data

    def test_65537_bytes(self):
        data = b"\xAB" * 65537
        assert _frame_rt(data) == data

    def test_too_large_write(self):
        with pytest.raises(P.FrameTooLargeError):
            P.write_frame(io.BytesIO(), b"\x00" * (P._MAX_FRAME_BYTES + 1))

    def test_too_large_read(self):
        # Craft a header claiming one byte over the shared 16 MiB limit.
        buf = io.BytesIO(struct.pack(">I", P._MAX_FRAME_BYTES + 1))
        with pytest.raises(P.FrameTooLargeError):
            P.read_frame(buf)

    def test_truncated_read(self):
        buf = io.BytesIO(struct.pack(">I", 2 * 1024 * 1024))  # under limit, but has no payload
        with pytest.raises(EOFError):
            P.read_frame(buf)


# ---------------------------------------------------------------------------
# Inbound message constructors
# ---------------------------------------------------------------------------

class TestRadarEvent:
    def test_with_signal(self):
        d = _encode_decode(P.radar_event(123456789.5, 7, 0xABCDEF, -45.5))
        assert d["t"] == P.MSG_RADAR_EVENT
        assert d["a"] == pytest.approx(123456789.5)
        assert d["i"] == 7
        assert d["c"] == 0xABCDEF
        assert d["s"] == pytest.approx(-45.5, rel=1e-5)

    def test_nil_signal(self):
        d = _encode_decode(P.radar_event(1.0, 0, 0x123456))
        assert d["s"] is None

    def test_icao_zero(self):
        d = _encode_decode(P.radar_event(0.0, 0, 0))
        assert d["c"] == 0

    def test_large_arrival_us(self):
        # Beast timestamps unwrap to ~72-hour monotonic values in µs
        large_ts = 259_200_000_000.0  # 72 h in µs
        d = _encode_decode(P.radar_event(large_ts, 1, 0xFFFFFF))
        assert d["a"] == pytest.approx(large_ts)

    def test_raw_beast_frame_batch(self):
        d = _encode_decode(P.raw_beast_frame_batch([
            (bytes.fromhex("5DAB1213B2B6C2"), 0x15, 0x00000000000C),
            (bytes.fromhex("8D400F0620226469C5A3B1"), 0x3A, 0x000000000001),
        ], batch_created_ts=1714000000.25))
        assert d["t"] == P.MSG_RAW_BEAST_FRAME_BATCH
        assert d["n"] == 2
        assert d["bc"] == pytest.approx(1714000000.25)
        assert d["f"][0]["p"] == bytes.fromhex("5DAB1213B2B6C2")
        assert d["f"][0]["sg"] == 0x15
        assert d["f"][0]["ts"] == 0x00000000000C


class TestPositionUpdate:
    def test_full(self):
        d = _encode_decode(P.position_update(0x400F3C, 51.4775, -0.4614, 35000, 1714000000.123))
        assert d["t"] == P.MSG_POSITION_UPDATE
        assert d["la"] == pytest.approx(51.4775)
        assert d["lo"] == pytest.approx(-0.4614)
        assert d["al"] == 35000
        assert d["ts"] == pytest.approx(1714000000.123)

    def test_nil_altitude(self):
        d = _encode_decode(P.position_update(0x111111, 0.0, 0.0, None, 0.0))
        assert d["al"] is None


class TestConfigUpdate:
    def test_float_value(self):
        d = _encode_decode(P.config_update("BURST_RECORD_MAX_AGE_S", 120.0))
        assert d["k"] == "BURST_RECORD_MAX_AGE_S"
        assert d["v"] == pytest.approx(120.0)

    def test_int_value(self):
        d = _encode_decode(P.config_update("MIN_QUALIFYING_ICAOS", 4))
        assert d["v"] == 4

    def test_bool_value(self):
        d = _encode_decode(P.config_update("RADAR_DIAGNOSTICS", True))
        assert d["v"] is True


class TestSnapshotReq:
    def test_all_scope(self):
        d = _encode_decode(P.snapshot_req(1, "all"))
        assert d["t"] == P.MSG_SNAPSHOT_REQ
        assert d["r"] == 1
        assert d["sc"] == "all"

    def test_iid_scope(self):
        d = _encode_decode(P.snapshot_req(99, "iid:3"))
        assert d["sc"] == "iid:3"


class TestResetIID:
    def test_reset(self):
        d = _encode_decode(P.reset_iid(4))
        assert d["t"] == P.MSG_RESET_IID
        assert d["i"] == 4


# ---------------------------------------------------------------------------
# Outbound message decode (radar-core → Python)
# These are encoded by hand to simulate what Go would send.
# ---------------------------------------------------------------------------

def _make_outbound(fields: dict) -> dict:
    """Encode a dict as msgpack and decode via dispatch()."""
    import msgpack
    return P.dispatch(msgpack.packb(fields, use_bin_type=True))


class TestBurstFiredDecode:
    def test_full(self):
        d = _make_outbound({
            "t": P.MSG_BURST_FIRED,
            "i": 2, "c": 0x3C4B4A,
            "cu": 9876543210.75, "n": 5,
            "s": -33.0,
            "la": 51.5, "lo": -0.1,
            "br": 275.3, "rn": 42.1, "pa": 1.2,
            "df": True, "se": True, "ce": True, "rp": True, "ru": False,
        })
        assert d["t"] == P.MSG_BURST_FIRED
        assert d["cu"] == pytest.approx(9876543210.75)
        assert d["df"] is True
        assert d["se"] is True
        assert d["ce"] is True
        assert d["rp"] is True
        assert d["ru"] is False

    def test_no_position(self):
        d = _make_outbound({
            "t": P.MSG_BURST_FIRED,
            "i": 1, "c": 0x111111,
            "cu": 1000.0, "n": 2,
            "s": None, "la": None, "lo": None,
            "br": None, "rn": None, "pa": None,
            "df": False, "se": False,
        })
        assert d["la"] is None


class TestFrameReadyDecode:
    def test_full(self):
        d = _make_outbound({
            "t": P.MSG_FRAME_READY,
            "i": 4, "fi": 100, "p": 4.008,
            "rc": 0xAA1122, "rla": 52.1, "rlo": 0.3,
            "ra": 9999999.0, "q": "good",
            "obs": [
                {"c": 0xBB2233, "la": 51.9, "lo": 0.1, "a": 10000020.5, "n": 3, "pa": 0.5},
                {"c": 0xCC3344, "la": 52.3, "lo": 0.5, "a": 10000120.0, "n": 4, "pa": 1.1},
            ],
        })
        assert d["t"] == P.MSG_FRAME_READY
        assert d["q"] == "good"
        assert len(d["obs"]) == 2
        assert d["obs"][0]["c"] == 0xBB2233


class TestIIDStateDecode:
    def test_full(self):
        d = _make_outbound({
            "t": P.MSG_IID_STATE,
            "i": 3, "p": 4.008, "rpm": 14.97,
            "st": "SINGLE_RADAR", "rc": 0xDEAD01,
            "sq": 0.95, "nb": 212,
            "qst": "SINGLE_RADAR",
            "qrs": "SINGLE_RADAR",
            "qbp": True,
            "qfp": "syncQuality(status,has_base_period)",
            "qsm": False,
            "qex": 1.0,
            "qdq": 0.2,
            "qev": 9,
            "qea": 0.5,
            "qdd": True,
            "qdr": "df_period_disagree_compact_only_refined_agrees_with_df",
            "qos": "DF_PERIOD_DISAGREE",
            "qes": "SINGLE_RADAR",
            "qov": 0.0,
            "qef": 1.0,
            "rfs": "CANDIDATE_REFINING",
            "rfr": "candidate_refinement_observing",
            "cdt": 0.001,
            "cep": 4.009,
            "ldt": 0.0,
            "lep": 4.008,
            "ddt": 0.0,
            "oep": 4.008,
            "ops": "df_alignment",
            "cdo": False,
            "rlu": 123456789.0,
            "rla": 2.5,
            "rdr": "",
            "cigp": False,
            "cigf": "strict_gate_failed",
            "clke": False,
            "caor": "strict_gate_failed",
            "cver": "",
            "caoa": 0.0,
            "cvaa": 0.0,
            "crri": False,
            "csgp": False,
            "crgp": False,
            "cdfp": False,
            "rraw": "base_only",
            "rdis": "stable",
            "rfit": "stable",
            "rleg": False,
            "rblk": "refinement_status_base_only",
            "rgps": False,
            "rgff": "refinement_status_base_only",
            "rrst": False,
            "roob": False,
            "rsgp": True,
            "rcsp": False,
            "ghoa": True,
            "ghor": "hard_residual_reject_holdover",
            "ghot": 1714000090.0,
            "ghag": 10.0,
            "grxd": "pending",
            "grxr": "reacquire_hard_reject_condition",
            "grfg": "reacquire_hard_reject_condition",
            "grhg": "reacquire_hard_reject_condition",
            "grtp": True,
            "grvr": True,
            "grpp": True,
            "grpa": 0.5,
            "gral": 8.0,
            "grfr": True,
            "grna": 4,
            "grma": 2,
            "grac": True,
            "grso": 12,
            "grsi": 3,
            "grfo": True,
            "grhs": 2,
            "grmh": 3,
            "grho": False,
            "gors": 1,
            "gopt": 3,
            "gohd": "pending",
            "gohr": "go_ready_pending_hysteresis",
            "gohb": True,
            "gohrc": 3,
            "gohcc": 1,
            "gohg": True,
            "gohgr": "go_ready_pending_hysteresis",
            "lu": 1714000100.0, "rv": 7,
        })
        assert d["st"] == "SINGLE_RADAR"
        assert d["rv"] == 7
        assert d["p"] == pytest.approx(4.008)
        assert d["qst"] == "SINGLE_RADAR"
        assert d["qfp"] == "syncQuality(status,has_base_period)"
        assert d["qdq"] == pytest.approx(0.2)
        assert d["qdd"] is True
        assert d["qos"] == "DF_PERIOD_DISAGREE"
        assert d["qes"] == "SINGLE_RADAR"
        assert d["rfs"] == "CANDIDATE_REFINING"
        assert d["rfr"] == "candidate_refinement_observing"
        assert d["cdt"] == pytest.approx(0.001)
        assert d["cep"] == pytest.approx(4.009)
        assert d["oep"] == pytest.approx(4.008)
        assert d["ops"] == "df_alignment"
        assert d["cdo"] is False
        assert d["cigp"] is False
        assert d["cigf"] == "strict_gate_failed"
        assert d["clke"] is False
        assert d["caor"] == "strict_gate_failed"
        assert d["cver"] == ""
        assert d["caoa"] == pytest.approx(0.0)
        assert d["cvaa"] == pytest.approx(0.0)
        assert d["crri"] is False
        assert d["csgp"] is False
        assert d["crgp"] is False
        assert d["cdfp"] is False
        assert d["rraw"] == "base_only"
        assert d["rdis"] == "stable"
        assert d["rfit"] == "stable"
        assert d["rleg"] is False
        assert d["rblk"] == "refinement_status_base_only"
        assert d["rgps"] is False
        assert d["rgff"] == "refinement_status_base_only"
        assert d["rrst"] is False
        assert d["roob"] is False
        assert d["rsgp"] is True
        assert d["rcsp"] is False
        assert d["ghoa"] is True
        assert d["ghor"] == "hard_residual_reject_holdover"
        assert d["grfg"] == "reacquire_hard_reject_condition"
        assert d["grtp"] is True
        assert d["grpa"] == pytest.approx(0.5)
        assert d["grso"] == 12
        assert d["grho"] is False
        assert d["gors"] == 1
        assert d["gopt"] == 3
        assert d["gohd"] == "pending"
        assert d["gohb"] is True
        assert d["gohgr"] == "go_ready_pending_hysteresis"

    def test_nil_fields(self):
        d = _make_outbound({
            "t": P.MSG_IID_STATE,
            "i": 5, "st": "INSUFFICIENT_DATA",
            "p": None, "rpm": None, "rc": None,
            "sq": 0.0, "nb": 0, "lu": 0.0, "rv": 0,
        })
        assert d["p"] is None
        assert d["rc"] is None


class TestBurstFamilyEligibility:
    def test_tri_state_field_is_preserved(self):
        d = _make_outbound({
            "t": P.MSG_BURST_FIRED,
            "i": 7,
            "c": 0xAAAAAA,
            "cu": 1_000_000.0,
            "n": 3,
            "df": False,
            "fe": "unknown",
        })

        assert d["df"] is False
        assert d["fe"] == "unknown"


class TestHealthDecode:
    def test_full(self):
        d = _make_outbound({
            "t": P.MSG_HEALTH,
            "up": 3600.5,
            "ei": 1_234_567, "bf": 89_000,
            "fe": 4_200, "qd": 12,
            "dc": 0, "ai": 3,
        })
        assert d["t"] == P.MSG_HEALTH
        assert d["ei"] == 1_234_567
        assert d["ai"] == 3


# ---------------------------------------------------------------------------
# Unknown message type
# ---------------------------------------------------------------------------

class TestDispatchUnknown:
    def test_unknown_type(self):
        import msgpack
        payload = msgpack.packb({"t": 99, "x": "garbage"}, use_bin_type=True)
        with pytest.raises(ValueError, match="unknown message type 99"):
            P.dispatch(payload)

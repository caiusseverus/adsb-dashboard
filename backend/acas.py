"""
ACAS/TCAS Resolution Advisory decoder and API router.

Decodes RA reports from DF16, Comm-B BDS 3,0 and ADS-B TC28 subtype 2.
Ground receivers capture these opportunistically; events are a lower bound on
actual TCAS activations in the coverage area.

Bit layout matches readsb (wiedehopf/readsb json_out.c ~line 246).
All bit positions are 1-indexed from the start of the 7-byte (56-bit) MV field;
in 0-indexed Python terms subtract 1 (e.g. bit 9 → mv_bin[8]).

Common payload (DF16 reserves bits 29–56). See also
https://mode-s.org/1090mhz/content/mode-s/6-els.html
  byte 0 (bits 1-8):  0x30 (DF16/Comm-B) or 0xE2 (ADS-B)
  byte 1+ (bit 9 onwards): ACAS payload

  Bit 9  (mv_bin[8])  — ARA active: 1 = RA has been generated
  Bit 10 (mv_bin[9])  — Corrective: 1 = corrective, 0 = preventive
  Bit 11 (mv_bin[10]) — Downward sense: 1 = descend, 0 = climb
  Bit 12 (mv_bin[11]) — Increase rate
  Bit 13 (mv_bin[12]) — Sense reversal
  Bit 14 (mv_bin[13]) — Altitude crossing
  Bit 15 (mv_bin[14]) — Positive RA: 1 = positive action required
  Bits 23-26 (mv_bin[22:26]) — RAC (Resolution Advisory Complement)
  Bit 27 (mv_bin[26]) — RAT: RA terminated / Clear of Conflict
  Bit 28 (mv_bin[27]) — MTE: Multiple Threat Encounter
  Bits 29-30 (mv_bin[28:30]) — TTI: 01=Mode-S threat ICAO, 10=non-Mode-S
  Bits 31-54 (mv_bin[30:54]) — Threat identity (24 bits)
"""

import logging

import pyModeS as pms
from fastapi import APIRouter, Query

from db import stats_db
import page_queries
from utils import format_operator

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/acas")


# ---------------------------------------------------------------------------
# Bit extraction helpers
# ---------------------------------------------------------------------------

def _hex2bin(hex_str: str) -> str:
    """Convert hex string to zero-padded binary string."""
    if not hex_str or len(hex_str) % 2 != 0:
        raise ValueError(f"Invalid hex string length: {len(hex_str)!r}")
    n = int(hex_str, 16)
    return bin(n)[2:].zfill(len(hex_str) * 4)


# ---------------------------------------------------------------------------
# Core decoder — shared by DF16 and Comm-B BDS 3.0
# ---------------------------------------------------------------------------

def _decode_acas_mv(mv_bin: str, sensitivity_level: int | None = None) -> dict | None:
    """Decode a 56-bit ACAS MV/MB field.

    Expects the full 56-bit binary string including the leading capability/
    register byte (bits 1-8). ACAS data starts at bit 9 (mv_bin[8]).

    A terminated report closes an existing encounter, even without ARA.
    Reject invalid complements and reserved fields as in native/comm_b.c.
    """
    if len(mv_bin) != 56 or mv_bin[:8] not in ("00110000", "11100010"):
        return None

    ara = mv_bin[8] == '1'
    rat = mv_bin[26] == '1'
    mte = mv_bin[27] == '1'
    rac_bits = mv_bin[22:26]
    tti = int(mv_bin[28:30], 2)
    if not rat and (not (ara or mte) or sensitivity_level == 0):
        return None
    if rac_bits[:2] == '11' or rac_bits[2:] == '11' or tti == 3:
        return None
    if tti == 0 and '1' in mv_bin[30:]:
        return None
    if tti == 1 and mv_bin[54:] != '00':
        return None

    # --- Decode ARA sense bits (bits 10-15, mv_bin[9:15]) ---
    corr     = mv_bin[9]  == '1'  # bit 10: corrective (1) vs preventive (0)
    down     = mv_bin[10] == '1'  # bit 11: downward sense
    increase = mv_bin[11] == '1'  # bit 12: increase rate
    reversal = mv_bin[12] == '1'  # bit 13: sense reversal
    crossing = mv_bin[13] == '1'  # bit 14: altitude crossing
    positive = mv_bin[14] == '1'  # bit 15: positive RA (action required)

    # In a split-sense multiple-threat encounter bits 10–15 have a
    # different interpretation (BDS 3,0 table 1.7).
    if not ara and mte:
        ra_corrective = corr or increase
        ra_sense = "Corrective" if ra_corrective else "Preventive"
        reversal = positive
    elif corr and positive:
        direction = "Descend" if down else "Climb"
        parts = [direction]
        if crossing:
            parts.append("crossing")
        if increase:
            parts.append("increase rate")
        ra_sense = ", ".join(parts)
        ra_corrective = True
    elif corr:
        # Negative corrective: reduce vertical rate (down bit indicates advisory sense, not motion)
        ra_sense = "Reduce vertical rate"
        ra_corrective = True
    else:
        # Preventive — maintain current vertical speed
        ra_sense = "Preventive"
        ra_corrective = False

    ra_description = ra_sense
    if ra_corrective and reversal:
        ra_description += " — reversal"
    if mte:
        ra_description += " (MTE)"

    # --- RAC complement bits ---
    rac_dont_pass_below = rac_bits[0] == '1'
    rac_dont_pass_above = rac_bits[1] == '1'
    rac_dont_turn_left  = rac_bits[2] == '1'
    rac_dont_turn_right = rac_bits[3] == '1'

    # --- Threat identity (bits 31-54, mv_bin[30:54]) ---
    threat_icao = threat_alt = threat_range_nm = threat_bearing_deg = None
    threat_bits = mv_bin[30:54]

    if tti == 1:
        val = int(threat_bits, 2)
        if 0 < val < 0xFFFFFF:      # filter all-zeros / all-ones
            threat_icao = f"{val:06X}"
    elif tti == 2:
        # 13-bit pressure altitude, 7-bit range, 6-bit relative bearing.
        # Do not present unavailable or saturated values as exact estimates.
        altitude = mv_bin[30:43]
        if '1' in altitude:
            threat_alt = pms.altitude(altitude)
        distance = int(mv_bin[43:50], 2)
        bearing = int(mv_bin[50:56], 2)
        if 1 <= distance <= 126:
            threat_range_nm = (distance - 1) / 10
        if 1 <= bearing <= 60:
            threat_bearing_deg = 6 * bearing - 3

    return {
        "ara_active":          not rat,
        "rat":                 rat,
        "ra_corrective":       ra_corrective,
        "ra_sense":            ra_sense,
        "ra_description":      ra_description,
        "rac_dont_pass_below": rac_dont_pass_below,
        "rac_dont_pass_above": rac_dont_pass_above,
        "rac_dont_turn_left":  rac_dont_turn_left,
        "rac_dont_turn_right": rac_dont_turn_right,
        "mte":                 mte,
        "tti":                 tti,
        "threat_icao":         threat_icao,
        "threat_alt":          threat_alt,
        "threat_range_nm":     threat_range_nm,
        "threat_bearing_deg":  threat_bearing_deg,
        "sensitivity_level":   sensitivity_level,
        "ara_bits":            mv_bin[8:22],   # bits 9-22 for debug
        "rac_bits":            rac_bits,
    }


# ---------------------------------------------------------------------------
# Public decoders
# ---------------------------------------------------------------------------

def decode_df16_mv(msg: str) -> dict | None:
    """Decode DF16 (28-char hex). Extract SL from header, then decode MV field."""
    if len(msg) != 28:
        return None
    try:
        bits = _hex2bin(msg)
    except ValueError:
        return None
    if bits[:5] != "10000" or bits[32:40] != "00110000" or '1' in bits[60:88]:
        return None
    return _decode_acas_mv(bits[32:88], int(bits[8:11], 2))


def decode_df0_sensitivity(msg: str) -> int | None:
    """DF0 sensitivity level, header bits 9–11 (native/mode_s.c)."""
    if len(msg) != 14:
        return None
    try:
        bits = _hex2bin(msg)
    except ValueError:
        return None
    return int(bits[8:11], 2) if bits[:5] == "00000" else None


def decode_bds30(msg: str) -> dict | None:
    """Comm-B DF20/21 BDS 3,0 with register code 0x30."""
    if len(msg) != 28 or msg[8:10] != "30":
        return None
    try:
        bits = _hex2bin(msg)
    except ValueError:
        return None
    return _decode_acas_mv(bits[32:88]) if bits[:4] == "1010" else None


def decode_ra_payload(payload: str) -> dict | None:
    """Seven-byte TC28/2 ME or readsb acas_ra.bytes field."""
    if not isinstance(payload, str) or len(payload) != 14:
        return None
    try:
        bits = _hex2bin(payload)
    except ValueError:
        return None
    return _decode_acas_mv(bits)


# ---------------------------------------------------------------------------
# API endpoints
# ---------------------------------------------------------------------------

def _fmt_row(row: dict) -> dict:
    row = dict(row)
    row["operator_display"]        = format_operator(row.get("operator"))
    row["threat_operator_display"] = format_operator(row.get("threat_operator"))
    return row


@router.get("/events")
async def get_acas_events(
    days:  int = Query(30, ge=1, le=365),
    limit: int = Query(200, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    search: str = Query("", max_length=100),
    filter: str = Query("", pattern=r"^(all|confirmed|unconfirmed|active|corrective|preventive)?$"),
    start: float | None = Query(None, description="Unix time; used instead of days"),
    end: float | None = Query(None, description="Unix time"),
    since: float | None = Query(None, description="Only events written at or after this updated_ts"),
) -> list[dict]:
    rows = await page_queries.run(stats_db.query_acas_events, days, limit, offset, search, filter,
                                    start=start, end=end, since=since)
    return [_fmt_row(r) for r in rows]


@router.get("/stats")
async def get_acas_stats(
    days: int = Query(30, ge=1, le=365),
) -> dict:
    return await page_queries.run(stats_db.query_acas_stats, days)


@router.get("/timeline")
async def get_acas_timeline(
    days: int = Query(30, ge=1, le=365),
) -> list[dict]:
    return await page_queries.run(stats_db.query_acas_timeline, days)


@router.get("/context/{event_id}")
async def get_acas_context(event_id: int) -> dict:
    return await page_queries.run(stats_db.query_acas_context, event_id)


@router.get("/aircraft/{icao}")
async def get_acas_for_icao(
    icao:  str,
    limit: int = Query(10, ge=1, le=100),
) -> list[dict]:
    rows = await page_queries.run(stats_db.query_acas_for_icao, icao.upper(), limit)
    return [_fmt_row(r) for r in rows]

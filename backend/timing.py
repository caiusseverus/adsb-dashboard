"""
Real-time message timing API.

GET /api/timing/events?since_seq=<int>
  Returns all decoded DF messages with seq > since_seq (up to 5s worth).
  Designed for polling at 200 ms intervals; each response is compact.
  Opt in with message_field=1 for an extra position_age_s column and
  per-packet skipped (batch gap) and sampled_out (stride) counts.
  Adding motion=1 appends altitude_ft, ground_speed_kt, track_deg,
  vertical_rate_fpm, interval_us, elevation_deg and slant_range_nm.
  Unknown values are null. The interval is between decoded primary
  messages from the same aircraft, before any display filtering.

Response:
  {
    "now_us": <int>,   # current Beast-relative time estimate
    "events": [[seq, arrival_us, df, msg_len, signal_dbfs, source_class, icao, bearing_deg, range_nm, iid], ...]  # sorted ascending
  }
"""

from uuid import uuid4

from fastapi import APIRouter, Query

router = APIRouter(prefix="/api/timing")

_MAX_EVENTS = 5000   # hard cap per response (~2.5s at 2000 msg/s)
_TIMING_STREAM_ID = uuid4().hex


def message_field_batch(state, since_seq: int, epoch: str | None, limit: int, *, motion: bool = False) -> dict:
    stream, _, number = (epoch or "").partition(":")
    if epoch and (stream != _TIMING_STREAM_ID or not number.isdecimal()):
        since_seq = 0
    source_epoch = int(number) if number.isdecimal() and len(number) <= 20 else None
    now_us, current_epoch, seq, skipped, events = state.get_message_field_batch(
        since_seq, source_epoch, limit, motion=motion,
    )
    return {
        "now_us": now_us,
        "epoch": f"{_TIMING_STREAM_ID}:{current_epoch}",
        "seq": seq,
        "skipped": skipped,
        "sampled_out": 0,
        "events": events,
    }


def build_timing_page_events(state, window_s: float, since_seq: int, epoch: str | None) -> dict:
    # The micro timeline ranks over twice the visible window (at least 8 s).
    # Allow for the 650 ms render holdback and the plot's 500 ms buffer margin.
    retained_us = int((max(8.0, window_s * 2) + 1.15) * 1_000_000)
    stream_id, _, epoch_number = (epoch or "").partition(":")
    source_epoch = int(epoch_number) if stream_id == _TIMING_STREAM_ID and epoch_number.isdecimal() else None
    now_us, current_epoch, seq, events = state.get_timing_window_events(retained_us, since_seq, source_epoch)
    return {
        "now_us": now_us,
        "window_s": window_s,
        "epoch": f"{_TIMING_STREAM_ID}:{current_epoch}",
        "seq": seq,
        "events": events,
    }


def build_interrogator_lanes(state, window_s: float) -> dict:
    """Each active code's DF11 reply times over the last window_s seconds, in code order."""
    now_us, timeline = state.get_iid_timeline(window_s)
    lanes = [{"iid": iid, "arrivals_us": entry["arrivals_us"], "latest_icao": entry.get("latest_icao", "")}
             for iid, entry in sorted(timeline.items())]
    return {"now_us": now_us, "window_s": window_s, "lanes": lanes}


@router.get("/page")
async def timing_page_snapshot(
    timing_window_s: float = Query(5.0, ge=2, le=10),
    interrogator_window_s: float = Query(10.0, ge=2, le=60),
    since_seq: int = Query(0, ge=0),
    epoch: str | None = Query(None, max_length=64),
) -> dict:
    """Fallback for the multiplexed Timing stream."""
    return {
        "type": "timing_page",
        "timing": build_timing_page_events(router._state, timing_window_s, since_seq, epoch),
        "interrogators": build_interrogator_lanes(router._state, interrogator_window_s),
    }


@router.get("/events")
async def timing_events(
    since_seq: int = Query(0, ge=0, description="Return events with seq > since_seq"),
    iid: int | None = Query(None, description="Optional IID filter"),
    df11_only: bool = Query(False, description="Return only DF11 events"),
    message_field: bool = False,
    motion: bool = False,
    epoch: str | None = None,
) -> dict:
    iid_filter = iid if isinstance(iid, int) else None
    df11_filter = df11_only if isinstance(df11_only, bool) else False
    if message_field:
        packet = message_field_batch(router._state, since_seq, epoch, _MAX_EVENTS, motion=motion)
        events_raw = packet["events"]
    else:
        events_raw = router._state.get_timing_events(since_seq)
        packet = {"now_us": router._state.get_timing_now_us()}
    # Cap to avoid accidentally huge responses on first poll
    if len(events_raw) > _MAX_EVENTS:
        events_raw = events_raw[-_MAX_EVENTS:]
    if df11_filter or iid_filter is not None:
        events_raw = [
            event for event in events_raw
            if (not df11_filter or event[2] == 11) and (iid_filter is None or event[9] == iid_filter)
        ]
    packet["events"] = [list(event) for event in events_raw]
    return packet

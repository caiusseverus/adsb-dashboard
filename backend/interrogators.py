"""
DF11 interrogator identifier (IID) API.

GET /api/interrogators/timeline?window_s=10
  Returns the arrival times of each active code's replies over the last few seconds.
  Only DF11 replies are counted (the IID field is the lower 7 bits of the CRC
  syndrome for DF11, indicating which SSR interrogator triggered the reply).
"""

from fastapi import APIRouter, Query

router = APIRouter(prefix="/api/interrogators")


@router.get("/timeline")
async def get_timeline(window_s: float = Query(10, ge=2, le=60)) -> dict:
    """Return per-IID DF11 message timing for the last window_s seconds.

    Used to render timing-lane visualisations showing SSR interrogator rotation
    periods.  Returns:
        now_us:  current Beast-relative time estimate
        window_s: the requested window
        lanes:   list of {iid, arrivals_us: [int]} sorted by IID ascending
    """
    now_us, timeline = router._state.get_iid_timeline(window_s)
    lanes = sorted(
        [{"iid": iid, "arrivals_us": entry["arrivals_us"], "latest_icao": entry.get("latest_icao", "")}
         for iid, entry in timeline.items()],
        key=lambda x: x["iid"],
    )
    return {"now_us": now_us, "window_s": window_s, "lanes": lanes}

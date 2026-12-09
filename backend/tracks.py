"""FastAPI router exposing the in-memory track store."""

from typing import Annotated

from fastapi import APIRouter, Query

router = APIRouter()

# Injected by main.py after instantiation
_track_store = None


@router.get("/api/tracks")
def get_tracks() -> dict:
    """Return the full 30-minute history for every currently tracked aircraft."""
    if _track_store is None:
        return {}
    return _track_store.get_tracks()


@router.get("/api/tracks/updates")
def get_track_updates(
    cursor: Annotated[str | None, Query(max_length=64)] = None,
    icao: Annotated[str | None, Query(pattern=r"^[0-9a-fA-F]{6}$")] = None,
) -> dict:
    """Read full track history on first request, then only changes for this cursor."""
    if _track_store is None:
        return {"cursor": None, "reset": True, "first_sequences": {}, "tracks": {}}
    return _track_store.get_track_updates(cursor, icao.upper() if icao is not None else None)

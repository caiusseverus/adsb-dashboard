from __future__ import annotations

from dataclasses import dataclass
import math
import time
from typing import Any, Callable, Literal, Mapping


RadarPositionSource = Literal[
    "none",
    "radar",   # the place of the radar the code's timing follows, from the radar list
    "manual",  # the code's own pin, where no listed radar gives a place
]


@dataclass(frozen=True)
class RadarPosition:
    """One typed radar-position authority candidate or unavailable result."""

    source: RadarPositionSource
    lat: float | None
    lon: float | None
    cep_m: float | None
    updated_at: float | None
    config_epoch: int | None
    valid: bool
    quality: str
    provenance: Mapping[str, Any]

    def to_payload(self) -> dict[str, Any]:
        """Return the compatibility/API representation used by current consumers."""
        payload = {
            "source": self.source,
            "lat": self.lat,
            "lon": self.lon,
            "cep_m": self.cep_m,
            "updated_at": self.updated_at,
            "updated_ts": self.updated_at,
            "config_epoch": self.config_epoch,
            "valid": self.valid,
            "quality": self.quality,
            "provenance": dict(self.provenance),
            "authority_eligible": self.valid and self.source != "none",
        }
        payload.update(self.provenance)
        return payload


def _finite_number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def _valid_coordinates(lat: Any, lon: Any) -> tuple[float, float] | None:
    latitude = _finite_number(lat)
    longitude = _finite_number(lon)
    if latitude is None or longitude is None:
        return None
    if not -90.0 <= latitude <= 90.0 or not -180.0 <= longitude <= 180.0:
        return None
    return latitude, longitude


def _optional_cep(value: Any) -> float | None:
    cep_m = _finite_number(value)
    return cep_m if cep_m is not None and cep_m > 0.0 else None


def _optional_timestamp(value: Any) -> float | None:
    timestamp = _finite_number(value)
    return timestamp if timestamp is not None and timestamp > 0.0 else None


def _config_epoch(model: Any, source: str) -> int | None:
    value = getattr(model, f"{source}_config_epoch", None)
    if value is None:
        value = getattr(model, "position_config_epoch", None)
    if isinstance(value, bool):
        return None
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _explicit_config_epoch(model: Any, field: str) -> int | None:
    value = getattr(model, field, None)
    if isinstance(value, bool):
        return None
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _none_position(reason: str = "unavailable") -> RadarPosition:
    return RadarPosition(
        source="none",
        lat=None,
        lon=None,
        cep_m=None,
        updated_at=None,
        config_epoch=None,
        valid=False,
        quality="unavailable",
        provenance={"reason": reason},
    )


class RadarPositionResolver:
    """Canonical radar-position candidate builder and authority selector.

    A code's position is that of the radar its timing follows, from the radar list (its pin, or its
    fits where they override the pin or it has none); else the code's own pin; else none.
    """

    def __init__(self) -> None:
        self.radar_place: Callable[[int], Mapping[str, Any] | None] | None = None

    def _listed(self, model: Any) -> RadarPosition | None:
        iid = getattr(model, "iid", None)
        if self.radar_place is None or not isinstance(iid, int):
            return None
        place = self.radar_place(iid)
        coordinates = _valid_coordinates(place.get("lat"), place.get("lon")) if place else None
        if coordinates is None:
            return None
        return RadarPosition(
            source="radar",
            lat=coordinates[0],
            lon=coordinates[1],
            cep_m=None,
            updated_at=None,
            config_epoch=None,
            valid=True,
            quality="pin" if place.get("source") == "pin" else "fits",
            provenance={
                "method": "radar_list",
                "track_id": place.get("track_id"),
                "place": place.get("source"),
                "radar_period_s": place.get("period_s"),
            },
        )

    def resolve(self, model: Any) -> RadarPosition:
        if model is None:
            return _none_position()

        resolution_mode = getattr(model, "resolution_mode", None)
        if resolution_mode == "locked_unresolvable":
            return _none_position("locked_unresolvable")

        listed = self._listed(model)
        if listed is not None:
            return listed

        # A code's own pin is ground truth whether or not it was locked (owner, 2026-12-12).
        coordinates = _valid_coordinates(
            getattr(model, "manual_lat", None),
            getattr(model, "manual_lon", None),
        )
        if coordinates is not None:
            return RadarPosition(
                source="manual",
                lat=coordinates[0],
                lon=coordinates[1],
                cep_m=None,
                updated_at=_optional_timestamp(getattr(model, "manual_updated_ts", None)),
                config_epoch=_config_epoch(model, "manual"),
                valid=True,
                quality="operator_locked" if resolution_mode == "locked_position" else "pin",
                provenance={
                    "method": "manual",
                    "note": getattr(model, "manual_note", None),
                },
            )

        return _none_position()


_resolver = RadarPositionResolver()


def set_radar_place_source(radar_place: Callable[[int], Mapping[str, Any] | None] | None) -> None:
    """main.py: where each code's radar is, from the radar list (``OriginUpdates.place``)."""
    _resolver.radar_place = radar_place


def resolve_radar_position(model: Any) -> RadarPosition:
    return _resolver.resolve(model)


def get_authoritative_radar_position(model: Any) -> dict[str, Any]:
    """Return the canonical position as a compatibility dictionary."""
    return resolve_radar_position(model).to_payload()

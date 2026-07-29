from __future__ import annotations

from dataclasses import dataclass
import math
import time
from typing import Any, Callable, Literal, Mapping


RadarPositionSource = Literal[
    "none",
    "manual",
    "coincident_illumination",
    "fm",
    "tdoa",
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
    """Canonical radar-position candidate builder and authority selector."""

    def __init__(
        self,
        *,
        fm_max_age_s: float = 120.0,
        ci_max_age_s: float = 120.0,
        future_clock_skew_s: float = 5.0,
        now_fn: Callable[[], float] = time.time,
    ) -> None:
        self._fm_max_age_s = fm_max_age_s
        self._ci_max_age_s = ci_max_age_s
        self._future_clock_skew_s = future_clock_skew_s
        self._now_fn = now_fn

    def _ci_eligibility(self, model: Any) -> tuple[bool, str | None]:
        if not bool(getattr(model, "ci_valid", False)):
            return False, "solver_invalid"
        quality = str(getattr(model, "ci_quality", "") or "")
        if quality not in {"accepted", "operational"}:
            return False, "quality_ineligible"
        updated_at = _optional_timestamp(getattr(model, "ci_last_updated", None))
        if updated_at is None:
            return False, "missing_updated_at"
        age_s = self._now_fn() - updated_at
        if age_s < -self._future_clock_skew_s:
            return False, "future_updated_at"
        if age_s > self._ci_max_age_s:
            return False, "stale"
        config_epoch = _explicit_config_epoch(model, "ci_config_epoch")
        current_epoch = _config_epoch(model, "position")
        retired_epoch = _explicit_config_epoch(model, "ci_retired_config_epoch")
        if (
            config_epoch is None
            or current_epoch is None
            or config_epoch != current_epoch
            or config_epoch == retired_epoch
        ):
            return False, "config_epoch_mismatch"
        if int(getattr(model, "ci_solve_epoch", 0) or 0) <= 0:
            return False, "missing_solve_epoch"
        return True, None

    def _fm_eligibility(self, model: Any) -> tuple[bool, str | None]:
        if not bool(getattr(model, "fm_valid", False)):
            return False, "solver_invalid"
        quality = str(getattr(model, "fm_quality", "") or "")
        if quality not in {"accepted", "operational"}:
            return False, "quality_ineligible"
        updated_at = _optional_timestamp(getattr(model, "fm_updated_ts", None))
        if updated_at is None:
            return False, "missing_updated_at"
        age_s = self._now_fn() - updated_at
        if age_s < -self._future_clock_skew_s:
            return False, "future_updated_at"
        if age_s > self._fm_max_age_s:
            return False, "stale"
        config_epoch = _explicit_config_epoch(model, "fm_config_epoch")
        current_epoch = _config_epoch(model, "position")
        if config_epoch is None or current_epoch is None or config_epoch != current_epoch:
            return False, "config_epoch_mismatch"
        if int(getattr(model, "fm_solve_epoch", 0) or 0) <= 0:
            return False, "missing_solve_epoch"
        return True, None

    def candidates(self, model: Any) -> tuple[RadarPosition, ...]:
        if model is None:
            return ()

        candidates: list[RadarPosition] = []

        ci_coordinates = _valid_coordinates(
            getattr(model, "ci_lat", None),
            getattr(model, "ci_lon", None),
        )
        if ci_coordinates is not None:
            ci_valid, invalid_reason = self._ci_eligibility(model)
            provenance = dict(getattr(model, "ci_provenance", None) or {})
            provenance.update({
                "method": "coincident_illumination",
                "solver_source": getattr(model, "ci_source", None),
                "n_pairs": int(getattr(model, "ci_n_pairs", 0) or 0),
                "solve_epoch": int(getattr(model, "ci_solve_epoch", 0) or 0),
            })
            if invalid_reason is not None:
                provenance["ineligible_reason"] = invalid_reason
            candidates.append(RadarPosition(
                source="coincident_illumination",
                lat=ci_coordinates[0],
                lon=ci_coordinates[1],
                cep_m=_optional_cep(getattr(model, "ci_cep_m", None)),
                updated_at=_optional_timestamp(getattr(model, "ci_last_updated", None)),
                config_epoch=_explicit_config_epoch(model, "ci_config_epoch"),
                valid=ci_valid,
                quality=str(getattr(model, "ci_quality", None) or "unavailable"),
                provenance=provenance,
            ))

        fm_coordinates = _valid_coordinates(
            getattr(model, "fm_lat", None),
            getattr(model, "fm_lon", None),
        )
        if fm_coordinates is not None:
            fm_valid, invalid_reason = self._fm_eligibility(model)
            provenance = dict(getattr(model, "fm_provenance", None) or {})
            provenance.update({
                "method": "forward_model",
                "solver_source": getattr(model, "fm_source", None),
                "n_observations": int(getattr(model, "fm_n_observations", 0) or 0),
                "solve_epoch": int(getattr(model, "fm_solve_epoch", 0) or 0),
            })
            if invalid_reason is not None:
                provenance["ineligible_reason"] = invalid_reason
            candidates.append(RadarPosition(
                source="fm",
                lat=fm_coordinates[0],
                lon=fm_coordinates[1],
                cep_m=_optional_cep(getattr(model, "fm_cep_m", None)),
                updated_at=_optional_timestamp(getattr(model, "fm_updated_ts", None)),
                config_epoch=_explicit_config_epoch(model, "fm_config_epoch"),
                valid=fm_valid,
                quality=str(getattr(model, "fm_quality", None) or "unavailable"),
                provenance=provenance,
            ))

        tdoa_coordinates = _valid_coordinates(
            getattr(model, "lat", None),
            getattr(model, "lon", None),
        )
        if tdoa_coordinates is not None and not bool(getattr(model, "multi_radar_flag", False)):
            candidates.append(RadarPosition(
                source="tdoa",
                lat=tdoa_coordinates[0],
                lon=tdoa_coordinates[1],
                cep_m=_optional_cep(getattr(model, "cep_m", None)),
                updated_at=_optional_timestamp(getattr(model, "last_updated", None)),
                config_epoch=_config_epoch(model, "tdoa"),
                valid=False,
                quality="solver_disabled",
                provenance={
                    "method": "tdoa",
                    "n_pairs": int(getattr(model, "n_pairs", 0) or 0),
                    "ineligible_reason": "solver_disabled",
                },
            ))

        candidates.sort(key=lambda candidate: (
            candidate.cep_m is None,
            candidate.cep_m if candidate.cep_m is not None else math.inf,
        ))
        return tuple(candidates)

    def resolve(self, model: Any) -> RadarPosition:
        if model is None:
            return _none_position()

        resolution_mode = getattr(model, "resolution_mode", None)
        if resolution_mode == "locked_unresolvable":
            return _none_position("locked_unresolvable")

        if resolution_mode == "locked_position":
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
                    quality="operator_locked",
                    provenance={
                        "method": "manual",
                        "note": getattr(model, "manual_note", None),
                    },
                )

        candidates = tuple(candidate for candidate in self.candidates(model) if candidate.valid)
        return candidates[0] if candidates else _none_position()


_resolver = RadarPositionResolver()


def get_radar_position_candidates(model: Any) -> tuple[RadarPosition, ...]:
    return _resolver.candidates(model)


def resolve_radar_position(model: Any) -> RadarPosition:
    return _resolver.resolve(model)


def get_authoritative_radar_position(model: Any) -> dict[str, Any]:
    """Return the canonical position as a compatibility dictionary."""
    return resolve_radar_position(model).to_payload()

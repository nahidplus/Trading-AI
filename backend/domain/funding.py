"""Phase-0 funding-rate normalization contract.

The Blueprint Unit-contract acceptance gate (section 3.3) and Work Plan 0.3
require funding to be comparable across venues only on a declared common time
basis while preserving the native rate and native interval exactly as
reported. This module owns that deterministic, transport-neutral
normalization.

Venue-specific native interval facts (for example the exact hours a venue
funds) remain source-onboarding inputs and are not guessed here. The math that
makes any explicit native interval comparable on a ``1h``, ``8h`` or
``annualized`` basis is this contract.

Annualization uses an explicit 365-day convention exposed as
``FUNDING_ANNUALIZATION_DAYS`` so derived values are reproducible and
documented. The convention is a domain constant, not a source fact.

Normalization linearly scales the simple rate reported for one native interval;
annualization is not a compounding projection. Arithmetic is Decimal-exact when
the target/native ratio has a terminating decimal expansion, including standard
funding intervals (1h, 2h, 4h, 8h). Non-terminating results use a fixed
50-significant-digit, half-even policy independent of ambient Decimal context.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
from enum import Enum
from typing import Any, Mapping

from backend.domain.units import CanonicalQuantity, CanonicalUnit, UnitKind


FUNDING_SCHEMA_VERSION = "1.0"
FUNDING_ANNUALIZATION_DAYS = 365
_SECONDS_PER_DAY = 86_400
_NORMALIZATION_DECIMAL_PRECISION = 50


class FundingHorizon(str, Enum):
    """Common normalized funding horizons required by the unit contract."""

    ONE_HOUR = "1h"
    EIGHT_HOUR = "8h"
    ANNUALIZED = "annualized"


HORIZON_PERIOD_SECONDS: Mapping[FundingHorizon, int] = {
    FundingHorizon.ONE_HOUR: 3_600,
    FundingHorizon.EIGHT_HOUR: 28_800,
    FundingHorizon.ANNUALIZED: FUNDING_ANNUALIZATION_DAYS * _SECONDS_PER_DAY,
}

_FUNDING_RATE_SET_FIELDS = frozenset(
    {
        "schema_version",
        "native_rate",
        "native_interval_seconds",
        "hourly",
        "eight_hour",
        "annualized",
    }
)


def normalize_funding_rate(
    *,
    native_rate: CanonicalQuantity,
    horizon: FundingHorizon,
) -> CanonicalQuantity:
    """Scale a native funding rate to one explicit normalized horizon.

    The returned quantity uses a ``rate`` unit whose period equals the target
    horizon so the derived value carries its own interval semantics. Negative
    and zero funding rates are preserved; only the unit must be a ``rate``.
    Scaling is Decimal-exact for terminating results; otherwise it uses the
    module's fixed precision and rounding policy.
    """

    if not isinstance(native_rate, CanonicalQuantity):
        raise TypeError("native_rate must be a CanonicalQuantity")
    if native_rate.unit.kind is not UnitKind.RATE:
        raise ValueError("native_rate must use a rate unit")
    if not isinstance(horizon, FundingHorizon):
        raise TypeError("horizon must be a FundingHorizon")

    native_period = native_rate.unit.rate_period_seconds
    if native_period is None:
        raise ValueError("native_rate unit requires rate_period_seconds")
    target_period = HORIZON_PERIOD_SECONDS[horizon]
    # Do not inherit caller-modifiable Decimal context: non-terminating ratios
    # (for example, a 3h native interval normalized to 1h) must serialize
    # identically in every process.
    with localcontext() as context:
        context.prec = _NORMALIZATION_DECIMAL_PRECISION
        context.rounding = ROUND_HALF_EVEN
        normalized_value = (
            native_rate.value * Decimal(target_period) / Decimal(native_period)
        )
    return CanonicalQuantity(
        value=normalized_value,
        unit=CanonicalUnit.rate(target_period),
    )


@dataclass(frozen=True, slots=True)
class FundingRateSet:
    """Native funding rate plus its deterministic normalized forms.

    ``native_interval_seconds`` is the interval exactly as reported by the
    source and must agree with the native rate unit's period; the record
    refuses to normalize a rate whose declared interval contradicts its unit.
    """

    native_rate: CanonicalQuantity
    native_interval_seconds: int
    hourly: CanonicalQuantity
    eight_hour: CanonicalQuantity
    annualized: CanonicalQuantity
    schema_version: str = FUNDING_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if self.schema_version != FUNDING_SCHEMA_VERSION:
            raise ValueError(
                "schema_version must be "
                f"{FUNDING_SCHEMA_VERSION!r} for FundingRateSet"
            )
        if not isinstance(self.native_rate, CanonicalQuantity):
            raise TypeError("native_rate must be a CanonicalQuantity")
        if self.native_rate.unit.kind is not UnitKind.RATE:
            raise ValueError("native_rate must use a rate unit")
        if isinstance(self.native_interval_seconds, bool) or not isinstance(
            self.native_interval_seconds,
            int,
        ):
            raise TypeError("native_interval_seconds must be an integer")
        if self.native_interval_seconds <= 0:
            raise ValueError("native_interval_seconds must be positive")
        if self.native_rate.unit.rate_period_seconds != self.native_interval_seconds:
            raise ValueError(
                "native_interval_seconds must match the native rate unit period"
            )
        _require_rate_period(self.hourly, HORIZON_PERIOD_SECONDS[FundingHorizon.ONE_HOUR])
        _require_rate_period(
            self.eight_hour,
            HORIZON_PERIOD_SECONDS[FundingHorizon.EIGHT_HOUR],
        )
        _require_rate_period(
            self.annualized,
            HORIZON_PERIOD_SECONDS[FundingHorizon.ANNUALIZED],
        )
        expected_values = {
            "hourly": normalize_funding_rate(
                native_rate=self.native_rate,
                horizon=FundingHorizon.ONE_HOUR,
            ),
            "eight_hour": normalize_funding_rate(
                native_rate=self.native_rate,
                horizon=FundingHorizon.EIGHT_HOUR,
            ),
            "annualized": normalize_funding_rate(
                native_rate=self.native_rate,
                horizon=FundingHorizon.ANNUALIZED,
            ),
        }
        for field_name, expected in expected_values.items():
            if getattr(self, field_name) != expected:
                raise ValueError(
                    f"{field_name} funding value must equal normalization of "
                    "native_rate"
                )

    @classmethod
    def from_native(
        cls,
        native_rate: CanonicalQuantity,
        *,
        native_interval_seconds: int | None = None,
    ) -> FundingRateSet:
        """Build the complete set from one explicitly-intervaled native rate."""

        if not isinstance(native_rate, CanonicalQuantity):
            raise TypeError("native_rate must be a CanonicalQuantity")
        if native_rate.unit.kind is not UnitKind.RATE:
            raise ValueError("native_rate must use a rate unit")
        period = native_rate.unit.rate_period_seconds
        if native_interval_seconds is None:
            native_interval_seconds = period
        return cls(
            native_rate=native_rate,
            native_interval_seconds=native_interval_seconds,
            hourly=normalize_funding_rate(
                native_rate=native_rate,
                horizon=FundingHorizon.ONE_HOUR,
            ),
            eight_hour=normalize_funding_rate(
                native_rate=native_rate,
                horizon=FundingHorizon.EIGHT_HOUR,
            ),
            annualized=normalize_funding_rate(
                native_rate=native_rate,
                horizon=FundingHorizon.ANNUALIZED,
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "native_rate": self.native_rate.to_dict(),
            "native_interval_seconds": self.native_interval_seconds,
            "hourly": self.hourly.to_dict(),
            "eight_hour": self.eight_hour.to_dict(),
            "annualized": self.annualized.to_dict(),
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> FundingRateSet:
        _validate_mapping_fields(
            payload,
            _FUNDING_RATE_SET_FIELDS,
            "funding rate set",
        )
        if payload["schema_version"] != FUNDING_SCHEMA_VERSION:
            raise ValueError(
                "schema_version must be "
                f"{FUNDING_SCHEMA_VERSION!r} for FundingRateSet"
            )
        return cls(
            native_rate=CanonicalQuantity.from_dict(payload["native_rate"]),
            native_interval_seconds=payload["native_interval_seconds"],
            hourly=CanonicalQuantity.from_dict(payload["hourly"]),
            eight_hour=CanonicalQuantity.from_dict(payload["eight_hour"]),
            annualized=CanonicalQuantity.from_dict(payload["annualized"]),
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> FundingRateSet:
        return cls.from_dict(_decode_json_object(payload, "funding rate set"))


def _require_rate_period(quantity: CanonicalQuantity, period_seconds: int) -> None:
    if not isinstance(quantity, CanonicalQuantity):
        raise TypeError("normalized funding value must be a CanonicalQuantity")
    if quantity.unit.kind is not UnitKind.RATE:
        raise ValueError("normalized funding value must use a rate unit")
    if quantity.unit.rate_period_seconds != period_seconds:
        raise ValueError(
            "normalized funding unit period must match its declared horizon"
        )


def _canonical_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(
        payload,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _decode_json_object(payload: str, label: str) -> dict[str, Any]:
    if not isinstance(payload, str):
        raise TypeError("payload must be a JSON string")
    decoded = json.loads(payload)
    if not isinstance(decoded, dict):
        raise ValueError(f"{label} JSON must contain an object")
    return decoded


def _validate_mapping_fields(
    payload: Mapping[str, Any],
    expected_fields: frozenset[str],
    label: str,
) -> None:
    if not isinstance(payload, Mapping):
        raise TypeError("payload must be a mapping")
    payload_fields = set(payload)
    missing_fields = expected_fields - payload_fields
    unknown_fields = payload_fields - expected_fields
    if missing_fields:
        raise ValueError(
            f"{label} payload is missing fields: "
            + ", ".join(sorted(missing_fields))
        )
    if unknown_fields:
        raise ValueError(
            f"{label} payload has unknown fields: "
            + ", ".join(sorted(str(field) for field in unknown_fields))
        )

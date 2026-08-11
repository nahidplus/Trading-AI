from decimal import Decimal, localcontext

import pytest

from backend.domain import (
    FUNDING_ANNUALIZATION_DAYS,
    FUNDING_SCHEMA_VERSION,
    FundingHorizon,
    FundingRateSet,
    HORIZON_PERIOD_SECONDS,
    normalize_funding_rate,
)
from backend.domain.units import CanonicalQuantity, CanonicalUnit


SECONDS_PER_DAY = 86_400


def rate(period_seconds):
    return CanonicalUnit.rate(period_seconds)


def funding(period_seconds, value):
    return CanonicalQuantity(value, rate(period_seconds))


def value_of(quantity):
    return quantity.value


def period_of(quantity):
    return quantity.unit.rate_period_seconds


def test_eight_hour_native_normalizes_to_all_horizons_exactly():
    native = funding(28_800, "0.0001")

    hourly = normalize_funding_rate(
        native_rate=native,
        horizon=FundingHorizon.ONE_HOUR,
    )
    eight_hour = normalize_funding_rate(
        native_rate=native,
        horizon=FundingHorizon.EIGHT_HOUR,
    )
    annualized = normalize_funding_rate(
        native_rate=native,
        horizon=FundingHorizon.ANNUALIZED,
    )

    assert value_of(hourly) == Decimal("0.0000125")
    assert period_of(hourly) == 3_600
    assert value_of(eight_hour) == Decimal("0.0001")
    assert period_of(eight_hour) == 28_800
    assert value_of(annualized) == Decimal("0.1095")
    assert period_of(annualized) == FUNDING_ANNUALIZATION_DAYS * SECONDS_PER_DAY


def test_one_hour_native_scales_up_to_eight_hour_and_annualized():
    native = funding(3_600, "0.0001")

    assert value_of(
        normalize_funding_rate(
            native_rate=native,
            horizon=FundingHorizon.EIGHT_HOUR,
        )
    ) == Decimal("0.0008")
    assert value_of(
        normalize_funding_rate(
            native_rate=native,
            horizon=FundingHorizon.ANNUALIZED,
        )
    ) == Decimal("0.876")


def test_four_hour_native_interval_supports_heterogeneous_venue_semantics():
    native = funding(14_400, "0.0001")

    assert value_of(
        normalize_funding_rate(
            native_rate=native,
            horizon=FundingHorizon.ONE_HOUR,
        )
    ) == Decimal("0.000025")
    assert value_of(
        normalize_funding_rate(
            native_rate=native,
            horizon=FundingHorizon.EIGHT_HOUR,
        )
    ) == Decimal("0.0002")
    assert value_of(
        normalize_funding_rate(
            native_rate=native,
            horizon=FundingHorizon.ANNUALIZED,
        )
    ) == Decimal("0.219")


def test_negative_funding_rate_preserves_sign():
    native = funding(28_800, "-0.0001")

    annualized = normalize_funding_rate(
        native_rate=native,
        horizon=FundingHorizon.ANNUALIZED,
    )

    assert value_of(annualized) == Decimal("-0.1095")


def test_zero_funding_rate_normalizes_to_zero_on_every_horizon():
    native = funding(28_800, "0")

    for horizon in FundingHorizon:
        assert value_of(
            normalize_funding_rate(native_rate=native, horizon=horizon)
        ) == Decimal("0")


def test_horizon_period_table_is_explicit_and_complete():
    assert set(HORIZON_PERIOD_SECONDS) == set(FundingHorizon)
    assert HORIZON_PERIOD_SECONDS[FundingHorizon.ONE_HOUR] == 3_600
    assert HORIZON_PERIOD_SECONDS[FundingHorizon.EIGHT_HOUR] == 28_800
    assert HORIZON_PERIOD_SECONDS[FundingHorizon.ANNUALIZED] == (
        FUNDING_ANNUALIZATION_DAYS * SECONDS_PER_DAY
    )
    assert FUNDING_ANNUALIZATION_DAYS == 365


def test_funding_rate_set_bundles_native_and_all_normalized_forms():
    funding_set = FundingRateSet.from_native(
        funding(28_800, "0.0001"),
        native_interval_seconds=28_800,
    )

    assert funding_set.schema_version == FUNDING_SCHEMA_VERSION
    assert value_of(funding_set.native_rate) == Decimal("0.0001")
    assert funding_set.native_interval_seconds == 28_800
    assert value_of(funding_set.hourly) == Decimal("0.0000125")
    assert value_of(funding_set.eight_hour) == Decimal("0.0001")
    assert value_of(funding_set.annualized) == Decimal("0.1095")


def test_funding_rate_set_defaults_interval_to_native_rate_unit_period():
    funding_set = FundingRateSet.from_native(funding(14_400, "0.0001"))

    assert funding_set.native_interval_seconds == 14_400
    assert value_of(funding_set.eight_hour) == Decimal("0.0002")


def test_funding_rate_set_serialization_round_trips_exactly():
    funding_set = FundingRateSet.from_native(funding(28_800, "0.0001"))

    assert FundingRateSet.from_dict(funding_set.to_dict()) == funding_set
    assert FundingRateSet.from_json(funding_set.to_json()) == funding_set


def test_funding_rate_set_rejects_declared_interval_contradicting_unit():
    with pytest.raises(ValueError, match="must match the native rate unit period"):
        FundingRateSet.from_native(
            funding(28_800, "0.0001"),
            native_interval_seconds=3_600,
        )


def test_funding_rate_set_rejects_non_positive_interval():
    with pytest.raises(ValueError, match="positive"):
        FundingRateSet.from_native(
            funding(28_800, "0.0001"),
            native_interval_seconds=0,
        )


def test_funding_rate_set_rejects_derived_quantity_with_wrong_horizon_period():
    with pytest.raises(ValueError, match="must match its declared horizon"):
        FundingRateSet(
            native_rate=funding(28_800, "0.0001"),
            native_interval_seconds=28_800,
            hourly=CanonicalQuantity("0.0000125", rate(7_200)),
            eight_hour=CanonicalQuantity("0.0001", rate(28_800)),
            annualized=CanonicalQuantity("0.1095", rate(31_536_000)),
        )


def test_funding_rate_set_rejects_derived_value_contradicting_native_rate():
    valid = FundingRateSet.from_native(funding(28_800, "0.0001"))
    payload = valid.to_dict()
    payload["hourly"]["value"] = "999"

    with pytest.raises(ValueError, match="must equal normalization"):
        FundingRateSet.from_dict(payload)


def test_non_terminating_normalization_is_independent_of_decimal_context():
    native = funding(10_800, "0.0001")

    with localcontext() as context:
        context.prec = 10
        low_context_result = normalize_funding_rate(
            native_rate=native,
            horizon=FundingHorizon.ONE_HOUR,
        )
    with localcontext() as context:
        context.prec = 40
        high_context_result = normalize_funding_rate(
            native_rate=native,
            horizon=FundingHorizon.ONE_HOUR,
        )

    assert low_context_result == high_context_result


def test_normalize_funding_rate_requires_rate_unit():
    with pytest.raises(ValueError, match="rate unit"):
        normalize_funding_rate(
            native_rate=CanonicalQuantity("0.01", CanonicalUnit.percentage()),
            horizon=FundingHorizon.ONE_HOUR,
        )


def test_normalize_funding_rate_requires_funding_horizon():
    with pytest.raises(TypeError, match="FundingHorizon"):
        normalize_funding_rate(
            native_rate=funding(28_800, "0.0001"),
            horizon="1h",
        )


def test_funding_contract_rejects_float_authority():
    with pytest.raises(TypeError, match="float"):
        CanonicalQuantity(0.0001, rate(28_800))


def test_from_dict_rejects_unknown_or_missing_fields():
    payload = FundingRateSet.from_native(funding(28_800, "0.0001")).to_dict()
    with pytest.raises(ValueError, match="unknown fields"):
        FundingRateSet.from_dict({**payload, "extra": 1})
    with pytest.raises(ValueError, match="missing fields"):
        FundingRateSet.from_dict(
            {key: value for key, value in payload.items() if key != "hourly"}
        )

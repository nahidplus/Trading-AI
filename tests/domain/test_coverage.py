import pytest

from backend.domain import (
    CoverageInput,
    CoverageMethod,
    SourceHealthState,
    SupportState,
    calculate_coverage,
)


def source(
    name,
    *,
    support=SupportState.SUPPORTED,
    health=SourceHealthState.HEALTHY,
    observed=True,
    eligible_notional=None,
    observed_notional=None,
):
    return CoverageInput(
        source=name,
        support_state=support,
        health=health,
        observed=observed,
        eligible_notional=eligible_notional,
        observed_notional=observed_notional,
    )


def test_eligible_notional_coverage_weights_sources_by_expected_contribution():
    summary = calculate_coverage(
        (
            source(
                "binance",
                eligible_notional=70.0,
                observed_notional=70.0,
            ),
            source(
                "mexc",
                health=SourceHealthState.UNAVAILABLE,
                observed=False,
                eligible_notional=30.0,
            ),
        )
    )

    assert summary.method is CoverageMethod.ELIGIBLE_NOTIONAL
    assert summary.expected_source_count == 2
    assert summary.observed_source_count == 1
    assert summary.expected_notional == 100.0
    assert summary.observed_notional == 70.0
    assert summary.score == 0.7


def test_unsupported_and_unknown_sources_do_not_inflate_denominator():
    summary = calculate_coverage(
        (
            source("binance"),
            source("unknown", support=SupportState.UNKNOWN, observed=False),
            source(
                "unsupported",
                support=SupportState.UNSUPPORTED,
                observed=False,
            ),
        )
    )

    assert summary.method is CoverageMethod.SOURCE_COUNT
    assert summary.expected_source_count == 1
    assert summary.observed_source_count == 1
    assert summary.score == 1.0


def test_missing_notional_uses_explicit_source_count_fallback():
    summary = calculate_coverage(
        (
            source("binance"),
            source(
                "bybit",
                health=SourceHealthState.QUARANTINED,
                observed=False,
            ),
        )
    )

    assert summary.method is CoverageMethod.SOURCE_COUNT
    assert summary.score == 0.5
    assert summary.expected_notional is None


def test_no_supported_capability_produces_unavailable_coverage():
    summary = calculate_coverage(
        (source("unknown", support=SupportState.UNKNOWN, observed=False),)
    )

    assert summary.method is CoverageMethod.UNAVAILABLE
    assert summary.score is None


def test_input_order_does_not_change_coverage_result():
    first = source("binance")
    second = source("bybit", observed=False)

    assert calculate_coverage((first, second)) == calculate_coverage(
        (second, first)
    )


@pytest.mark.parametrize(
    "item",
    [
        lambda: source("x", support=SupportState.UNKNOWN),
        lambda: source(
            "x",
            health=SourceHealthState.UNAVAILABLE,
            observed=True,
        ),
        lambda: source("x", observed=False, observed_notional=1.0),
        lambda: source("x", observed=True, observed_notional=1.0),
        lambda: source(
            "x",
            eligible_notional=1.0,
            observed_notional=2.0,
        ),
    ],
)
def test_impossible_or_fabricated_coverage_input_is_rejected(item):
    with pytest.raises(ValueError):
        item()


def test_duplicate_source_identity_is_rejected():
    with pytest.raises(ValueError, match="unique"):
        calculate_coverage((source("BINANCE"), source("binance")))

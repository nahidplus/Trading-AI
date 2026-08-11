import pytest

from backend.domain.model_governance import (
    REQUIRED_MARKET_REGIMES,
    REQUIRED_PROMOTION_CRITERIA,
    MarketRegime,
    PromotionCheck,
    PromotionCriterion,
    PromotionDecision,
    RegimeCoveragePolicy,
    RegimeEvidence,
    assess_regime_coverage,
    evaluate_model_promotion,
)


REGIME_POLICY = RegimeCoveragePolicy(
    minimum_samples_per_regime=100,
    minimum_oos_windows_per_regime=2,
)


def regime_evidence(regime, samples=100, windows=2):
    return RegimeEvidence(
        regime,
        samples,
        windows,
        f"artifact://regime/{regime.value}",
    )


def complete_regime_result():
    return assess_regime_coverage(
        tuple(regime_evidence(regime) for regime in REQUIRED_MARKET_REGIMES),
        REGIME_POLICY,
    )


def passing_checks():
    return tuple(
        PromotionCheck(criterion, True, f"artifact://gate/{criterion.value}")
        for criterion in REQUIRED_PROMOTION_CRITERIA
    )


def test_required_regime_taxonomy_matches_blueprint():
    assert set(REQUIRED_MARKET_REGIMES) == {
        MarketRegime.SUSTAINED_BULL,
        MarketRegime.SUSTAINED_BEAR,
        MarketRegime.RANGE,
        MarketRegime.HIGH_VOLATILITY,
        MarketRegime.LOW_VOLATILITY,
        MarketRegime.LIQUIDATION_CASCADE,
        MarketRegime.MACRO_SHOCK,
        MarketRegime.BTC_LED_BROAD_MOVE,
        MarketRegime.ALTCOIN_ROTATION,
    }


def test_complete_regime_coverage_requires_samples_and_oos_windows():
    result = complete_regime_result()

    assert result.complete
    assert result.missing_regimes == ()
    assert result.insufficient_regimes == ()


def test_missing_or_insufficient_regime_keeps_coverage_incomplete():
    evidence = tuple(
        regime_evidence(
            regime,
            samples=99 if regime is MarketRegime.MACRO_SHOCK else 100,
        )
        for regime in REQUIRED_MARKET_REGIMES
        if regime is not MarketRegime.ALTCOIN_ROTATION
    )

    result = assess_regime_coverage(evidence, REGIME_POLICY)

    assert not result.complete
    assert result.missing_regimes == (MarketRegime.ALTCOIN_ROTATION,)
    assert result.insufficient_regimes == (MarketRegime.MACRO_SHOCK,)


def test_missing_promotion_evidence_remains_shadow():
    checks = passing_checks()[:-1]

    result = evaluate_model_promotion(
        checks,
        complete_regime_result(),
        approval_granted=True,
    )

    assert result.decision is PromotionDecision.SHADOW
    assert result.missing_criteria == (PromotionCriterion.ROLLBACK_READINESS,)


def test_failed_mandatory_criterion_rejects_candidate():
    checks = tuple(
        PromotionCheck(
            check.criterion,
            check.criterion is not PromotionCriterion.OOS_NET_EV,
            check.evidence_reference,
        )
        for check in passing_checks()
    )

    result = evaluate_model_promotion(
        checks,
        complete_regime_result(),
        approval_granted=True,
    )

    assert result.decision is PromotionDecision.REJECTED
    assert result.failed_criteria == (PromotionCriterion.OOS_NET_EV,)


def test_incomplete_regime_coverage_remains_shadow_not_promoted():
    incomplete = assess_regime_coverage(
        (regime_evidence(MarketRegime.SUSTAINED_BULL),),
        REGIME_POLICY,
    )

    result = evaluate_model_promotion(
        passing_checks(),
        incomplete,
        approval_granted=True,
    )

    assert result.decision is PromotionDecision.SHADOW
    assert not result.regime_coverage_complete


def test_all_evidence_still_requires_explicit_approval():
    result = evaluate_model_promotion(
        passing_checks(),
        complete_regime_result(),
        approval_granted=False,
    )

    assert result.decision is PromotionDecision.SHADOW
    assert not result.approval_granted


def test_all_gates_and_explicit_approval_allow_promotion():
    result = evaluate_model_promotion(
        passing_checks(),
        complete_regime_result(),
        approval_granted=True,
    )

    assert result.decision is PromotionDecision.PROMOTE


def test_duplicate_regime_or_promotion_evidence_is_rejected():
    duplicate_regime = regime_evidence(MarketRegime.RANGE)
    with pytest.raises(ValueError, match="unique"):
        assess_regime_coverage(
            (duplicate_regime, duplicate_regime),
            REGIME_POLICY,
        )

    duplicate_check = PromotionCheck(
        PromotionCriterion.CALIBRATION,
        True,
        "artifact://calibration",
    )
    with pytest.raises(ValueError, match="unique"):
        evaluate_model_promotion(
            (duplicate_check, duplicate_check),
            complete_regime_result(),
            approval_granted=True,
        )

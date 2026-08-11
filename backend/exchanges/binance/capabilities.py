"""Fixture-backed declarations for the Binance REST code in this repository.

This module performs no network discovery. Its SUPPORTED declarations are
limited to methods directly visible in ``BinanceClient``/``BinanceREST``.
"""

from backend.domain.capability import (
    AccessCostClass,
    AcquisitionMethod,
    AuthenticationRequirement,
    CapabilityIdentity,
    CapabilityRecord,
    CapabilityRegistry,
    HistoryAvailability,
    RetentionPolicy,
    SupportState,
)
from backend.domain.instrument import MarketType


BINANCE_REST_CAPABILITY_VERSION = "1.1"
_DECLARATION_SOURCE = "trading-ai.backend.exchanges.binance.rest"


def build_binance_rest_capability_registry() -> CapabilityRegistry:
    """Build deterministic static declarations for current repository code."""

    records = (
        CapabilityRecord(
            identity=_identity("ticker_24hr"),
            support_state=SupportState.SUPPORTED,
            methods=(AcquisitionMethod.REST,),
            retention=RetentionPolicy(HistoryAvailability.REALTIME_ONLY),
            authentication=AuthenticationRequirement.PUBLIC,
            access_cost=AccessCostClass.FREE,
            limitations=(
                "Current rolling-24-hour snapshot only; historical ticker "
                "snapshots are not implemented.",
            ),
            notes=(
                "Declared from BinanceClient.ticker_24hr and "
                "BinanceREST.get_24hr_tickers."
            ),
            declaration_source=_DECLARATION_SOURCE,
            declaration_version=BINANCE_REST_CAPABILITY_VERSION,
        ),
        CapabilityRecord(
            identity=_identity("klines"),
            support_state=SupportState.SUPPORTED,
            methods=(AcquisitionMethod.REST,),
            retention=RetentionPolicy(HistoryAvailability.HISTORICAL_REPLAY),
            authentication=AuthenticationRequirement.PUBLIC,
            access_cost=AccessCostClass.FREE,
            limitations=(
                "Provider maximum history depth and retention are not audited.",
                "Repository requests are windowed by limit and optional end_time.",
            ),
            notes=(
                "Declared from BinanceClient.candles and "
                "BinanceREST.get_klines."
            ),
            declaration_source=_DECLARATION_SOURCE,
            declaration_version=BINANCE_REST_CAPABILITY_VERSION,
        ),
        CapabilityRecord(
            identity=_identity("funding_rate"),
            support_state=SupportState.SUPPORTED,
            methods=(AcquisitionMethod.REST,),
            retention=RetentionPolicy(HistoryAvailability.HISTORICAL_REPLAY),
            authentication=AuthenticationRequirement.PUBLIC,
            access_cost=AccessCostClass.FREE,
            limitations=(
                "Initial live-shadow onboarding is limited to explicitly "
                "declared native intervals; BTCUSDT is pinned to the 8h "
                "fundingIntervalHours value from Binance fundingInfo.",
                "Funding history does not carry its native interval or exact "
                "release timestamp; receipt time is the conservative "
                "knowledge-time boundary.",
                "The BTCUSDT fundingInfo row currently has disclaimer=true "
                "and updateTime=null, so the pinned interval must be "
                "revalidated before broader or production use.",
            ),
            notes=(
                "Declared from BinanceREST.get_funding_rate_raw and the "
                "BTCUSDT funding interval declaration in the Binance shadow "
                "adapter."
            ),
            declaration_source=_DECLARATION_SOURCE,
            declaration_version=BINANCE_REST_CAPABILITY_VERSION,
        ),
        *(
            _unsupported(metric, market_type)
            for metric, market_type in (
                ("open_interest", MarketType.PERPETUAL),
                ("liquidations", MarketType.PERPETUAL),
                ("order_book", MarketType.PERPETUAL),
                ("websocket_market_data", MarketType.PERPETUAL),
                ("options", MarketType.OPTION),
            )
        ),
    )
    return CapabilityRegistry(
        name="trading-ai.binance-rest",
        version=BINANCE_REST_CAPABILITY_VERSION,
        records=records,
    )


def _identity(
    metric: str,
    market_type: MarketType = MarketType.PERPETUAL,
) -> CapabilityIdentity:
    return CapabilityIdentity(
        venue="binance",
        market_type=market_type,
        metric=metric,
    )


def _unsupported(
    metric: str,
    market_type: MarketType,
) -> CapabilityRecord:
    return CapabilityRecord(
        identity=_identity(metric, market_type),
        support_state=SupportState.UNSUPPORTED,
        methods=(),
        retention=RetentionPolicy(HistoryAvailability.UNKNOWN),
        authentication=AuthenticationRequirement.UNKNOWN,
        access_cost=AccessCostClass.UNKNOWN,
        limitations=(
            "Not implemented by the current Trading-AI Binance client/REST code.",
        ),
        notes="This is a repository capability statement, not a venue claim.",
        declaration_source=_DECLARATION_SOURCE,
        declaration_version=BINANCE_REST_CAPABILITY_VERSION,
    )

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


BINANCE_REST_CAPABILITY_VERSION = "1.2"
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
        CapabilityRecord(
            identity=_identity("mark_price"),
            support_state=SupportState.SUPPORTED,
            methods=(AcquisitionMethod.REST,),
            retention=RetentionPolicy(HistoryAvailability.REALTIME_ONLY),
            authentication=AuthenticationRequirement.PUBLIC,
            access_cost=AccessCostClass.FREE,
            limitations=(
                "Realtime snapshot only; the premiumIndex endpoint serves no "
                "history, so historical availability is NOT claimed from this "
                "source.",
                "Historical mark price is a separate source "
                "(/fapi/v1/markPriceKlines) that is not onboarded here.",
            ),
            notes=(
                "Promoted by P0-MARK-04 from the P0-MARK-01 shadow foundation "
                "after live validation (P0-MARK-LIVE-01) and capability review "
                "(P0-MARK-02/03). Declared from BinanceREST.get_premium_index_raw "
                "with typed normalization (CanonicalUnit.PRICE / RATE)."
            ),
            declaration_source=_DECLARATION_SOURCE,
            declaration_version=BINANCE_REST_CAPABILITY_VERSION,
        ),
        *(
            _unsupported(metric, market_type)
            for metric, market_type in (
                ("open_interest", MarketType.PERPETUAL),
                ("liquidations", MarketType.PERPETUAL),
                ("websocket_market_data", MarketType.PERPETUAL),
                ("options", MarketType.OPTION),
            )
        ),
        # order_book gains a REST depth snapshot shadow foundation
        # (P0-ORDERBOOK-01) while remaining UNSUPPORTED; this record replaces
        # the generic unsupported statement so the declared limitation
        # reflects the existing shadow path.
        CapabilityRecord(
            identity=_identity("order_book"),
            support_state=SupportState.UNSUPPORTED,
            methods=(),
            retention=RetentionPolicy(HistoryAvailability.UNKNOWN),
            authentication=AuthenticationRequirement.UNKNOWN,
            access_cost=AccessCostClass.UNKNOWN,
            limitations=(
                "REST depth snapshot shadow foundation exists (P0-ORDERBOOK-01) "
                "but the capability remains UNSUPPORTED: promotion requires live "
                "validation, sequence correctness, snapshot availability proof, "
                "and a future WebSocket delta integration decision.",
            ),
            notes=(
                "Repository capability statement: order book data is not yet "
                "consumed by any feature or trading path."
            ),
            declaration_source=_DECLARATION_SOURCE,
            declaration_version=BINANCE_REST_CAPABILITY_VERSION,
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

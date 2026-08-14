from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from backend.domain import (
    CanonicalUnit,
    EvidenceStatus,
    NativeTurnoverSemantic,
    TurnoverNormalizationMethod,
    TurnoverObservation,
    TurnoverWindow,
    UnknownValue,
    WindowKind,
)
from backend.domain.coverage import SourceHealthState
from backend.domain.capability import SupportState
from backend.domain.instrument import InstrumentIdentity, MarketType
from backend.domain.lineage import RecordKind
from backend.domain.universe import ContractEligibilityClass, LogicalMarketKey, OperationIdentity
from backend.exchanges.adapter import MarketListResult
from backend.exchanges.binance.adapter import BinanceAdapter
from backend.exchanges.binance.lineage import (
    build_binance_normalized_lineage_reference,
    build_binance_raw_lineage_reference,
)
from backend.exchanges.binance.market_parser import (
    BinanceMarketParserError,
    parse_exchange_info_result,
)
from backend.exchanges.binance.http_transport import BinanceHttpTransport
from backend.exchanges.failures import AdapterFailure, FailureCategory
from backend.exchanges.policies import (
    OperationProfileResolutionError,
    OperationProfileResolver,
    RequestContext,
    RetryPolicy,
    TimeoutPolicy,
)
from backend.exchanges.transport import TransportRequest, TransportResponse
from tests.exchanges._binance_http_test_support import build_binance_transport_for_test


NOW = datetime(2026, 8, 14, 12, tzinfo=timezone.utc)


def symbol(
    name: str = "BTCUSDT",
    *,
    base: str = "BTC",
    quote: str = "USDT",
    settle: str = "USDT",
    status: str = "TRADING",
    contract_type: str = "PERPETUAL",
) -> dict[str, object]:
    return {
        "symbol": name,
        "pair": f"{base}{quote}",
        "baseAsset": base,
        "quoteAsset": quote,
        "marginAsset": settle,
        "contractType": contract_type,
        "status": status,
        "onboardDate": 1_577_836_800_000,
    }


def document(*rows: object) -> bytes:
    return json.dumps({"symbols": list(rows)}).encode("utf-8")


def request_context() -> RequestContext:
    return RequestContext(
        refresh_id="refresh-correction-01",
        correlation_id="correlation-correction-01",
        as_of=NOW,
        deadline=NOW + timedelta(seconds=30),
    )


class FakeTransport:
    def __init__(self, body: bytes, *, status_code: int = 200, headers: dict[str, str] | None = None) -> None:
        self.body = body
        self.status_code = status_code
        self.headers = headers or {"Content-Type": "application/json"}
        self.requests: list[TransportRequest] = []

    async def request(self, request: TransportRequest) -> TransportResponse:
        self.requests.append(request)
        return TransportResponse(
            self.status_code,
            None,
            self.headers,
            self.body,
            NOW,
            NOW + timedelta(milliseconds=2),
        )

    async def close(self) -> None:
        return None


def test_fetch_turnover_profile_is_not_authorized_before_step1d4():
    adapter = BinanceAdapter(FakeTransport(document(symbol())))
    profiles = adapter.operation_profiles()
    by_operation = {item.operation_identity.logical_operation: item for item in profiles}

    assert by_operation["list_markets"].support_state is SupportState.SUPPORTED
    assert by_operation["list_markets"].request_cost == Decimal("1")
    assert by_operation["list_markets"].rate_limit_constraints[0].bucket_id.endswith("list-markets-minute")
    assert by_operation["fetch_turnover"].support_state is SupportState.UNSUPPORTED
    assert by_operation["fetch_turnover"].rate_limit_constraints == ()

    timeout = TimeoutPolicy(
        connect_timeout=timedelta(seconds=1),
        response_timeout=timedelta(seconds=1),
        total_operation_deadline=timedelta(seconds=5),
        policy_reference="binance-public-read-v1",
    )
    retry = RetryPolicy(max_attempts=2, max_cumulative_retry_delay=timedelta(0), policy_reference="binance-public-read-v1")
    resolver = OperationProfileResolver(
        timeout_policies={timeout.policy_reference: timeout},
        retry_policies={retry.policy_reference: retry},
    )

    with pytest.raises(OperationProfileResolutionError, match="not supported"):
        resolver.resolve("fetch_turnover", profiles, venue="binance")


def test_parser_quality_is_healthy_when_every_row_is_valid():
    result = parse_exchange_info_result(
        document(symbol("ETHUSDT", base="ETH"), symbol()),
        observed_at=NOW,
    )

    assert result.total_symbol_rows == 2
    assert result.accepted_rows == 2
    assert result.rejected_rows == 0
    assert result.rejections == ()


def test_parser_quality_retains_valid_rows_and_records_deterministic_rejections():
    result = parse_exchange_info_result(
        document(
            symbol(),
            symbol("ETHUSDT", base="ETH", status="BREAK"),
            {"symbol": "BADUSDT"},
            symbol("BTCUSD", quote="USD", settle="BTC"),
        ),
        observed_at=NOW,
    )

    assert tuple(item.instrument.venue_symbol for item in result.markets) == ("BTCUSDT",)
    assert (result.total_symbol_rows, result.accepted_rows, result.rejected_rows) == (4, 1, 3)
    assert tuple((item.row_index, item.category, item.symbol) for item in result.rejections) == (
        (1, "inactive", "ETHUSDT"),
        (2, "missing-field", "BADUSDT"),
        (3, "unsupported-contract-form", "BTCUSD"),
    )


def test_adapter_emits_degraded_health_for_partial_row_rejection():
    async def run():
        result = await BinanceAdapter(
            FakeTransport(document(symbol(), symbol("ETHUSDT", base="ETH", status="BREAK")))
        ).list_markets(request_context())

        assert isinstance(result, MarketListResult)
        assert result.health_event is not None
        assert result.health_event.health is SourceHealthState.DEGRADED
        assert result.health_event.telemetry is not None
        assert result.health_event.telemetry.error_count == 1
        assert result.health_event.telemetry.coverage_score == 0.5

    asyncio.run(run())


def test_all_invalid_rows_are_unusable_schema_failure():
    async def run():
        result = await BinanceAdapter(
            FakeTransport(document(symbol(status="BREAK"), {"symbol": "BROKEN"}))
        ).list_markets(request_context())

        assert isinstance(result, AdapterFailure)
        assert result.category is FailureCategory.SCHEMA_MISMATCH

    asyncio.run(run())


def test_malformed_top_level_document_is_typed_schema_or_response_failure():
    with pytest.raises(BinanceMarketParserError):
        parse_exchange_info_result(b"not-json", observed_at=NOW)


@pytest.mark.parametrize("status_code", (418, 429))
def test_retry_after_delta_seconds_propagates_for_rate_limited_responses(status_code: int):
    async def run():
        result = await BinanceAdapter(
            FakeTransport(b"error", status_code=status_code, headers={"Retry-After": "7"})
        ).list_markets(request_context())

        assert isinstance(result, AdapterFailure)
        assert result.category is FailureCategory.RATE_LIMITED
        assert result.retry_after == timedelta(seconds=7)

    asyncio.run(run())


@pytest.mark.parametrize("headers", ({"Retry-After": "not-a-delay"}, {}))
def test_invalid_or_missing_retry_after_is_explicitly_absent(headers: dict[str, str]):
    async def run():
        result = await BinanceAdapter(
            FakeTransport(b"error", status_code=429, headers=headers)
        ).list_markets(request_context())

        assert isinstance(result, AdapterFailure)
        assert result.category is FailureCategory.RATE_LIMITED
        assert result.retry_after is None

    asyncio.run(run())


class ContractHttpClient:
    def __init__(self) -> None:
        self.attempts = 0

    async def request(self, method: str, url: str, **kwargs):
        self.attempts += 1
        return type("Response", (), {"status_code": 200, "headers": {}, "content": b"raw"})()

    async def aclose(self) -> None:
        return None


def test_transport_requires_explicit_no_retry_client_contract_and_attempts_once():
    class UncontractedClient:
        async def request(self, method: str, url: str, **kwargs):
            return None

        async def aclose(self):
            return None

    with pytest.raises(TypeError):
        BinanceHttpTransport(UncontractedClient())

    async def run():
        client = ContractHttpClient()
        transport = build_binance_transport_for_test(client, clock=lambda: NOW)
        response = await transport.request(
            TransportRequest(
                OperationIdentity("binance", MarketType.PERPETUAL, "list_markets", "rest", "v1"),
                "GET",
                "/fapi/v1/exchangeInfo",
                {},
                {},
                request_cost=Decimal("1"),
                deadline=NOW + timedelta(seconds=1),
                correlation_id="one-attempt-correlation",
            )
        )
        assert response.body == b"raw"
        assert client.attempts == 1

    asyncio.run(run())


def test_binance_lineage_builders_are_deterministic_and_complete_for_future_observations():
    raw = build_binance_raw_lineage_reference(
        source_reference="binance:fapi/v1/ticker/24hr",
        request_reference="GET:/fapi/v1/ticker/24hr:correlation-1",
        response_bytes=b"exact ticker bytes",
    )
    same_raw = build_binance_raw_lineage_reference(
        source_reference="binance:fapi/v1/ticker/24hr",
        request_reference="GET:/fapi/v1/ticker/24hr:correlation-1",
        response_bytes=b"exact ticker bytes",
    )
    normalized = build_binance_normalized_lineage_reference(
        raw_reference=raw,
        observation_identity="instrument:1.0:binance:perpetual:BTC:USDT:BTCUSDT",
        event_time=NOW,
        parser_version="binance.ticker.parser.v1",
        normalization_version="binance.turnover.normalizer.v1",
    )

    assert raw == same_raw
    assert raw.record_kind is RecordKind.RAW
    assert normalized.record_kind is RecordKind.NORMALIZED
    assert raw is not UnknownValue.UNKNOWN
    assert normalized is not UnknownValue.UNKNOWN

    observation = TurnoverObservation(
        instrument=InstrumentIdentity("binance", MarketType.PERPETUAL, "BTC", "USDT", "BTCUSDT"),
        logical_market_key=LogicalMarketKey(
            "BTC",
            "USDT",
            MarketType.PERPETUAL,
            "USDT",
            ContractEligibilityClass.LINEAR_PERPETUAL,
        ),
        source_reference="binance:fapi/v1/ticker/24hr",
        native_value=Decimal("10"),
        native_semantic_type=NativeTurnoverSemantic.QUOTE_NOTIONAL,
        native_unit=CanonicalUnit.quote_notional("USDT"),
        normalized_quote_notional=Decimal("10"),
        normalization_method=TurnoverNormalizationMethod.NATIVE_QUOTE_NOTIONAL,
        price_reference=UnknownValue.UNKNOWN,
        contract_metadata_reference=UnknownValue.UNKNOWN,
        window_semantics=TurnoverWindow(WindowKind.ROLLING, "rolling-24h", 86400),
        event_time=NOW,
        available_at=NOW,
        received_at=NOW,
        quality_status=EvidenceStatus.FRESH,
        raw_lineage_reference=raw,
        normalized_lineage_reference=normalized,
        parser_version="binance.ticker.parser.v1",
        normalization_version="binance.turnover.normalizer.v1",
        normalized_quote_asset="USDT",
    )
    assert observation.has_complete_lineage

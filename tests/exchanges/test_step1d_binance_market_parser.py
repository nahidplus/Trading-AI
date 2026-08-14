from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest

from backend.domain.instrument import MarketType
from backend.domain.universe import ContractForm, ContractEligibilityClass, MarketLifecycleStatus, UnknownValue
from backend.exchanges.binance.market_parser import (
    BINANCE_MARKET_PARSER_VERSION,
    BinanceExchangeInfoParser,
    BinanceMarketParserError,
    parse_exchange_info,
)


NOW = datetime(2026, 8, 14, 12, tzinfo=timezone.utc)
ONBOARD_MS = 1_577_836_800_000
DELIVERY_SENTINEL_MS = 4_133_404_800_000


def symbol(
    name: str = "BTCUSDT",
    *,
    base: str = "BTC",
    quote: str = "USDT",
    settle: str = "USDT",
    status: str = "TRADING",
    contract_type: str = "PERPETUAL",
    onboard_date: object = ONBOARD_MS,
    delivery_date: object | None = DELIVERY_SENTINEL_MS,
) -> dict[str, object]:
    item: dict[str, object] = {
        "symbol": name,
        "pair": f"{base}{quote}",
        "baseAsset": base,
        "quoteAsset": quote,
        "marginAsset": settle,
        "contractType": contract_type,
        "status": status,
        "onboardDate": onboard_date,
    }
    if delivery_date is not None:
        item["deliveryDate"] = delivery_date
    return item


def document(*symbols: dict[str, object]) -> dict[str, object]:
    return {"symbols": list(symbols)}


def parse(payload: object):
    return parse_exchange_info(payload, observed_at=NOW)


def test_valid_perpetual_usdt_linear_maps_to_canonical_metadata_and_logical_key():
    result = parse(json.dumps(document(symbol())))

    assert len(result) == 1
    metadata = result[0]
    assert metadata.instrument.venue == "binance"
    assert metadata.instrument.market_type is MarketType.PERPETUAL
    assert metadata.instrument.base_asset == "BTC"
    assert metadata.instrument.quote_asset == "USDT"
    assert metadata.instrument.venue_symbol == "BTCUSDT"
    assert metadata.venue_market_id == "BTCUSDT"
    assert metadata.settle_asset == "USDT"
    assert metadata.lifecycle_status is MarketLifecycleStatus.ACTIVE
    assert metadata.contract_form is ContractForm.LINEAR
    assert metadata.perpetual is True
    assert metadata.listing_expiry.listing_time == datetime(2020, 1, 1, tzinfo=timezone.utc)
    assert metadata.listing_expiry.expiry_time is UnknownValue.UNKNOWN
    assert metadata.event_time == NOW
    assert metadata.available_at == NOW
    assert metadata.received_at == NOW
    assert metadata.parser_version == BINANCE_MARKET_PARSER_VERSION

    key = metadata.logical_market_key
    assert key.base_asset == "BTC"
    assert key.quote_asset == "USDT"
    assert key.settle_asset == "USDT"
    assert key.market_type is MarketType.PERPETUAL
    assert key.contract_eligibility_class is ContractEligibilityClass.LINEAR_PERPETUAL
    assert key.canonical_id == "logical-market:1.0:BTC:USDT:perpetual:USDT:linear_perpetual"


def test_inactive_symbol_is_excluded_deterministically():
    assert parse(document(symbol(status="BREAK"))) == ()


def test_delivery_contract_is_excluded_even_when_active():
    assert parse(document(symbol(contract_type="CURRENT_QUARTER"))) == ()


def test_inverse_contract_is_excluded_even_when_active():
    inverse = symbol(name="BTCUSD", quote="USD", settle="BTC")

    assert parse(document(inverse)) == ()


@pytest.mark.parametrize("missing_field", ("symbol", "pair", "baseAsset", "quoteAsset", "marginAsset", "contractType", "status", "onboardDate"))
def test_missing_required_fields_are_excluded(missing_field: str):
    item = symbol()
    del item[missing_field]

    assert parse(document(item)) == ()


@pytest.mark.parametrize(
    ("field", "value"),
    (("onboardDate", "not-a-timestamp"), ("onboardDate", -1), ("deliveryDate", "not-a-timestamp")),
)
def test_malformed_binance_timestamps_are_excluded(field: str, value: object):
    item = symbol()
    item[field] = value

    assert parse(document(item)) == ()


def test_inconsistent_settlement_information_is_excluded():
    item = symbol()
    item["settleAsset"] = "USDC"

    assert parse(document(item)) == ()


def test_multiple_symbols_have_deterministic_canonical_ordering():
    result = parse(
        document(
            symbol("ETHUSDT", base="ETH"),
            symbol("BNBUSDT", base="BNB"),
            symbol("BTCUSDT", base="BTC"),
        )
    )

    assert tuple(item.instrument.venue_symbol for item in result) == (
        "BNBUSDT",
        "BTCUSDT",
        "ETHUSDT",
    )


def test_parser_requires_explicit_temporal_context_without_observed_at():
    with pytest.raises(ValueError, match="event_time is required"):
        BinanceExchangeInfoParser().parse(document(symbol()))


@pytest.mark.parametrize("payload", ([], "not-json", b"\\xff"))
def test_malformed_exchange_info_document_is_rejected(payload: object):
    with pytest.raises((BinanceMarketParserError, TypeError)):
        parse(payload)

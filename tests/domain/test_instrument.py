import json
from dataclasses import FrozenInstanceError

import pytest

from backend.domain import (
    INSTRUMENT_IDENTITY_SCHEMA_VERSION,
    InstrumentIdentity,
    MarketType,
)


def make_instrument(**overrides):
    values = {
        "venue": "binance",
        "market_type": MarketType.SPOT,
        "base_asset": "BTC",
        "quote_asset": "USDT",
        "venue_symbol": "BTCUSDT",
    }
    values.update(overrides)
    return InstrumentIdentity(**values)


def test_valid_spot_identity_has_deterministic_normalization():
    instrument = make_instrument(venue=" Binance ", base_asset="btc")

    assert instrument.venue == "binance"
    assert instrument.base_asset == "BTC"
    assert instrument.market_type is MarketType.SPOT
    assert instrument.canonical_id == (
        "instrument:1.0:binance:spot:BTC:USDT:BTCUSDT"
    )


def test_valid_perpetual_identity():
    instrument = make_instrument(market_type=MarketType.PERPETUAL)

    assert instrument.market_type.value == "perpetual"
    assert instrument.schema_version == INSTRUMENT_IDENTITY_SCHEMA_VERSION


def test_same_venue_symbol_in_different_markets_is_not_same_identity():
    spot = make_instrument(market_type=MarketType.SPOT)
    perpetual = make_instrument(market_type=MarketType.PERPETUAL)

    assert spot != perpetual
    assert spot.canonical_id != perpetual.canonical_id


def test_same_symbol_on_different_venues_is_not_same_identity():
    binance = make_instrument(venue="binance")
    bybit = make_instrument(venue="bybit")

    assert binance != bybit
    assert binance.canonical_id != bybit.canonical_id


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("venue", ""),
        ("base_asset", " "),
        ("quote_asset", "USD T"),
        ("venue_symbol", "BTC USDT"),
    ],
)
def test_empty_or_invalid_identifiers_are_rejected(field_name, value):
    with pytest.raises((TypeError, ValueError), match=field_name):
        make_instrument(**{field_name: value})


def test_serialization_is_stable_and_complete():
    instrument = make_instrument(venue_symbol="BTC/USDT")

    assert instrument.to_dict() == {
        "venue": "binance",
        "market_type": "spot",
        "base_asset": "BTC",
        "quote_asset": "USDT",
        "venue_symbol": "BTC/USDT",
        "schema_version": "1.0",
    }
    assert json.loads(instrument.to_json()) == instrument.to_dict()
    assert instrument.to_json() == instrument.to_json()
    assert instrument.canonical_id.endswith("BTC%2FUSDT")


def test_deserialization_round_trip_is_stable():
    instrument = make_instrument(market_type=MarketType.OPTION)

    assert InstrumentIdentity.from_dict(instrument.to_dict()) == instrument
    assert InstrumentIdentity.from_json(instrument.to_json()) == instrument


def test_invalid_market_type_is_rejected():
    payload = make_instrument().to_dict()
    payload["market_type"] = "swap"

    with pytest.raises(ValueError, match="invalid market type"):
        InstrumentIdentity.from_dict(payload)
    with pytest.raises(TypeError, match="MarketType"):
        make_instrument(market_type="spot")


def test_identity_is_immutable_and_hashable():
    instrument = make_instrument()

    assert {instrument: "canonical"}[instrument] == "canonical"
    with pytest.raises(FrozenInstanceError):
        instrument.venue = "other"


def test_deserialization_does_not_guess_missing_fields():
    payload = make_instrument().to_dict()
    del payload["quote_asset"]

    with pytest.raises(ValueError, match="missing fields: quote_asset"):
        InstrumentIdentity.from_dict(payload)

from dataclasses import FrozenInstanceError
from decimal import Decimal

import pytest

from backend.domain import (
    CanonicalQuantity,
    CanonicalUnit,
    ContractSpecification,
    InstrumentIdentity,
    MarketType,
    UnitKind,
    base_quantity_to_quote_notional,
    contracts_to_quote_notional,
    to_quote_notional,
)


BTCUSDT_PERPETUAL = InstrumentIdentity(
    venue="binance",
    market_type=MarketType.PERPETUAL,
    base_asset="BTC",
    quote_asset="USDT",
    venue_symbol="BTCUSDT",
)
ETHUSDT_PERPETUAL = InstrumentIdentity(
    venue="binance",
    market_type=MarketType.PERPETUAL,
    base_asset="ETH",
    quote_asset="USDT",
    venue_symbol="ETHUSDT",
)
BTCUSD_DERIBIT_PERPETUAL = InstrumentIdentity(
    venue="deribit",
    market_type=MarketType.PERPETUAL,
    base_asset="BTC",
    quote_asset="USD",
    venue_symbol="BTC-PERPETUAL",
)


def quantity(value, unit):
    return CanonicalQuantity(value=value, unit=unit)


def test_valid_canonical_unit_construction_is_explicit():
    base = CanonicalUnit.base_quantity("btc")
    quote = CanonicalUnit.quote_notional("usdt")
    price = CanonicalUnit.price("btc", "usdt")
    contracts = CanonicalUnit.contracts(BTCUSDT_PERPETUAL)
    rate = CanonicalUnit.rate(8 * 60 * 60)

    assert base.base_asset == "BTC"
    assert quote.quote_asset == "USDT"
    assert price.kind is UnitKind.PRICE
    assert contracts.instrument == BTCUSDT_PERPETUAL
    assert rate.rate_period_seconds == 28_800


def test_base_quantity_times_price_produces_quote_notional():
    base = quantity("0.125", CanonicalUnit.base_quantity("BTC"))
    price = quantity("64000.50", CanonicalUnit.price("BTC", "USDT"))

    notional = base_quantity_to_quote_notional(base, price)

    assert notional.value == Decimal("8000.0625")
    assert notional.unit == CanonicalUnit.quote_notional("USDT")


def test_contract_conversion_uses_explicit_base_contract_specification():
    contracts = quantity("3", CanonicalUnit.contracts(BTCUSDT_PERPETUAL))
    specification = ContractSpecification(
        instrument=BTCUSDT_PERPETUAL,
        value_per_contract=quantity(
            "0.001",
            CanonicalUnit.base_quantity("BTC"),
        ),
    )
    price = quantity("60000", CanonicalUnit.price("BTC", "USDT"))

    notional = contracts_to_quote_notional(
        contracts,
        specification,
        price=price,
    )

    assert notional.value == Decimal("180")
    assert notional.unit == CanonicalUnit.quote_notional("USDT")


def test_quote_valued_contract_does_not_invent_or_require_a_price():
    contracts = quantity("12", CanonicalUnit.contracts(BTCUSDT_PERPETUAL))
    specification = ContractSpecification(
        instrument=BTCUSDT_PERPETUAL,
        value_per_contract=quantity(
            "5",
            CanonicalUnit.quote_notional("USDT"),
        ),
    )

    notional = contracts_to_quote_notional(contracts, specification)

    assert notional.value == Decimal("60")
    with pytest.raises(ValueError, match="must not be supplied"):
        contracts_to_quote_notional(
            contracts,
            specification,
            price=quantity("60000", CanonicalUnit.price("BTC", "USDT")),
        )


def test_cross_venue_contract_fixtures_use_their_explicit_semantics():
    binance_specification = ContractSpecification(
        instrument=BTCUSDT_PERPETUAL,
        value_per_contract=quantity(
            "0.001",
            CanonicalUnit.base_quantity("BTC"),
        ),
    )
    deribit_specification = ContractSpecification(
        instrument=BTCUSD_DERIBIT_PERPETUAL,
        value_per_contract=quantity(
            "10",
            CanonicalUnit.quote_notional("USD"),
        ),
    )

    binance_notional = contracts_to_quote_notional(
        quantity("2", CanonicalUnit.contracts(BTCUSDT_PERPETUAL)),
        binance_specification,
        price=quantity("60000", CanonicalUnit.price("BTC", "USDT")),
    )
    deribit_notional = contracts_to_quote_notional(
        quantity("2", CanonicalUnit.contracts(BTCUSD_DERIBIT_PERPETUAL)),
        deribit_specification,
    )

    assert binance_notional == quantity(
        "120",
        CanonicalUnit.quote_notional("USDT"),
    )
    assert deribit_notional == quantity(
        "20",
        CanonicalUnit.quote_notional("USD"),
    )


def test_missing_contract_specification_is_rejected():
    contracts = quantity("2", CanonicalUnit.contracts(BTCUSDT_PERPETUAL))

    with pytest.raises(ValueError, match="contract_specification is required"):
        to_quote_notional(contracts)


@pytest.mark.parametrize(
    "value",
    [Decimal("NaN"), Decimal("Infinity"), "-Infinity"],
)
def test_non_finite_quantities_are_rejected(value):
    with pytest.raises(ValueError, match="finite"):
        quantity(value, CanonicalUnit.ratio())


def test_ambiguous_conversion_is_rejected():
    ratio = quantity("0.25", CanonicalUnit(UnitKind.RATIO))

    with pytest.raises(ValueError, match="cannot convert ratio"):
        to_quote_notional(ratio)


def test_unit_and_quantity_serialization_is_deterministic():
    original = quantity("1.2300", CanonicalUnit.price("BTC", "USDT"))

    assert original.to_dict()["value"] == "1.23"
    assert original.to_json() == original.to_json()
    assert CanonicalQuantity.from_dict(original.to_dict()) == original
    assert CanonicalQuantity.from_json(original.to_json()) == original
    assert CanonicalUnit.from_json(original.unit.to_json()) == original.unit


def test_contract_specification_serialization_round_trip():
    specification = ContractSpecification(
        instrument=BTCUSDT_PERPETUAL,
        value_per_contract=quantity(
            "0.001",
            CanonicalUnit.base_quantity("BTC"),
        ),
    )

    assert ContractSpecification.from_json(specification.to_json()) == specification


def test_decimal_precision_does_not_use_binary_float_arithmetic():
    base = quantity("0.1", CanonicalUnit.base_quantity("BTC"))
    price = quantity("0.2", CanonicalUnit.price("BTC", "USDT"))

    notional = base_quantity_to_quote_notional(base, price)

    assert notional.value == Decimal("0.02")
    assert notional.to_dict()["value"] == "0.02"


def test_float_input_is_rejected_instead_of_preserving_binary_artifacts():
    with pytest.raises(TypeError, match="float values are not accepted"):
        quantity(0.1, CanonicalUnit.ratio())


def test_contract_instrument_mismatch_is_rejected():
    contracts = quantity("1", CanonicalUnit.contracts(ETHUSDT_PERPETUAL))
    specification = ContractSpecification(
        instrument=BTCUSDT_PERPETUAL,
        value_per_contract=quantity(
            "1",
            CanonicalUnit.quote_notional("USDT"),
        ),
    )

    with pytest.raises(ValueError, match="instruments must match"):
        contracts_to_quote_notional(contracts, specification)


def test_missing_or_mismatched_price_metadata_is_rejected():
    contracts = quantity("1", CanonicalUnit.contracts(BTCUSDT_PERPETUAL))
    specification = ContractSpecification(
        instrument=BTCUSDT_PERPETUAL,
        value_per_contract=quantity(
            "0.001",
            CanonicalUnit.base_quantity("BTC"),
        ),
    )

    with pytest.raises(ValueError, match="price is required"):
        contracts_to_quote_notional(contracts, specification)
    with pytest.raises(ValueError, match="price quote asset must match"):
        contracts_to_quote_notional(
            contracts,
            specification,
            price=quantity("60000", CanonicalUnit.price("BTC", "USD")),
        )


def test_unit_metadata_cannot_be_silently_omitted():
    with pytest.raises(ValueError, match="invalid or incomplete"):
        CanonicalUnit(UnitKind.PRICE, base_asset="BTC")
    with pytest.raises(ValueError, match="invalid or incomplete"):
        CanonicalUnit(UnitKind.RATE)


def test_quantities_are_immutable_and_hashable():
    value = quantity("2", CanonicalUnit.quote_notional("USDT"))

    assert {value} == {value}
    with pytest.raises(FrozenInstanceError):
        value.value = Decimal("3")

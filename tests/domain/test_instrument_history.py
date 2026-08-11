from datetime import datetime, timezone

import pytest

from backend.domain import (
    InstrumentHistoryEvent,
    InstrumentHistoryRecord,
    InstrumentIdentity,
    MarketType,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
OLD = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT_OLD",
)
CURRENT = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT",
)


def record(**overrides):
    values = {
        "record_id": "history-1",
        "instrument_series_id": "binance-btc-usdt-perpetual",
        "instrument": CURRENT,
        "event": InstrumentHistoryEvent.LISTED,
        "effective_at": NOW,
        "available_at": NOW,
        "eligible": True,
        "source": "fixture:exchange-info",
    }
    values.update(overrides)
    return InstrumentHistoryRecord(**values)


def test_listing_establishes_series_without_previous_identity():
    listed = record()

    assert listed.previous_instrument is None
    assert listed.eligible


def test_rename_requires_same_contract_semantics_and_new_symbol():
    renamed = record(
        event=InstrumentHistoryEvent.RENAMED,
        previous_instrument=OLD,
    )

    assert renamed.previous_instrument == OLD
    assert renamed.instrument == CURRENT

    with pytest.raises(ValueError, match="only the venue symbol"):
        record(
            instrument=InstrumentIdentity(
                "binance",
                MarketType.SPOT,
                "BTC",
                "USDT",
                "BTCUSDT",
            ),
            event=InstrumentHistoryEvent.RENAMED,
            previous_instrument=OLD,
        )


def test_contract_migration_requires_prior_identity_and_same_asset_pair():
    migrated = record(
        event=InstrumentHistoryEvent.CONTRACT_MIGRATED,
        previous_instrument=OLD,
    )

    assert migrated.event is InstrumentHistoryEvent.CONTRACT_MIGRATED

    with pytest.raises(ValueError, match="preserve venue and asset pair"):
        record(
            instrument=InstrumentIdentity(
                "binance",
                MarketType.PERPETUAL,
                "ETH",
                "USDT",
                "ETHUSDT",
            ),
            event=InstrumentHistoryEvent.CONTRACT_MIGRATED,
            previous_instrument=OLD,
        )


def test_delisting_and_eligibility_change_are_explicit():
    delisted = record(event=InstrumentHistoryEvent.DELISTED, eligible=False)
    changed = record(
        event=InstrumentHistoryEvent.ELIGIBILITY_CHANGED,
        eligible=False,
        reason="settlement currency no longer eligible",
    )

    assert not delisted.eligible
    assert not changed.eligible

    with pytest.raises(ValueError, match="requires reason"):
        record(event=InstrumentHistoryEvent.ELIGIBILITY_CHANGED)


def test_naive_history_timestamps_are_rejected():
    with pytest.raises(ValueError, match="timezone-aware"):
        record(effective_at=datetime(2026, 8, 11, 12, 0))

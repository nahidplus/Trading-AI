from datetime import datetime, timedelta, timezone

import pytest

from backend.domain import (
    InstrumentHistoryEvent,
    InstrumentHistoryRecord,
    InstrumentIdentity,
    MarketType,
    canonical_utc,
)
from backend.storage import (
    AppendResult,
    InstrumentHistoryRepository,
    StorageConflictError,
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


class InMemoryInstrumentHistoryRepository:
    def __init__(self):
        self.records = {}

    def append(self, record):
        existing = self.records.get(record.record_id)
        if existing is None:
            self.records[record.record_id] = record
            return AppendResult.INSERTED
        if existing == record:
            return AppendResult.ALREADY_PRESENT
        raise StorageConflictError(record.record_id)

    def get(self, record_id):
        return self.records.get(record_id)

    def list_records(self):
        return tuple(
            sorted(
                self.records.values(),
                key=lambda item: (
                    item.effective_at,
                    item.available_at,
                    item.record_id,
                ),
            )
        )

    def get_as_of(self, instrument_series_id, as_of):
        canonical_as_of = canonical_utc(as_of, "as_of")
        eligible = tuple(
            item
            for item in self.list_records()
            if item.instrument_series_id == instrument_series_id
            and item.effective_at <= canonical_as_of
            and item.available_at <= canonical_as_of
        )
        return eligible[-1] if eligible else None


def history(
    record_id,
    instrument,
    event,
    effective_at,
    available_at,
    previous=None,
):
    return InstrumentHistoryRecord(
        record_id=record_id,
        instrument_series_id="binance-btc-usdt-perpetual",
        instrument=instrument,
        event=event,
        effective_at=effective_at,
        available_at=available_at,
        eligible=True,
        source="fixture:exchange-info",
        previous_instrument=previous,
    )


def test_repository_append_read_idempotency_and_conflict():
    repository = InMemoryInstrumentHistoryRepository()
    original = history(
        "history-1",
        OLD,
        InstrumentHistoryEvent.LISTED,
        NOW,
        NOW,
    )

    assert isinstance(repository, InstrumentHistoryRepository)
    assert repository.append(original) is AppendResult.INSERTED
    assert repository.append(original) is AppendResult.ALREADY_PRESENT
    assert repository.get("history-1") == original
    assert repository.get("missing") is None

    conflicting = history(
        "history-1",
        CURRENT,
        InstrumentHistoryEvent.RENAMED,
        NOW,
        NOW,
        OLD,
    )
    with pytest.raises(StorageConflictError):
        repository.append(conflicting)


def test_historical_as_of_does_not_use_current_identity():
    repository = InMemoryInstrumentHistoryRepository()
    listed = history(
        "history-listed",
        OLD,
        InstrumentHistoryEvent.LISTED,
        NOW,
        NOW,
    )
    renamed = history(
        "history-renamed",
        CURRENT,
        InstrumentHistoryEvent.RENAMED,
        NOW + timedelta(hours=1),
        NOW + timedelta(hours=1),
        OLD,
    )
    repository.append(renamed)
    repository.append(listed)

    historical = repository.get_as_of(
        listed.instrument_series_id,
        NOW + timedelta(minutes=30),
    )

    assert historical == listed
    assert historical.instrument == OLD


def test_future_known_identity_change_cannot_leak_into_as_of_lookup():
    repository = InMemoryInstrumentHistoryRepository()
    future_known = history(
        "history-future-known",
        CURRENT,
        InstrumentHistoryEvent.RENAMED,
        NOW - timedelta(minutes=1),
        NOW + timedelta(minutes=1),
        OLD,
    )
    repository.append(future_known)

    assert repository.get_as_of(future_known.instrument_series_id, NOW) is None


def test_naive_as_of_is_rejected():
    repository = InMemoryInstrumentHistoryRepository()

    with pytest.raises(ValueError, match="timezone-aware"):
        repository.get_as_of(
            "binance-btc-usdt-perpetual",
            datetime(2026, 8, 11, 12, 0),
        )

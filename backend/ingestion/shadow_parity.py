"""Deterministic legacy-versus-canonical shadow parity evidence.

This module is deliberately transport neutral.  It accepts local fixture bytes
and an already-normalized canonical evidence envelope, executes only the
existing deterministic legacy transformation, and produces reviewable parity
records.  It never changes runtime authority or persists a report.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
from typing import Any, Iterable, Mapping

from backend.data.processor import klines_to_dataframe
from backend.domain.evidence import EvidenceEnvelope
from backend.domain.temporal import serialize_timestamp


PARITY_REPORT_SCHEMA_VERSION = "1.0"
_UNIX_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class ParityClassification(str, Enum):
    """Stable outcome categories for one field-level comparison."""

    EXACT_PARITY = "exact_parity"
    NUMERICALLY_EQUIVALENT = "numerically_equivalent"
    EXPECTED_SEMANTIC_DIFFERENCE = "expected_semantic_difference"
    LEGACY_RISK = "legacy_risk"
    CANONICAL_REGRESSION = "canonical_regression"
    NOT_COMPARABLE = "not_comparable"


class ParityReasonCode(str, Enum):
    """Machine-readable explanations for parity classifications."""

    IDENTICAL_VALUE = "identical_value"
    DECIMAL_FLOAT_EQUIVALENCE = "decimal_float_equivalence"
    UTC_REPRESENTATION_EQUIVALENCE = "utc_representation_equivalence"
    EXPLICIT_UNIT_METADATA = "explicit_unit_metadata"
    EXPLICIT_INSTRUMENT_IDENTITY = "explicit_instrument_identity"
    EXPLICIT_KNOWLEDGE_TIME = "explicit_knowledge_time"
    EXPLICIT_COMPLETION_STATE = "explicit_completion_state"
    OPEN_CANDLE_COMPLETION_DIFFERENCE = (
        "open_candle_completion_difference"
    )
    FINAL_CANDLE_AVAILABILITY_DIFFERENCE = (
        "final_candle_availability_difference"
    )
    ROLLING_TICKER_SEMANTIC_ONLY = "rolling_ticker_semantic_only"
    LEGACY_FIELD_ABSENT = "legacy_field_absent"
    CANONICAL_FIELD_ABSENT = "canonical_field_absent"
    NUMERIC_MISMATCH = "numeric_mismatch"
    TIMESTAMP_MISMATCH = "timestamp_mismatch"
    SOURCE_SEMANTIC_MISMATCH = "source_semantic_mismatch"
    NON_FINITE_NUMERIC = "non_finite_numeric"
    BOOLEAN_NOT_NUMERIC = "boolean_not_numeric"


class MigrationGate(str, Enum):
    """Fixture-evidence gate; never scanner-switch authorization."""

    BLOCKED = "blocked"
    REVIEW_REQUIRED = "review_required"
    PARITY_ACCEPTABLE = "parity_acceptable"


@dataclass(frozen=True, slots=True)
class ParityFieldResult:
    classification: ParityClassification
    reason_code: ParityReasonCode
    numeric_delta: str | None = None
    notes: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.classification, ParityClassification):
            raise TypeError("classification must be a ParityClassification")
        if not isinstance(self.reason_code, ParityReasonCode):
            raise TypeError("reason_code must be a ParityReasonCode")
        if self.numeric_delta is not None:
            _decimal(self.numeric_delta)
        if self.notes is not None and (
            not isinstance(self.notes, str) or not self.notes.strip()
        ):
            raise ValueError("notes must be null or a non-empty string")

    def to_dict(self) -> dict[str, str | None]:
        return {
            "classification": self.classification.value,
            "reason_code": self.reason_code.value,
            "numeric_delta": self.numeric_delta,
            "notes": self.notes,
        }


@dataclass(frozen=True, slots=True)
class ParityRecord:
    fixture_identity: str
    observation_identity: str
    metric: str
    symbol: str
    field: str
    legacy_representation: str
    canonical_representation: str
    result: ParityFieldResult

    def __post_init__(self) -> None:
        for name in (
            "fixture_identity",
            "observation_identity",
            "metric",
            "symbol",
            "field",
        ):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be a non-empty string")
        if not isinstance(self.legacy_representation, str):
            raise TypeError("legacy_representation must be a string")
        if not isinstance(self.canonical_representation, str):
            raise TypeError("canonical_representation must be a string")
        if not isinstance(self.result, ParityFieldResult):
            raise TypeError("result must be a ParityFieldResult")

    @property
    def classification(self) -> ParityClassification:
        return self.result.classification

    @property
    def reason_code(self) -> ParityReasonCode:
        return self.result.reason_code

    def to_dict(self) -> dict[str, Any]:
        return {
            "fixture_identity": self.fixture_identity,
            "observation_identity": self.observation_identity,
            "metric": self.metric,
            "symbol": self.symbol,
            "field": self.field,
            "legacy_representation": self.legacy_representation,
            "canonical_representation": self.canonical_representation,
            **self.result.to_dict(),
        }


@dataclass(frozen=True, slots=True)
class ParitySummary:
    total_comparisons: int
    exact_parity_count: int
    numeric_equivalence_count: int
    expected_semantic_difference_count: int
    legacy_risk_count: int
    canonical_regression_count: int
    not_comparable_count: int
    reason_code_counts: tuple[tuple[str, int], ...]

    @classmethod
    def from_records(cls, records: Iterable[ParityRecord]) -> ParitySummary:
        materialized = tuple(records)
        counts = {
            classification: sum(
                record.classification is classification
                for record in materialized
            )
            for classification in ParityClassification
        }
        reason_counts = tuple(
            (reason.value, sum(record.reason_code is reason for record in materialized))
            for reason in ParityReasonCode
            if any(record.reason_code is reason for record in materialized)
        )
        return cls(
            total_comparisons=len(materialized),
            exact_parity_count=counts[ParityClassification.EXACT_PARITY],
            numeric_equivalence_count=counts[
                ParityClassification.NUMERICALLY_EQUIVALENT
            ],
            expected_semantic_difference_count=counts[
                ParityClassification.EXPECTED_SEMANTIC_DIFFERENCE
            ],
            legacy_risk_count=counts[ParityClassification.LEGACY_RISK],
            canonical_regression_count=counts[
                ParityClassification.CANONICAL_REGRESSION
            ],
            not_comparable_count=counts[ParityClassification.NOT_COMPARABLE],
            reason_code_counts=reason_counts,
        )

    @property
    def has_canonical_regression(self) -> bool:
        return self.canonical_regression_count > 0

    @property
    def has_legacy_risk(self) -> bool:
        return self.legacy_risk_count > 0

    @property
    def migration_gate(self) -> MigrationGate:
        if self.has_canonical_regression:
            return MigrationGate.BLOCKED
        if self.has_legacy_risk:
            return MigrationGate.REVIEW_REQUIRED
        return MigrationGate.PARITY_ACCEPTABLE

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_comparisons": self.total_comparisons,
            "exact_parity_count": self.exact_parity_count,
            "numeric_equivalence_count": self.numeric_equivalence_count,
            "expected_semantic_difference_count": (
                self.expected_semantic_difference_count
            ),
            "legacy_risk_count": self.legacy_risk_count,
            "canonical_regression_count": self.canonical_regression_count,
            "not_comparable_count": self.not_comparable_count,
            "has_canonical_regression": self.has_canonical_regression,
            "has_legacy_risk": self.has_legacy_risk,
            "reason_code_counts": dict(self.reason_code_counts),
        }


@dataclass(frozen=True, slots=True)
class ParityReport:
    fixture_identity: str
    metric: str
    records: tuple[ParityRecord, ...]
    schema_version: str = PARITY_REPORT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if self.schema_version != PARITY_REPORT_SCHEMA_VERSION:
            raise ValueError("unsupported parity report schema version")
        for name in ("fixture_identity", "metric"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be a non-empty string")
        if not isinstance(self.records, tuple) or any(
            not isinstance(record, ParityRecord) for record in self.records
        ):
            raise TypeError("records must be a ParityRecord tuple")
        if not self.records:
            raise ValueError("records must contain at least one comparison")
        if any(
            record.fixture_identity != self.fixture_identity
            or record.metric != self.metric
            for record in self.records
        ):
            raise ValueError("every record must belong to this report")
        ordered = tuple(sorted(self.records, key=_record_sort_key))
        object.__setattr__(self, "records", ordered)

    @property
    def summary(self) -> ParitySummary:
        return ParitySummary.from_records(self.records)

    @property
    def migration_gate(self) -> MigrationGate:
        return self.summary.migration_gate

    def to_dict(self) -> dict[str, Any]:
        summary = self.summary
        return {
            "schema_version": self.schema_version,
            "fixture_identity": self.fixture_identity,
            "metric": self.metric,
            "records": [record.to_dict() for record in self.records],
            "summary": summary.to_dict(),
            "migration_gate": summary.migration_gate.value,
        }

    def to_json(self) -> str:
        return json.dumps(
            self.to_dict(),
            allow_nan=False,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )


def compare_numeric_field(
    *,
    fixture_identity: str,
    observation_identity: str,
    metric: str,
    symbol: str,
    field: str,
    legacy_value: Any,
    canonical_value: Any,
    source_fact: Any | None = None,
) -> ParityRecord:
    """Compare finite numerics without making binary floats authoritative."""

    common = _record_context(
        fixture_identity,
        observation_identity,
        metric,
        symbol,
        field,
        legacy_value,
        canonical_value,
    )
    if isinstance(legacy_value, bool) or isinstance(canonical_value, bool):
        return _record(
            *common,
            ParityClassification.NOT_COMPARABLE,
            ParityReasonCode.BOOLEAN_NOT_NUMERIC,
        )
    try:
        legacy_decimal = _decimal(legacy_value)
        canonical_decimal = _decimal(canonical_value)
    except ValueError:
        return _record(
            *common,
            ParityClassification.NOT_COMPARABLE,
            ParityReasonCode.NON_FINITE_NUMERIC,
        )

    delta = legacy_decimal - canonical_decimal
    delta_text = _decimal_text(delta)
    if delta == 0:
        if type(legacy_value) is type(canonical_value) and (
            deterministic_representation(legacy_value)
            == deterministic_representation(canonical_value)
        ):
            return _record(
                *common,
                ParityClassification.EXACT_PARITY,
                ParityReasonCode.IDENTICAL_VALUE,
                delta_text,
            )
        return _record(
            *common,
            ParityClassification.NUMERICALLY_EQUIVALENT,
            ParityReasonCode.DECIMAL_FLOAT_EQUIVALENCE,
            delta_text,
            "Legacy float-origin values use their stable textual form.",
        )

    classification = ParityClassification.NOT_COMPARABLE
    if source_fact is not None:
        try:
            source_decimal = _decimal(source_fact)
        except ValueError:
            source_decimal = None
        if source_decimal is not None:
            legacy_matches = legacy_decimal == source_decimal
            canonical_matches = canonical_decimal == source_decimal
            if legacy_matches and not canonical_matches:
                classification = ParityClassification.CANONICAL_REGRESSION
            elif canonical_matches and not legacy_matches:
                classification = ParityClassification.LEGACY_RISK
    return _record(
        *common,
        classification,
        ParityReasonCode.NUMERIC_MISMATCH,
        delta_text,
        "A mismatch is attributed only when the supplied source fact proves it.",
    )


def compare_epoch_millis_field(
    *,
    fixture_identity: str,
    observation_identity: str,
    metric: str,
    symbol: str,
    field: str,
    legacy_millis: Any,
    canonical_timestamp: Any,
) -> ParityRecord:
    """Compare legacy epoch milliseconds with a canonical aware UTC value."""

    common = _record_context(
        fixture_identity,
        observation_identity,
        metric,
        symbol,
        field,
        legacy_millis,
        canonical_timestamp,
    )
    try:
        expected = _millis_to_utc(legacy_millis)
        actual = _timestamp(canonical_timestamp)
    except (TypeError, ValueError):
        return _record(
            *common,
            ParityClassification.NOT_COMPARABLE,
            ParityReasonCode.TIMESTAMP_MISMATCH,
        )
    if expected == actual:
        return _record(
            *common,
            ParityClassification.NUMERICALLY_EQUIVALENT,
            ParityReasonCode.UTC_REPRESENTATION_EQUIVALENCE,
            "0",
        )
    delta = Decimal(str((expected - actual).total_seconds()))
    return _record(
        *common,
        ParityClassification.CANONICAL_REGRESSION,
        ParityReasonCode.TIMESTAMP_MISMATCH,
        _decimal_text(delta),
        "The local source fixture proves the expected timestamp meaning.",
    )


def compare_kline_fixture(
    *,
    fixture_identity: str,
    observation_identity: str,
    symbol: str,
    raw_payload: bytes,
    canonical_evidence: EvidenceEnvelope,
) -> ParityReport:
    """Run one local kline fixture through the actual legacy parser."""

    payload = _fixture_json(raw_payload)
    if (
        not isinstance(payload, list)
        or len(payload) != 1
        or not isinstance(payload[0], list)
        or len(payload[0]) != 12
    ):
        raise ValueError("kline fixture must contain exactly one 12-field row")
    frame = klines_to_dataframe(payload)
    legacy = frame.iloc[0]
    source = payload[0]
    canonical = _canonical_metric(canonical_evidence, "klines")
    instrument = _mapping(canonical.get("instrument"), "instrument")
    canonical_symbol = instrument.get("venue_symbol")

    records: list[ParityRecord] = []
    records.append(
        _exact_or_difference(
            fixture_identity,
            observation_identity,
            "klines",
            symbol,
            "symbol",
            symbol,
            canonical_symbol,
        )
    )
    records.append(
        _semantic_difference(
            fixture_identity,
            observation_identity,
            "klines",
            symbol,
            "instrument_identity",
            symbol,
            instrument,
            ParityReasonCode.EXPLICIT_INSTRUMENT_IDENTITY,
        )
    )

    numeric_fields = (
        ("open", "open", 1),
        ("high", "high", 2),
        ("low", "low", 3),
        ("close", "close", 4),
        ("volume", "base_volume", 5),
        ("quote_asset_volume", "quote_volume", 7),
        ("taker_buy_base_volume", "taker_buy_base_volume", 9),
        ("taker_buy_quote_volume", "taker_buy_quote_volume", 10),
    )
    for legacy_field, canonical_field, source_index in numeric_fields:
        quantity = _mapping(canonical.get(canonical_field), canonical_field)
        records.append(
            compare_numeric_field(
                fixture_identity=fixture_identity,
                observation_identity=observation_identity,
                metric="klines",
                symbol=symbol,
                field=legacy_field,
                legacy_value=legacy[legacy_field],
                canonical_value=quantity.get("value"),
                source_fact=source[source_index],
            )
        )
        records.append(
            _unit_record(
                fixture_identity,
                observation_identity,
                "klines",
                symbol,
                f"{legacy_field}.unit",
                quantity.get("unit"),
            )
        )

    trade_count = _mapping(canonical.get("trade_count"), "trade_count")
    records.append(
        compare_numeric_field(
            fixture_identity=fixture_identity,
            observation_identity=observation_identity,
            metric="klines",
            symbol=symbol,
            field="number_of_trades",
            legacy_value=int(legacy["number_of_trades"]),
            canonical_value=trade_count.get("value"),
            source_fact=source[8],
        )
    )
    records.append(
        _unit_record(
            fixture_identity,
            observation_identity,
            "klines",
            symbol,
            "number_of_trades.unit",
            trade_count.get("unit"),
        )
    )
    for field, legacy_field, canonical_field in (
        ("open_time", "open_time", "open_time"),
        ("close_time", "close_time", "close_time"),
    ):
        records.append(
            compare_epoch_millis_field(
                fixture_identity=fixture_identity,
                observation_identity=observation_identity,
                metric="klines",
                symbol=symbol,
                field=field,
                legacy_millis=int(legacy[legacy_field]),
                canonical_timestamp=canonical.get(canonical_field),
            )
        )
    records.append(
        compare_epoch_millis_field(
            fixture_identity=fixture_identity,
            observation_identity=observation_identity,
            metric="klines",
            symbol=symbol,
            field="event_time",
            legacy_millis=int(legacy["open_time"]),
            canonical_timestamp=canonical_evidence.event_time,
        )
    )

    is_final = canonical.get("is_final")
    if not isinstance(is_final, bool):
        completion_classification = ParityClassification.CANONICAL_REGRESSION
        completion_reason = ParityReasonCode.CANONICAL_FIELD_ABSENT
        completion_notes = "Canonical kline completion must be a boolean."
    elif is_final:
        completion_classification = (
            ParityClassification.EXPECTED_SEMANTIC_DIFFERENCE
        )
        completion_reason = ParityReasonCode.EXPLICIT_COMPLETION_STATE
        completion_notes = (
            "The legacy parser exposes no candle-completion eligibility flag."
        )
    else:
        completion_classification = ParityClassification.LEGACY_RISK
        completion_reason = ParityReasonCode.OPEN_CANDLE_COMPLETION_DIFFERENCE
        completion_notes = (
            "The legacy parser exposes no candle-completion eligibility flag."
        )
    records.append(
        _difference(
            fixture_identity,
            observation_identity,
            "klines",
            symbol,
            "is_final",
            None,
            is_final,
            completion_classification,
            completion_reason,
            completion_notes,
        )
    )
    records.extend(
        _knowledge_time_records(
            fixture_identity,
            observation_identity,
            "klines",
            symbol,
            canonical_evidence,
            final_candle=is_final is True,
            minimum_available_at=(
                _minimum_kline_availability(
                    source[6],
                    canonical_evidence.received_at,
                )
                if is_final is True
                else canonical_evidence.received_at
            ),
        )
    )
    return ParityReport(fixture_identity, "klines", tuple(records))


def compare_ticker_24hr_fixture(
    *,
    fixture_identity: str,
    observation_identity: str,
    raw_payload: bytes,
    canonical_evidence: EvidenceEnvelope,
) -> ParityReport:
    """Compare the deterministic part of the legacy ticker acquisition path."""

    legacy = _fixture_json(raw_payload)
    if not isinstance(legacy, dict):
        raise ValueError("ticker fixture must be a JSON object")
    canonical = _canonical_metric(canonical_evidence, "ticker_24hr")
    instrument = _mapping(canonical.get("instrument"), "instrument")
    symbol = legacy.get("symbol")
    if not isinstance(symbol, str) or not symbol:
        raise ValueError("ticker fixture symbol must be a non-empty string")

    records: list[ParityRecord] = [
        _exact_or_difference(
            fixture_identity,
            observation_identity,
            "ticker_24hr",
            symbol,
            "symbol",
            symbol,
            instrument.get("venue_symbol"),
        ),
        _semantic_difference(
            fixture_identity,
            observation_identity,
            "ticker_24hr",
            symbol,
            "instrument_identity",
            symbol,
            instrument,
            ParityReasonCode.EXPLICIT_INSTRUMENT_IDENTITY,
        ),
        _semantic_difference(
            fixture_identity,
            observation_identity,
            "ticker_24hr",
            symbol,
            "window_semantics",
            "ticker_24hr endpoint",
            canonical.get("window_semantics"),
            ParityReasonCode.ROLLING_TICKER_SEMANTIC_ONLY,
            "This is a rolling 24-hour snapshot, not a calendar-day return "
            "or a historical candle.",
        ),
    ]
    numeric_fields = (
        ("priceChange", "price_change"),
        ("priceChangePercent", "price_change_percent"),
        ("weightedAvgPrice", "weighted_average_price"),
        ("lastPrice", "last_price"),
        ("lastQty", "last_quantity"),
        ("openPrice", "open_price"),
        ("highPrice", "high_price"),
        ("lowPrice", "low_price"),
        ("volume", "base_volume"),
        ("quoteVolume", "quote_volume"),
    )
    for legacy_field, canonical_field in numeric_fields:
        quantity = _mapping(canonical.get(canonical_field), canonical_field)
        legacy_float = _legacy_float(legacy.get(legacy_field), legacy_field)
        records.append(
            compare_numeric_field(
                fixture_identity=fixture_identity,
                observation_identity=observation_identity,
                metric="ticker_24hr",
                symbol=symbol,
                field=legacy_field,
                legacy_value=legacy_float,
                canonical_value=quantity.get("value"),
                source_fact=legacy.get(legacy_field),
            )
        )
        records.append(
            _unit_record(
                fixture_identity,
                observation_identity,
                "ticker_24hr",
                symbol,
                f"{legacy_field}.unit",
                quantity.get("unit"),
            )
        )

    for legacy_field, canonical_field in (
        ("firstId", "first_trade_id"),
        ("lastId", "last_trade_id"),
        ("count", "trade_count"),
    ):
        quantity = _mapping(canonical.get(canonical_field), canonical_field)
        records.append(
            compare_numeric_field(
                fixture_identity=fixture_identity,
                observation_identity=observation_identity,
                metric="ticker_24hr",
                symbol=symbol,
                field=legacy_field,
                legacy_value=legacy.get(legacy_field),
                canonical_value=quantity.get("value"),
                source_fact=legacy.get(legacy_field),
            )
        )
        records.append(
            _unit_record(
                fixture_identity,
                observation_identity,
                "ticker_24hr",
                symbol,
                f"{legacy_field}.unit",
                quantity.get("unit"),
            )
        )
    for legacy_field, canonical_field in (
        ("openTime", "window_open_time"),
        ("closeTime", "window_close_time"),
    ):
        records.append(
            compare_epoch_millis_field(
                fixture_identity=fixture_identity,
                observation_identity=observation_identity,
                metric="ticker_24hr",
                symbol=symbol,
                field=legacy_field,
                legacy_millis=legacy.get(legacy_field),
                canonical_timestamp=canonical.get(canonical_field),
            )
        )
    records.append(
        compare_epoch_millis_field(
            fixture_identity=fixture_identity,
            observation_identity=observation_identity,
            metric="ticker_24hr",
            symbol=symbol,
            field="event_time",
            legacy_millis=legacy.get("closeTime"),
            canonical_timestamp=canonical_evidence.event_time,
        )
    )
    records.extend(
        _knowledge_time_records(
            fixture_identity,
            observation_identity,
            "ticker_24hr",
            symbol,
            canonical_evidence,
            final_candle=False,
            minimum_available_at=canonical_evidence.received_at,
        )
    )
    return ParityReport(fixture_identity, "ticker_24hr", tuple(records))


def deterministic_representation(value: Any) -> str:
    """Return canonical JSON text, never arbitrary Python ``repr`` output."""

    normalized = _json_value(value)
    return json.dumps(
        normalized,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _record_context(
    fixture_identity: str,
    observation_identity: str,
    metric: str,
    symbol: str,
    field: str,
    legacy_value: Any,
    canonical_value: Any,
) -> tuple[str, str, str, str, str, str, str]:
    return (
        fixture_identity,
        observation_identity,
        metric,
        symbol,
        field,
        _comparison_representation(legacy_value),
        _comparison_representation(canonical_value),
    )


def _record(
    fixture_identity: str,
    observation_identity: str,
    metric: str,
    symbol: str,
    field: str,
    legacy_representation: str,
    canonical_representation: str,
    classification: ParityClassification,
    reason_code: ParityReasonCode,
    numeric_delta: str | None = None,
    notes: str | None = None,
) -> ParityRecord:
    return ParityRecord(
        fixture_identity,
        observation_identity,
        metric,
        symbol,
        field,
        legacy_representation,
        canonical_representation,
        ParityFieldResult(
            classification,
            reason_code,
            numeric_delta,
            notes,
        ),
    )


def _difference(
    fixture_identity: str,
    observation_identity: str,
    metric: str,
    symbol: str,
    field: str,
    legacy_value: Any,
    canonical_value: Any,
    classification: ParityClassification,
    reason_code: ParityReasonCode,
    notes: str | None = None,
) -> ParityRecord:
    return _record(
        *_record_context(
            fixture_identity,
            observation_identity,
            metric,
            symbol,
            field,
            legacy_value,
            canonical_value,
        ),
        classification,
        reason_code,
        None,
        notes,
    )


def _semantic_difference(
    fixture_identity: str,
    observation_identity: str,
    metric: str,
    symbol: str,
    field: str,
    legacy_value: Any,
    canonical_value: Any,
    reason_code: ParityReasonCode,
    notes: str | None = None,
) -> ParityRecord:
    return _difference(
        fixture_identity,
        observation_identity,
        metric,
        symbol,
        field,
        legacy_value,
        canonical_value,
        ParityClassification.EXPECTED_SEMANTIC_DIFFERENCE,
        reason_code,
        notes,
    )


def _exact_or_difference(
    fixture_identity: str,
    observation_identity: str,
    metric: str,
    symbol: str,
    field: str,
    legacy_value: Any,
    canonical_value: Any,
) -> ParityRecord:
    common = _record_context(
        fixture_identity,
        observation_identity,
        metric,
        symbol,
        field,
        legacy_value,
        canonical_value,
    )
    if type(legacy_value) is type(canonical_value) and legacy_value == canonical_value:
        return _record(
            *common,
            ParityClassification.EXACT_PARITY,
            ParityReasonCode.IDENTICAL_VALUE,
        )
    reason = (
        ParityReasonCode.LEGACY_FIELD_ABSENT
        if legacy_value is None
        else ParityReasonCode.SOURCE_SEMANTIC_MISMATCH
    )
    return _record(
        *common,
        ParityClassification.NOT_COMPARABLE,
        reason,
    )


def _knowledge_time_records(
    fixture_identity: str,
    observation_identity: str,
    metric: str,
    symbol: str,
    evidence: EvidenceEnvelope,
    *,
    final_candle: bool,
    minimum_available_at: datetime | None,
) -> tuple[ParityRecord, ...]:
    available_reason = (
        ParityReasonCode.FINAL_CANDLE_AVAILABILITY_DIFFERENCE
        if final_candle
        else ParityReasonCode.EXPLICIT_KNOWLEDGE_TIME
    )
    if evidence.available_at is None:
        available_record = _difference(
            fixture_identity,
            observation_identity,
            metric,
            symbol,
            "available_at",
            None,
            None,
            ParityClassification.CANONICAL_REGRESSION,
            ParityReasonCode.CANONICAL_FIELD_ABSENT,
        )
    elif (
        minimum_available_at is not None
        and evidence.available_at < minimum_available_at
    ):
        available_record = _difference(
            fixture_identity,
            observation_identity,
            metric,
            symbol,
            "available_at",
            None,
            evidence.available_at,
            ParityClassification.CANONICAL_REGRESSION,
            ParityReasonCode.TIMESTAMP_MISMATCH,
            "Canonical knowledge time is earlier than the fixture justifies.",
        )
    else:
        available_record = _semantic_difference(
            fixture_identity,
            observation_identity,
            metric,
            symbol,
            "available_at",
            None,
            evidence.available_at,
            available_reason,
        )
    if evidence.received_at is None:
        received_record = _difference(
            fixture_identity,
            observation_identity,
            metric,
            symbol,
            "received_at",
            None,
            None,
            ParityClassification.CANONICAL_REGRESSION,
            ParityReasonCode.CANONICAL_FIELD_ABSENT,
        )
    else:
        received_record = _semantic_difference(
            fixture_identity,
            observation_identity,
            metric,
            symbol,
            "received_at",
            None,
            evidence.received_at,
            ParityReasonCode.EXPLICIT_KNOWLEDGE_TIME,
        )
    return (available_record, received_record)


def _unit_record(
    fixture_identity: str,
    observation_identity: str,
    metric: str,
    symbol: str,
    field: str,
    canonical_unit: Any,
) -> ParityRecord:
    if not isinstance(canonical_unit, Mapping):
        return _difference(
            fixture_identity,
            observation_identity,
            metric,
            symbol,
            field,
            None,
            canonical_unit,
            ParityClassification.CANONICAL_REGRESSION,
            ParityReasonCode.CANONICAL_FIELD_ABSENT,
            "Canonical quantities require explicit unit metadata.",
        )
    return _semantic_difference(
        fixture_identity,
        observation_identity,
        metric,
        symbol,
        field,
        None,
        canonical_unit,
        ParityReasonCode.EXPLICIT_UNIT_METADATA,
    )


def _minimum_kline_availability(
    close_millis: Any,
    received_at: datetime | None,
) -> datetime | None:
    close_time = _millis_to_utc(close_millis)
    if received_at is None:
        return close_time
    return max(close_time, received_at)


def _canonical_metric(
    evidence: EvidenceEnvelope,
    expected_metric: str,
) -> Mapping[str, Any]:
    if not isinstance(evidence, EvidenceEnvelope):
        raise TypeError("canonical_evidence must be an EvidenceEnvelope")
    value = _mapping(evidence.value, "canonical evidence value")
    if value.get("metric") != expected_metric:
        raise ValueError("canonical evidence metric does not match fixture metric")
    return value


def _mapping(value: Any, field_name: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ValueError(f"{field_name} must be a mapping")
    return value


def _fixture_json(raw_payload: bytes) -> Any:
    if not isinstance(raw_payload, bytes):
        raise TypeError("raw_payload must be bytes")
    try:
        return json.loads(
            raw_payload.decode("utf-8"),
            parse_constant=lambda value: (_raise_invalid_constant(value)),
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("fixture must be strict UTF-8 JSON") from error


def _raise_invalid_constant(value: str) -> None:
    raise ValueError(f"fixture contains non-finite numeric token: {value}")


def _legacy_float(value: Any, field_name: str) -> float:
    if isinstance(value, bool):
        raise ValueError(f"{field_name} is not a legacy numeric value")
    try:
        result = float(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"{field_name} is not a legacy numeric value") from error
    if not math.isfinite(result):
        raise ValueError(f"{field_name} must be finite")
    return result


def _decimal(value: Any) -> Decimal:
    if isinstance(value, bool):
        raise ValueError("boolean is not numeric")
    if isinstance(value, Decimal):
        result = value
    elif isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("numeric value must be finite")
        result = Decimal(str(value))
    elif isinstance(value, (int, str)):
        try:
            result = Decimal(value)
        except (InvalidOperation, ValueError) as error:
            raise ValueError("numeric value is invalid") from error
    else:
        raise ValueError("numeric value is invalid")
    if not result.is_finite():
        raise ValueError("numeric value must be finite")
    return result


def _decimal_text(value: Decimal) -> str:
    if value == 0:
        return "0"
    return format(value.normalize(), "f")


def _millis_to_utc(value: Any) -> datetime:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError("epoch milliseconds must be a non-negative integer")
    seconds, milliseconds = divmod(value, 1000)
    try:
        return _UNIX_EPOCH + timedelta(
            seconds=seconds,
            milliseconds=milliseconds,
        )
    except OverflowError as error:
        raise ValueError("epoch milliseconds are out of range") from error


def _timestamp(value: Any) -> datetime:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must be timezone-aware")
        return value.astimezone(timezone.utc)
    if not isinstance(value, str):
        raise TypeError("timestamp must be an aware datetime or string")
    text = value[:-1] + "+00:00" if value.endswith("Z") else value
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("timestamp must be timezone-aware")
    return parsed.astimezone(timezone.utc)


def _json_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return serialize_timestamp(value)
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("representation must not contain NaN or infinity")
        return _decimal_text(value)
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("representation must not contain NaN or infinity")
        return value
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) for key in value):
            raise TypeError("representation mapping keys must be strings")
        return {key: _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    if hasattr(value, "item"):
        return _json_value(value.item())
    raise TypeError("representation value must be JSON-compatible")


def _comparison_representation(value: Any) -> str:
    try:
        return deterministic_representation(value)
    except ValueError:
        if isinstance(value, float) and not math.isfinite(value):
            token = "nan" if math.isnan(value) else (
                "positive_infinity" if value > 0 else "negative_infinity"
            )
            return deterministic_representation({"invalid_numeric": token})
        if isinstance(value, Decimal) and not value.is_finite():
            return deterministic_representation(
                {"invalid_numeric": str(value).casefold()}
            )
        raise


def _record_sort_key(record: ParityRecord) -> tuple[str, ...]:
    return (
        record.fixture_identity,
        record.metric,
        record.symbol,
        record.field,
        record.reason_code.value,
        record.classification.value,
    )

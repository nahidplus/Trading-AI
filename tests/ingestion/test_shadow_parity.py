import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from backend.data.processor import klines_to_dataframe
from backend.domain import (
    CoverageInput,
    InstrumentIdentity,
    MarketType,
    SourceHealthState,
    SupportState,
)
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BINANCE_KLINE_SOURCE,
    BINANCE_TICKER_SOURCE,
    BinancePublicRestShadowAdapter,
    StaticBinanceInstrumentResolver,
)
from backend.ingestion.shadow_parity import (
    PARITY_REPORT_SCHEMA_VERSION,
    MigrationGate,
    ParityClassification,
    ParityFieldResult,
    ParityReasonCode,
    ParityRecord,
    ParityReport,
    ParitySummary,
    compare_epoch_millis_field,
    compare_kline_fixture,
    compare_numeric_field,
    compare_ticker_24hr_fixture,
    deterministic_representation,
)


NOW = datetime(2026, 8, 11, 12, 0, tzinfo=timezone.utc)
NOW_MS = int(NOW.timestamp() * 1000)
BTC = InstrumentIdentity(
    "binance",
    MarketType.PERPETUAL,
    "BTC",
    "USDT",
    "BTCUSDT",
)
FINAL_KLINE_ROW = [
    NOW_MS - 3_600_000,
    "60000.10",
    "60500.20",
    "59900.30",
    "60300.40",
    "12.500",
    NOW_MS - 1,
    "753000.50",
    321,
    "6.250",
    "376500.25",
    "0",
]
OPEN_KLINE_ROW = [
    NOW_MS,
    "60300.40",
    "60600.50",
    "60200.25",
    "60400.75",
    "5.125",
    NOW_MS + 3_600_000 - 1,
    "309550.25",
    123,
    "2.500",
    "151000.125",
    "0",
]
TICKER_PAYLOAD = {
    "symbol": "BTCUSDT",
    "priceChange": "-125.50",
    "priceChangePercent": "-0.2083",
    "weightedAvgPrice": "60100.125",
    "lastPrice": "60000.25",
    "lastQty": "0.010",
    "openPrice": "60125.75",
    "highPrice": "61000.00",
    "lowPrice": "59000.50",
    "volume": "1234.500",
    "quoteVolume": "74100000.25",
    "openTime": NOW_MS - 86_400_000,
    "closeTime": NOW_MS,
    "firstId": 100,
    "lastId": 200,
    "count": 101,
}


def _json_bytes(value):
    return json.dumps(value, separators=(",", ":")).encode("utf-8")


def _coverage(source):
    return (
        CoverageInput(
            source=source,
            support_state=SupportState.SUPPORTED,
            health=SourceHealthState.HEALTHY,
            observed=True,
        ),
    )


@pytest.fixture
def adapter():
    return BinancePublicRestShadowAdapter(
        StaticBinanceInstrumentResolver((BTC,))
    )


def _kline_evidence(adapter, row, *, as_of=NOW, received_at=NOW):
    prepared = adapter.prepare_kline(
        _json_bytes([row]),
        symbol="BTCUSDT",
        interval="1h",
        received_at=received_at,
        as_of=as_of,
        coverage_inputs=_coverage(BINANCE_KLINE_SOURCE),
    )
    return prepared.normalizer.normalize(prepared.observation).evidence


def _ticker_evidence(adapter):
    prepared = adapter.prepare_ticker_24hr(
        _json_bytes(TICKER_PAYLOAD),
        received_at=NOW,
        source_observation_id="parity-ticker-001",
        coverage_inputs=_coverage(BINANCE_TICKER_SOURCE),
    )
    return prepared.normalizer.normalize(prepared.observation).evidence


def _kline_report(adapter, row=FINAL_KLINE_ROW):
    evidence = _kline_evidence(adapter, row)
    return compare_kline_fixture(
        fixture_identity=(
            "final-kline-001" if row is FINAL_KLINE_ROW else "open-kline-001"
        ),
        observation_identity="raw-kline-001",
        symbol="BTCUSDT",
        raw_payload=_json_bytes([row]),
        canonical_evidence=evidence,
    )


def _ticker_report(adapter):
    return compare_ticker_24hr_fixture(
        fixture_identity="ticker-001",
        observation_identity="raw-ticker-001",
        raw_payload=_json_bytes(TICKER_PAYLOAD),
        canonical_evidence=_ticker_evidence(adapter),
    )


def _field(report, name):
    matches = [record for record in report.records if record.field == name]
    assert len(matches) == 1
    return matches[0]


def _synthetic_record(field, classification, reason):
    return ParityRecord(
        "fixture",
        "observation",
        "metric",
        "BTCUSDT",
        field,
        "null",
        "null",
        ParityFieldResult(classification, reason),
    )


def test_import_is_side_effect_free_and_does_not_load_transport(tmp_path):
    repository_root = Path(__file__).resolve().parents[2]
    environment = os.environ.copy()
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    environment["PYTHONPATH"] = str(repository_root)
    command = (
        "import sys; import backend.ingestion.shadow_parity; "
        "blocked=('requests','backend.exchanges.binance.client',"
        "'backend.exchanges.binance.rest'); "
        "print(any(name in sys.modules for name in blocked))"
    )
    result = subprocess.run(
        [sys.executable, "-c", command],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "False"
    assert list(tmp_path.iterdir()) == []


def test_classification_reason_and_gate_values_are_stable():
    assert [item.value for item in ParityClassification] == [
        "exact_parity",
        "numerically_equivalent",
        "expected_semantic_difference",
        "legacy_risk",
        "canonical_regression",
        "not_comparable",
    ]
    assert ParityReasonCode.NUMERIC_MISMATCH.value == "numeric_mismatch"
    assert MigrationGate.BLOCKED.value == "blocked"


def test_deterministic_representation_is_sorted_json_not_repr():
    first = deterministic_representation({"b": [2, 1], "a": "value"})
    second = deterministic_representation({"a": "value", "b": [2, 1]})
    assert first == second == '{"a":"value","b":[2,1]}'


def test_report_orders_records_and_serializes_deterministically():
    records = (
        _synthetic_record(
            "zeta",
            ParityClassification.NOT_COMPARABLE,
            ParityReasonCode.CANONICAL_FIELD_ABSENT,
        ),
        _synthetic_record(
            "alpha",
            ParityClassification.EXACT_PARITY,
            ParityReasonCode.IDENTICAL_VALUE,
        ),
    )
    report = ParityReport("fixture", "metric", records)
    assert [record.field for record in report.records] == ["alpha", "zeta"]
    assert report.to_json() == report.to_json()
    assert json.loads(report.to_json()) == report.to_dict()
    assert report.to_dict()["schema_version"] == PARITY_REPORT_SCHEMA_VERSION


def test_report_rejects_empty_or_cross_fixture_records():
    with pytest.raises(ValueError, match="at least one"):
        ParityReport("fixture", "metric", ())
    record = _synthetic_record(
        "field",
        ParityClassification.EXACT_PARITY,
        ParityReasonCode.IDENTICAL_VALUE,
    )
    with pytest.raises(ValueError, match="belong"):
        ParityReport("different-fixture", "metric", (record,))


def test_summary_aggregates_every_classification_exactly():
    records = tuple(
        _synthetic_record(
            classification.value,
            classification,
            ParityReasonCode.IDENTICAL_VALUE,
        )
        for classification in ParityClassification
    )
    summary = ParitySummary.from_records(records)
    assert summary.total_comparisons == 6
    assert summary.exact_parity_count == 1
    assert summary.numeric_equivalence_count == 1
    assert summary.expected_semantic_difference_count == 1
    assert summary.legacy_risk_count == 1
    assert summary.canonical_regression_count == 1
    assert summary.not_comparable_count == 1


def test_migration_gate_blocked_on_canonical_regression():
    summary = ParitySummary.from_records(
        (
            _synthetic_record(
                "field",
                ParityClassification.CANONICAL_REGRESSION,
                ParityReasonCode.NUMERIC_MISMATCH,
            ),
        )
    )
    assert summary.migration_gate is MigrationGate.BLOCKED
    assert summary.has_canonical_regression is True


def test_migration_gate_review_required_on_legacy_risk_only():
    summary = ParitySummary.from_records(
        (
            _synthetic_record(
                "field",
                ParityClassification.LEGACY_RISK,
                ParityReasonCode.OPEN_CANDLE_COMPLETION_DIFFERENCE,
            ),
        )
    )
    assert summary.migration_gate is MigrationGate.REVIEW_REQUIRED
    assert summary.has_legacy_risk is True


def test_migration_gate_accepts_understood_non_risk_differences():
    summary = ParitySummary.from_records(
        (
            _synthetic_record(
                "field",
                ParityClassification.EXPECTED_SEMANTIC_DIFFERENCE,
                ParityReasonCode.EXPLICIT_UNIT_METADATA,
            ),
            _synthetic_record(
                "other",
                ParityClassification.NOT_COMPARABLE,
                ParityReasonCode.LEGACY_FIELD_ABSENT,
            ),
        )
    )
    assert summary.migration_gate is MigrationGate.PARITY_ACCEPTABLE


@pytest.mark.parametrize(
    "field",
    (
        "open",
        "high",
        "low",
        "close",
        "volume",
        "quote_asset_volume",
        "taker_buy_base_volume",
        "taker_buy_quote_volume",
        "number_of_trades",
    ),
)
def test_final_kline_numeric_meaning_is_equivalent(adapter, field):
    record = _field(_kline_report(adapter), field)
    assert record.classification is ParityClassification.NUMERICALLY_EQUIVALENT
    assert record.reason_code is ParityReasonCode.DECIMAL_FLOAT_EQUIVALENCE
    assert record.result.numeric_delta == "0"


@pytest.mark.parametrize("field", ("open_time", "close_time", "event_time"))
def test_final_kline_timestamp_meaning_is_equivalent(adapter, field):
    record = _field(_kline_report(adapter), field)
    assert record.classification is ParityClassification.NUMERICALLY_EQUIVALENT
    assert record.reason_code is ParityReasonCode.UTC_REPRESENTATION_EQUIVALENCE


def test_final_kline_symbol_and_instrument_are_separate_comparisons(adapter):
    report = _kline_report(adapter)
    assert _field(report, "symbol").classification is (
        ParityClassification.EXACT_PARITY
    )
    identity = _field(report, "instrument_identity")
    assert identity.classification is (
        ParityClassification.EXPECTED_SEMANTIC_DIFFERENCE
    )
    assert identity.reason_code is ParityReasonCode.EXPLICIT_INSTRUMENT_IDENTITY


@pytest.mark.parametrize(
    "field",
    (
        "open.unit",
        "high.unit",
        "low.unit",
        "close.unit",
        "volume.unit",
        "quote_asset_volume.unit",
        "number_of_trades.unit",
    ),
)
def test_final_kline_unit_metadata_remains_visible(adapter, field):
    record = _field(_kline_report(adapter), field)
    assert record.classification is (
        ParityClassification.EXPECTED_SEMANTIC_DIFFERENCE
    )
    assert record.reason_code is ParityReasonCode.EXPLICIT_UNIT_METADATA
    assert record.legacy_representation == "null"


def test_final_kline_completion_and_knowledge_time_are_explicit(adapter):
    evidence = _kline_evidence(adapter, FINAL_KLINE_ROW)
    report = _kline_report(adapter)
    completion = _field(report, "is_final")
    available = _field(report, "available_at")
    received = _field(report, "received_at")
    assert evidence.value["is_final"] is True
    assert evidence.available_at >= datetime.fromtimestamp(
        FINAL_KLINE_ROW[6] / 1000,
        tz=timezone.utc,
    )
    assert completion.classification is (
        ParityClassification.EXPECTED_SEMANTIC_DIFFERENCE
    )
    assert completion.reason_code is ParityReasonCode.EXPLICIT_COMPLETION_STATE
    assert available.reason_code is (
        ParityReasonCode.FINAL_CANDLE_AVAILABILITY_DIFFERENCE
    )
    assert received.reason_code is ParityReasonCode.EXPLICIT_KNOWLEDGE_TIME


def test_valid_final_kline_has_no_regression_and_is_acceptable(adapter):
    report = _kline_report(adapter)
    assert report.summary.canonical_regression_count == 0
    assert report.summary.legacy_risk_count == 0
    assert report.migration_gate is MigrationGate.PARITY_ACCEPTABLE


def test_missing_canonical_completion_is_a_blocking_regression(adapter):
    payload = _kline_evidence(adapter, FINAL_KLINE_ROW).to_dict()
    payload["value"].pop("is_final")
    evidence_type = type(_kline_evidence(adapter, FINAL_KLINE_ROW))
    evidence = evidence_type.from_dict(payload)
    report = compare_kline_fixture(
        fixture_identity="missing-completion",
        observation_identity="raw-kline-001",
        symbol="BTCUSDT",
        raw_payload=_json_bytes([FINAL_KLINE_ROW]),
        canonical_evidence=evidence,
    )
    assert _field(report, "is_final").classification is (
        ParityClassification.CANONICAL_REGRESSION
    )
    assert report.migration_gate is MigrationGate.BLOCKED


def test_missing_canonical_unit_is_a_blocking_regression(adapter):
    payload = _kline_evidence(adapter, FINAL_KLINE_ROW).to_dict()
    payload["value"]["close"]["unit"] = None
    evidence_type = type(_kline_evidence(adapter, FINAL_KLINE_ROW))
    evidence = evidence_type.from_dict(payload)
    report = compare_kline_fixture(
        fixture_identity="missing-unit",
        observation_identity="raw-kline-001",
        symbol="BTCUSDT",
        raw_payload=_json_bytes([FINAL_KLINE_ROW]),
        canonical_evidence=evidence,
    )
    assert _field(report, "close.unit").classification is (
        ParityClassification.CANONICAL_REGRESSION
    )
    assert report.migration_gate is MigrationGate.BLOCKED


def test_premature_final_knowledge_time_is_a_blocking_regression(adapter):
    payload = _kline_evidence(adapter, FINAL_KLINE_ROW).to_dict()
    payload["available_at"] = (NOW - timedelta(hours=2)).isoformat()
    evidence_type = type(_kline_evidence(adapter, FINAL_KLINE_ROW))
    evidence = evidence_type.from_dict(payload)
    report = compare_kline_fixture(
        fixture_identity="premature-knowledge",
        observation_identity="raw-kline-001",
        symbol="BTCUSDT",
        raw_payload=_json_bytes([FINAL_KLINE_ROW]),
        canonical_evidence=evidence,
    )
    available = _field(report, "available_at")
    assert available.classification is ParityClassification.CANONICAL_REGRESSION
    assert available.reason_code is ParityReasonCode.TIMESTAMP_MISMATCH
    assert report.migration_gate is MigrationGate.BLOCKED


def test_open_kline_legacy_parser_exposes_row_without_completion(adapter):
    frame = klines_to_dataframe([OPEN_KLINE_ROW])
    report = _kline_report(adapter, OPEN_KLINE_ROW)
    assert frame.iloc[0]["close"] == float(OPEN_KLINE_ROW[4])
    assert "is_final" not in frame.columns
    assert _field(report, "close").classification is (
        ParityClassification.NUMERICALLY_EQUIVALENT
    )


def test_open_kline_canonical_state_is_audit_only_quality(adapter):
    evidence = _kline_evidence(adapter, OPEN_KLINE_ROW)
    assert evidence.value["is_final"] is False
    assert evidence.quality_score == 0.0
    assert evidence.available_at == NOW


def test_open_kline_completion_ambiguity_is_legacy_risk(adapter):
    report = _kline_report(adapter, OPEN_KLINE_ROW)
    completion = _field(report, "is_final")
    assert completion.classification is ParityClassification.LEGACY_RISK
    assert completion.reason_code is (
        ParityReasonCode.OPEN_CANDLE_COMPLETION_DIFFERENCE
    )
    assert report.migration_gate is MigrationGate.REVIEW_REQUIRED
    assert report.summary.canonical_regression_count == 0


def test_open_kline_knowledge_time_difference_is_independent(adapter):
    report = _kline_report(adapter, OPEN_KLINE_ROW)
    for field in ("available_at", "received_at"):
        record = _field(report, field)
        assert record.classification is (
            ParityClassification.EXPECTED_SEMANTIC_DIFFERENCE
        )
        assert record.reason_code is ParityReasonCode.EXPLICIT_KNOWLEDGE_TIME


@pytest.mark.parametrize(
    "field",
    (
        "priceChange",
        "priceChangePercent",
        "weightedAvgPrice",
        "lastPrice",
        "lastQty",
        "openPrice",
        "highPrice",
        "lowPrice",
        "volume",
        "quoteVolume",
        "firstId",
        "lastId",
        "count",
    ),
)
def test_ticker_shared_numeric_meaning_is_equivalent(adapter, field):
    record = _field(_ticker_report(adapter), field)
    assert record.classification is ParityClassification.NUMERICALLY_EQUIVALENT
    assert record.result.numeric_delta == "0"


def test_ticker_symbol_is_exact_and_identity_is_explicit(adapter):
    report = _ticker_report(adapter)
    assert _field(report, "symbol").classification is (
        ParityClassification.EXACT_PARITY
    )
    assert _field(report, "instrument_identity").reason_code is (
        ParityReasonCode.EXPLICIT_INSTRUMENT_IDENTITY
    )


def test_ticker_rolling_24h_semantics_are_not_reinterpreted(adapter):
    record = _field(_ticker_report(adapter), "window_semantics")
    assert record.classification is (
        ParityClassification.EXPECTED_SEMANTIC_DIFFERENCE
    )
    assert record.reason_code is ParityReasonCode.ROLLING_TICKER_SEMANTIC_ONLY
    assert "calendar-day" in record.result.notes
    assert "historical candle" in record.result.notes


@pytest.mark.parametrize(
    "field",
    (
        "priceChange.unit",
        "priceChangePercent.unit",
        "volume.unit",
        "quoteVolume.unit",
        "count.unit",
    ),
)
def test_ticker_explicit_units_are_semantic_differences(adapter, field):
    record = _field(_ticker_report(adapter), field)
    assert record.classification is (
        ParityClassification.EXPECTED_SEMANTIC_DIFFERENCE
    )
    assert record.reason_code is ParityReasonCode.EXPLICIT_UNIT_METADATA


def test_ticker_times_and_knowledge_time_are_explicit(adapter):
    report = _ticker_report(adapter)
    for field in ("openTime", "closeTime", "event_time"):
        assert _field(report, field).reason_code is (
            ParityReasonCode.UTC_REPRESENTATION_EQUIVALENCE
        )
    for field in ("available_at", "received_at"):
        assert _field(report, field).reason_code is (
            ParityReasonCode.EXPLICIT_KNOWLEDGE_TIME
        )
    assert report.summary.canonical_regression_count == 0
    assert report.migration_gate is MigrationGate.PARITY_ACCEPTABLE


def test_decimal_float_difference_is_numeric_not_representational_parity():
    record = compare_numeric_field(
        fixture_identity="decimal-edge",
        observation_identity="observation",
        metric="klines",
        symbol="BTCUSDT",
        field="close",
        legacy_value=0.1,
        canonical_value="0.100",
        source_fact="0.100",
    )
    assert record.classification is ParityClassification.NUMERICALLY_EQUIVALENT
    assert record.legacy_representation == "0.1"
    assert record.canonical_representation == '"0.100"'


def test_source_proven_canonical_numeric_mismatch_is_stop_signal():
    record = compare_numeric_field(
        fixture_identity="bad-canonical",
        observation_identity="observation",
        metric="klines",
        symbol="BTCUSDT",
        field="close",
        legacy_value=1.25,
        canonical_value="1.26",
        source_fact="1.25",
    )
    report = ParityReport("bad-canonical", "klines", (record,))
    assert record.classification is ParityClassification.CANONICAL_REGRESSION
    assert report.migration_gate is MigrationGate.BLOCKED


def test_source_proven_legacy_precision_loss_is_legacy_risk():
    record = compare_numeric_field(
        fixture_identity="legacy-precision",
        observation_identity="observation",
        metric="klines",
        symbol="BTCUSDT",
        field="close",
        legacy_value=float("0.10000000000000001"),
        canonical_value="0.10000000000000001",
        source_fact="0.10000000000000001",
    )
    assert record.classification is ParityClassification.LEGACY_RISK


def test_unattributed_numeric_mismatch_is_not_comparable():
    record = compare_numeric_field(
        fixture_identity="unknown-authority",
        observation_identity="observation",
        metric="klines",
        symbol="BTCUSDT",
        field="close",
        legacy_value=1,
        canonical_value=2,
    )
    assert record.classification is ParityClassification.NOT_COMPARABLE
    assert record.reason_code is ParityReasonCode.NUMERIC_MISMATCH


@pytest.mark.parametrize("invalid", (float("nan"), float("inf"), float("-inf")))
def test_non_finite_numeric_is_never_parity(invalid):
    record = compare_numeric_field(
        fixture_identity="invalid",
        observation_identity="observation",
        metric="klines",
        symbol="BTCUSDT",
        field="close",
        legacy_value=invalid,
        canonical_value="1",
    )
    assert record.classification is ParityClassification.NOT_COMPARABLE
    assert record.reason_code is ParityReasonCode.NON_FINITE_NUMERIC


def test_boolean_is_never_numeric_parity():
    record = compare_numeric_field(
        fixture_identity="boolean",
        observation_identity="observation",
        metric="klines",
        symbol="BTCUSDT",
        field="close",
        legacy_value=True,
        canonical_value=1,
    )
    assert record.classification is ParityClassification.NOT_COMPARABLE
    assert record.reason_code is ParityReasonCode.BOOLEAN_NOT_NUMERIC


def test_timestamp_mismatch_is_source_proven_canonical_regression():
    record = compare_epoch_millis_field(
        fixture_identity="timestamp",
        observation_identity="observation",
        metric="klines",
        symbol="BTCUSDT",
        field="open_time",
        legacy_millis=NOW_MS,
        canonical_timestamp=NOW + timedelta(milliseconds=1),
    )
    assert record.classification is ParityClassification.CANONICAL_REGRESSION
    assert record.reason_code is ParityReasonCode.TIMESTAMP_MISMATCH


def test_repeated_fixture_execution_produces_identical_json(adapter):
    first = _kline_report(adapter).to_json()
    second = _kline_report(adapter).to_json()
    assert first == second
    projection = json.loads(first)
    assert projection["fixture_identity"] == "final-kline-001"
    assert projection["metric"] == "klines"
    assert projection["migration_gate"] == "parity_acceptable"

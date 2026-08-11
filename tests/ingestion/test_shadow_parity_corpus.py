import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

from backend.domain import EvidenceEnvelope, parse_timestamp
from backend.ingestion.shadow_parity import (
    MigrationGate,
    ParityClassification,
    ParityReasonCode,
)
from backend.ingestion.shadow_parity_corpus import (
    CORPUS_REPORT_SCHEMA_VERSION,
    CORPUS_SCHEMA_VERSION,
    DEFAULT_CORPUS_PATHS,
    CanonicalRegressionGate,
    CanonicalRegressionGateError,
    CorpusFixtureKind,
    CorpusValidationError,
    ShadowParityCorpusRunner,
    load_default_shadow_parity_corpus,
    load_shadow_parity_corpus,
    require_canonical_regression_gate,
    run_default_shadow_parity_corpus,
)


@pytest.fixture(scope="module")
def corpus():
    return load_default_shadow_parity_corpus()


@pytest.fixture(scope="module")
def corpus_report(corpus):
    return ShadowParityCorpusRunner().run(corpus)


def _results(report, kind):
    return tuple(
        result
        for result in report.fixture_results
        if result.fixture_kind is kind
    )


def _record(result, field):
    matches = [
        record
        for record in result.parity_report.records
        if record.field == field
    ]
    assert len(matches) == 1
    return matches[0]


def _case(corpus, fixture_id):
    matches = [case for case in corpus.cases if case.fixture_id == fixture_id]
    assert len(matches) == 1
    return matches[0]


def _payload(path):
    return json.loads(path.read_text(encoding="utf-8"))


def _variant(tmp_path, payload, name="variant.json"):
    path = tmp_path / name
    path.write_text(
        json.dumps(payload, allow_nan=False, indent=2),
        encoding="utf-8",
    )
    return path


def test_loader_import_is_side_effect_free_and_transport_free(tmp_path):
    repository_root = Path(__file__).resolve().parents[2]
    environment = os.environ.copy()
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    environment["PYTHONPATH"] = str(repository_root)
    command = (
        "import sys; "
        "from backend.ingestion.shadow_parity_corpus import "
        "load_default_shadow_parity_corpus; "
        "c=load_default_shadow_parity_corpus(); "
        "blocked=('requests','backend.exchanges.binance.client',"
        "'backend.exchanges.binance.rest'); "
        "print(len(c.cases),any(x in sys.modules for x in blocked))"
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
    assert result.stdout.strip() == "16 False"
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("path_index", "kind", "count"),
    (
        (0, CorpusFixtureKind.FINALIZED_KLINE, 6),
        (1, CorpusFixtureKind.OPEN_KLINE, 4),
        (2, CorpusFixtureKind.TICKER_24HR, 6),
    ),
)
def test_each_valid_corpus_file_loads(path_index, kind, count):
    loaded = load_shadow_parity_corpus((DEFAULT_CORPUS_PATHS[path_index],))
    assert len(loaded.cases) == count
    assert {case.fixture_kind for case in loaded.cases} == {kind}


def test_default_corpus_ordering_is_deterministic(corpus):
    identities = [case.fixture_id for case in corpus.cases]
    assert identities == sorted(identities)
    assert corpus.to_dict() == load_default_shadow_parity_corpus().to_dict()


def test_duplicate_fixture_ids_are_rejected():
    with pytest.raises(CorpusValidationError, match="duplicate"):
        load_shadow_parity_corpus(
            (DEFAULT_CORPUS_PATHS[0], DEFAULT_CORPUS_PATHS[0])
        )


def test_unknown_schema_is_rejected(tmp_path):
    payload = _payload(DEFAULT_CORPUS_PATHS[0])
    payload["schema_version"] = "999"
    with pytest.raises(CorpusValidationError, match="schema"):
        load_shadow_parity_corpus((_variant(tmp_path, payload),))


def test_malformed_json_is_rejected(tmp_path):
    path = tmp_path / "bad.json"
    path.write_text("{broken", encoding="utf-8")
    with pytest.raises(CorpusValidationError, match="UTF-8 JSON"):
        load_shadow_parity_corpus((path,))


def test_missing_case_metadata_is_rejected(tmp_path):
    payload = _payload(DEFAULT_CORPUS_PATHS[0])
    payload["cases"][0].pop("base_asset")
    with pytest.raises(CorpusValidationError, match="missing fields"):
        load_shadow_parity_corpus((_variant(tmp_path, payload),))


def test_unknown_case_metadata_is_rejected(tmp_path):
    payload = _payload(DEFAULT_CORPUS_PATHS[0])
    payload["cases"][0]["unexpected"] = "value"
    with pytest.raises(CorpusValidationError, match="unknown fields"):
        load_shadow_parity_corpus((_variant(tmp_path, payload),))


def test_invalid_metric_is_rejected(tmp_path):
    payload = _payload(DEFAULT_CORPUS_PATHS[0])
    payload["cases"][0]["metric"] = "funding_rate"
    with pytest.raises(CorpusValidationError, match="metric"):
        load_shadow_parity_corpus((_variant(tmp_path, payload),))


@pytest.mark.parametrize(
    "timestamp",
    ("not-a-time", "2026-08-11T12:00:00"),
)
def test_invalid_or_naive_timestamp_is_rejected(tmp_path, timestamp):
    payload = _payload(DEFAULT_CORPUS_PATHS[0])
    payload["cases"][0]["received_at"] = timestamp
    with pytest.raises(CorpusValidationError, match="received_at"):
        load_shadow_parity_corpus((_variant(tmp_path, payload),))


def test_future_received_at_is_rejected(tmp_path):
    payload = _payload(DEFAULT_CORPUS_PATHS[0])
    payload["cases"][0]["received_at"] = "2026-08-11T13:00:00Z"
    with pytest.raises(CorpusValidationError, match="after as_of"):
        load_shadow_parity_corpus((_variant(tmp_path, payload),))


def test_corpus_size_and_categories_meet_minimum(corpus):
    kinds = [case.fixture_kind for case in corpus.cases]
    assert len(corpus.cases) == 16
    assert kinds.count(CorpusFixtureKind.FINALIZED_KLINE) == 6
    assert kinds.count(CorpusFixtureKind.OPEN_KLINE) == 4
    assert kinds.count(CorpusFixtureKind.TICKER_24HR) == 6


def test_corpus_has_multiple_explicit_instruments(corpus):
    symbols = {case.instrument.venue_symbol for case in corpus.cases}
    assert symbols == {
        "BTCUSDT",
        "DOGEUSDT",
        "ETHUSDT",
        "SHIBUSDT",
        "SOLUSDT",
        "XRPUSDT",
    }
    assert all(case.instrument.quote_asset == "USDT" for case in corpus.cases)


def test_price_scales_and_precision_are_materially_diverse(corpus):
    prices = []
    precisions = []
    for case in corpus.cases:
        payload = json.loads(case.raw_payload)
        value = payload[0][1] if case.metric == "klines" else payload["lastPrice"]
        prices.append(float(value))
        precisions.append(len(value.partition(".")[2]))
    assert max(prices) > 50_000
    assert min(prices) < 0.0001
    assert max(precisions) >= 8
    assert len(set(precisions)) >= 4


def test_high_price_small_quantity_and_small_price_large_quantity(corpus):
    btc = _case(corpus, "final-001-btc-high-price")
    shib = _case(corpus, "final-004-shib-small-price-large-quantity")
    assert json.loads(btc.raw_payload)[0][5] == "0.000001"
    assert json.loads(shib.raw_payload)[0][1] == "0.00001230"
    assert json.loads(shib.raw_payload)[0][5] == "500000000000"


def test_zero_and_large_trade_count_boundaries(corpus):
    zero = _case(corpus, "final-005-doge-zero-trades")
    large = _case(corpus, "final-006-sol-offset-boundary")
    assert json.loads(zero.raw_payload)[0][8] == 0
    assert json.loads(large.raw_payload)[0][8] == 987654321


def test_offset_timestamps_canonicalize_without_local_timezone(corpus):
    case = _case(corpus, "final-006-sol-offset-boundary")
    assert case.received_at == datetime(2026, 8, 11, 12, tzinfo=timezone.utc)
    assert case.as_of == case.received_at


def test_every_finalized_fixture_has_zero_canonical_regressions(corpus_report):
    results = _results(corpus_report, CorpusFixtureKind.FINALIZED_KLINE)
    assert len(results) == 6
    assert all(
        result.parity_report.summary.canonical_regression_count == 0
        for result in results
    )
    assert all(result.canonical_is_final is True for result in results)


@pytest.mark.parametrize("field", ("open", "high", "low", "close"))
def test_finalized_ohlc_is_equivalent_or_source_proven_legacy_risk(
    corpus_report,
    field,
):
    allowed = {
        ParityClassification.NUMERICALLY_EQUIVALENT,
        ParityClassification.LEGACY_RISK,
    }
    results = _results(corpus_report, CorpusFixtureKind.FINALIZED_KLINE)
    assert all(_record(result, field).classification in allowed for result in results)


@pytest.mark.parametrize(
    "field",
    (
        "volume",
        "quote_asset_volume",
        "taker_buy_base_volume",
        "taker_buy_quote_volume",
    ),
)
def test_finalized_volume_meaning_is_preserved(corpus_report, field):
    results = _results(corpus_report, CorpusFixtureKind.FINALIZED_KLINE)
    assert all(
        _record(result, field).classification
        is ParityClassification.NUMERICALLY_EQUIVALENT
        for result in results
    )


@pytest.mark.parametrize("field", ("open_time", "close_time", "event_time"))
def test_finalized_timestamp_meaning_is_preserved(corpus_report, field):
    results = _results(corpus_report, CorpusFixtureKind.FINALIZED_KLINE)
    assert all(
        _record(result, field).reason_code
        is ParityReasonCode.UTC_REPRESENTATION_EQUIVALENCE
        for result in results
    )


def test_finalized_completion_and_knowledge_time_are_explicit(
    corpus,
    corpus_report,
):
    results = _results(corpus_report, CorpusFixtureKind.FINALIZED_KLINE)
    for result in results:
        case = _case(corpus, result.fixture_id)
        close_millis = json.loads(case.raw_payload)[0][6]
        close_time = datetime.fromtimestamp(
            close_millis / 1000,
            tz=timezone.utc,
        )
        available = parse_timestamp(
            json.loads(_record(result, "available_at").canonical_representation)
        )
        assert _record(result, "is_final").reason_code is (
            ParityReasonCode.EXPLICIT_COMPLETION_STATE
        )
        assert available >= max(close_time, case.received_at)


def test_every_open_fixture_preserves_explicit_legacy_risk(corpus_report):
    results = _results(corpus_report, CorpusFixtureKind.OPEN_KLINE)
    assert len(results) == 4
    assert all(result.canonical_is_final is False for result in results)
    assert all(
        _record(result, "is_final").classification
        is ParityClassification.LEGACY_RISK
        for result in results
    )
    assert all(
        result.parity_report.summary.canonical_regression_count == 0
        for result in results
    )


def test_open_ohlc_remains_comparable(corpus_report):
    results = _results(corpus_report, CorpusFixtureKind.OPEN_KLINE)
    for result in results:
        for field in ("open", "high", "low", "close", "volume"):
            assert _record(result, field).classification is (
                ParityClassification.NUMERICALLY_EQUIVALENT
            )


def test_open_available_at_is_acquisition_safe(corpus, corpus_report):
    results = _results(corpus_report, CorpusFixtureKind.OPEN_KLINE)
    for result in results:
        case = _case(corpus, result.fixture_id)
        available = parse_timestamp(
            json.loads(_record(result, "available_at").canonical_representation)
        )
        assert available >= case.received_at


def test_ticker_corpus_has_positive_negative_and_zero_change(corpus):
    changes = [
        float(json.loads(case.raw_payload)["priceChange"])
        for case in corpus.cases
        if case.fixture_kind is CorpusFixtureKind.TICKER_24HR
    ]
    assert any(value > 0 for value in changes)
    assert any(value < 0 for value in changes)
    assert any(value == 0 for value in changes)


def test_ticker_percentage_semantics_are_preserved(corpus_report):
    results = _results(corpus_report, CorpusFixtureKind.TICKER_24HR)
    assert all(
        _record(result, "priceChangePercent").classification
        is ParityClassification.NUMERICALLY_EQUIVALENT
        for result in results
    )


def test_ticker_base_and_quote_volume_units_remain_distinct(corpus_report):
    results = _results(corpus_report, CorpusFixtureKind.TICKER_24HR)
    for result in results:
        base = _record(result, "volume.unit").canonical_representation
        quote = _record(result, "quoteVolume.unit").canonical_representation
        assert "base_asset_quantity" in base
        assert "quote_notional" in quote


def test_every_ticker_preserves_rolling_24h_semantics(corpus_report):
    results = _results(corpus_report, CorpusFixtureKind.TICKER_24HR)
    for result in results:
        record = _record(result, "window_semantics")
        assert record.reason_code is ParityReasonCode.ROLLING_TICKER_SEMANTIC_ONLY
        assert "calendar-day" in record.result.notes
        assert "historical candle" in record.result.notes


def test_high_precision_source_loss_is_explicit_legacy_risk(corpus_report):
    result = next(
        item
        for item in corpus_report.fixture_results
        if item.fixture_id == "final-003-xrp-precision-loss"
    )
    close = _record(result, "close")
    assert close.classification is ParityClassification.LEGACY_RISK
    assert close.reason_code is ParityReasonCode.NUMERIC_MISMATCH
    assert close.canonical_representation == '"0.1234567890123456789"'


def test_binary_float_representation_can_remain_numeric_equivalence(
    corpus_report,
):
    result = next(
        item
        for item in corpus_report.fixture_results
        if item.fixture_id == "final-001-btc-high-price"
    )
    volume = _record(result, "volume")
    assert volume.legacy_representation == "1e-06"
    assert volume.classification is ParityClassification.NUMERICALLY_EQUIVALENT


def test_large_notional_and_quantity_cases_are_preserved(corpus, corpus_report):
    case = _case(corpus, "ticker-004-shib-small-price-large-volume")
    payload = json.loads(case.raw_payload)
    result = next(
        item
        for item in corpus_report.fixture_results
        if item.fixture_id == case.fixture_id
    )
    assert payload["volume"] == "5000000000000"
    assert _record(result, "volume").classification is (
        ParityClassification.NUMERICALLY_EQUIVALENT
    )


def test_aggregate_counts_are_exact_and_sum_fixture_reports(corpus_report):
    summary = corpus_report.aggregate_summary
    assert summary.total_fixtures == 16
    assert summary.total_comparisons == 464
    assert summary.exact_parity_count == 16
    assert summary.numeric_equivalence_count == 215
    assert summary.expected_semantic_difference_count == 228
    assert summary.legacy_risk_count == 5
    assert summary.canonical_regression_count == 0
    assert summary.not_comparable_count == 0
    assert summary.total_comparisons == sum(
        result.parity_report.summary.total_comparisons
        for result in corpus_report.fixture_results
    )


def test_per_metric_counts_are_exact(corpus_report):
    per_metric = {
        summary.metric: summary
        for summary in corpus_report.aggregate_summary.per_metric
    }
    assert list(per_metric) == ["klines", "ticker_24hr"]
    assert per_metric["klines"].fixture_count == 10
    assert per_metric["klines"].total_comparisons == 260
    assert per_metric["ticker_24hr"].fixture_count == 6
    assert per_metric["ticker_24hr"].total_comparisons == 204


def test_risk_and_regression_fixture_lists_are_deterministic(corpus_report):
    summary = corpus_report.aggregate_summary
    assert summary.fixtures_with_legacy_risk == (
        "final-003-xrp-precision-loss",
        "open-001-btc-1m",
        "open-002-eth-5m",
        "open-003-xrp-15m",
        "open-004-shib-1h-offset",
    )
    assert summary.fixtures_with_canonical_regression == ()


def test_valid_corpus_gate_passes_while_migration_requires_review(corpus_report):
    assert corpus_report.canonical_regression_gate is CanonicalRegressionGate.PASS
    assert corpus_report.migration_review_state is MigrationGate.REVIEW_REQUIRED
    assert corpus_report.expectation_failures == ()
    assert require_canonical_regression_gate(corpus_report) is corpus_report


def _inject_wrong_close(case, evidence):
    if case.fixture_id != "final-001-btc-high-price":
        return evidence
    payload = evidence.to_dict()
    payload["value"]["close"]["value"] = "60300.41"
    return EvidenceEnvelope.from_dict(payload)


def test_controlled_canonical_mismatch_fails_gate_and_surfaces_fixture(
    corpus,
    corpus_report,
):
    mutated = ShadowParityCorpusRunner().run(
        corpus,
        evidence_transform=_inject_wrong_close,
    )
    assert mutated.canonical_regression_gate is CanonicalRegressionGate.FAIL
    assert mutated.migration_review_state is MigrationGate.BLOCKED
    assert mutated.aggregate_summary.fixtures_with_canonical_regression == (
        "final-001-btc-high-price",
    )
    result = mutated.fixture_results[0]
    assert _record(result, "close").classification is (
        ParityClassification.CANONICAL_REGRESSION
    )
    with pytest.raises(CanonicalRegressionGateError, match="final-001"):
        require_canonical_regression_gate(mutated)
    baseline = {
        item.fixture_id: item.parity_report.to_json()
        for item in corpus_report.fixture_results[1:]
    }
    changed = {
        item.fixture_id: item.parity_report.to_json()
        for item in mutated.fixture_results[1:]
    }
    assert changed == baseline


def test_canonical_mismatch_injection_does_not_mutate_corpus(corpus):
    before = tuple(case.raw_payload for case in corpus.cases)
    ShadowParityCorpusRunner().run(
        corpus,
        evidence_transform=_inject_wrong_close,
    )
    assert tuple(case.raw_payload for case in corpus.cases) == before


def test_legacy_risk_alone_does_not_fail_regression_gate(corpus_report):
    assert corpus_report.aggregate_summary.legacy_risk_count == 5
    assert corpus_report.aggregate_summary.canonical_regression_count == 0
    assert corpus_report.canonical_regression_gate is CanonicalRegressionGate.PASS


def test_repeated_full_corpus_run_is_byte_identical():
    first = run_default_shadow_parity_corpus().to_json()
    second = run_default_shadow_parity_corpus().to_json()
    assert first == second
    projection = json.loads(first)
    assert projection["schema_version"] == CORPUS_REPORT_SCHEMA_VERSION
    assert projection["fixture_count"] == 16


def test_timezone_environment_does_not_change_report(tmp_path):
    repository_root = Path(__file__).resolve().parents[2]
    command = (
        "from backend.ingestion.shadow_parity_corpus import "
        "run_default_shadow_parity_corpus; "
        "import hashlib; "
        "x=run_default_shadow_parity_corpus().to_json().encode(); "
        "print(hashlib.sha256(x).hexdigest())"
    )
    outputs = []
    for zone in ("UTC", "Asia/Dhaka"):
        environment = os.environ.copy()
        environment["PYTHONDONTWRITEBYTECODE"] = "1"
        environment["PYTHONPATH"] = str(repository_root)
        environment["TZ"] = zone
        result = subprocess.run(
            [sys.executable, "-c", command],
            cwd=tmp_path,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 0, result.stderr
        outputs.append(result.stdout.strip())
    assert outputs[0] == outputs[1]
    assert list(tmp_path.iterdir()) == []


def test_module_has_no_wall_clock_random_or_network_dependency():
    source = Path(
        "backend/ingestion/shadow_parity_corpus.py"
    ).read_text(encoding="utf-8")
    assert "datetime.now" not in source
    assert "random" not in source
    assert "requests" not in source
    assert "BinanceClient" not in source
    assert "BinanceREST" not in source


def test_fixtures_are_synthetic_and_contain_no_secret_markers(corpus):
    assert all(case.synthetic is True for case in corpus.cases)
    text = "\n".join(
        path.read_text(encoding="utf-8") for path in DEFAULT_CORPUS_PATHS
    ).casefold()
    for marker in (
        "api_key",
        "apikey",
        "secret_key",
        "authorization",
        "bearer ",
        "password",
        "private endpoint",
    ):
        assert marker not in text


def test_schema_versions_are_explicit(corpus, corpus_report):
    assert CORPUS_SCHEMA_VERSION == "1.0"
    assert corpus.corpus_version == "1.0"
    assert corpus_report.schema_version == "1.0"

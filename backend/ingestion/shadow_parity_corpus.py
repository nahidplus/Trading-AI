"""Offline fixture corpus and canonical-regression gate for shadow parity."""

from __future__ import annotations

import json
from dataclasses import dataclass
from enum import Enum
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from backend.domain import (
    CoverageInput,
    EvidenceEnvelope,
    InstrumentIdentity,
    MarketType,
    SourceHealthState,
    SupportState,
    parse_timestamp,
    serialize_timestamp,
)
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BINANCE_KLINE_SOURCE,
    BINANCE_TICKER_SOURCE,
    BinancePublicRestShadowAdapter,
    StaticBinanceInstrumentResolver,
)
from backend.ingestion.shadow_parity import (
    MigrationGate,
    ParityReport,
    compare_kline_fixture,
    compare_ticker_24hr_fixture,
)


CORPUS_SCHEMA_VERSION = "1.0"
CORPUS_REPORT_SCHEMA_VERSION = "1.0"
_REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CORPUS_PATHS = (
    _REPOSITORY_ROOT
    / "tests/fixtures/binance/shadow_parity/finalized_klines.json",
    _REPOSITORY_ROOT
    / "tests/fixtures/binance/shadow_parity/open_klines.json",
    _REPOSITORY_ROOT
    / "tests/fixtures/binance/shadow_parity/ticker_24hr.json",
)


class CorpusFixtureKind(str, Enum):
    FINALIZED_KLINE = "finalized_kline"
    OPEN_KLINE = "open_kline"
    TICKER_24HR = "ticker_24hr"


class CanonicalRegressionGate(str, Enum):
    PASS = "pass"
    FAIL = "fail"


class CorpusValidationError(ValueError):
    """Raised when a corpus file fails closed validation."""


class CanonicalRegressionGateError(AssertionError):
    """Raised by the CI-ready assertion when canonical regressions exist."""


@dataclass(frozen=True, slots=True)
class CorpusExpectation:
    canonical_regressions: int
    legacy_risk: bool
    is_final: bool | None
    migration_gate: MigrationGate

    def __post_init__(self) -> None:
        if isinstance(self.canonical_regressions, bool) or not isinstance(
            self.canonical_regressions,
            int,
        ):
            raise TypeError("canonical_regressions must be an integer")
        if self.canonical_regressions < 0:
            raise ValueError("canonical_regressions must be non-negative")
        if not isinstance(self.legacy_risk, bool):
            raise TypeError("legacy_risk must be a boolean")
        if self.is_final is not None and not isinstance(self.is_final, bool):
            raise TypeError("is_final must be null or a boolean")
        if not isinstance(self.migration_gate, MigrationGate):
            raise TypeError("migration_gate must be a MigrationGate")

        expected_gate = _migration_gate(
            self.canonical_regressions,
            int(self.legacy_risk),
        )
        if self.migration_gate is not expected_gate:
            raise ValueError("fixture migration_gate contradicts its expectations")

    def to_dict(self) -> dict[str, Any]:
        return {
            "canonical_regressions": self.canonical_regressions,
            "legacy_risk": self.legacy_risk,
            "is_final": self.is_final,
            "migration_gate": self.migration_gate.value,
        }


@dataclass(frozen=True, slots=True)
class ShadowParityCorpusCase:
    fixture_id: str
    fixture_kind: CorpusFixtureKind
    metric: str
    instrument: InstrumentIdentity
    interval: str | None
    raw_payload: bytes
    received_at: datetime
    as_of: datetime
    source_observation_id: str | None
    expectation: CorpusExpectation
    synthetic: bool

    def __post_init__(self) -> None:
        if not isinstance(self.fixture_id, str) or not self.fixture_id.strip():
            raise ValueError("fixture_id must be a non-empty string")
        if not isinstance(self.fixture_kind, CorpusFixtureKind):
            raise TypeError("fixture_kind must be a CorpusFixtureKind")
        if self.metric not in {"klines", "ticker_24hr"}:
            raise ValueError("metric must be klines or ticker_24hr")
        if not isinstance(self.instrument, InstrumentIdentity):
            raise TypeError("instrument must be an InstrumentIdentity")
        if not isinstance(self.raw_payload, bytes):
            raise TypeError("raw_payload must be bytes")
        if not isinstance(self.expectation, CorpusExpectation):
            raise TypeError("expectation must be a CorpusExpectation")
        if self.synthetic is not True:
            raise ValueError("P0-RUNTIME-1D fixtures must be labelled synthetic")

        expected_metric = (
            "ticker_24hr"
            if self.fixture_kind is CorpusFixtureKind.TICKER_24HR
            else "klines"
        )
        if self.metric != expected_metric:
            raise ValueError("fixture kind and metric do not agree")
        if self.fixture_kind is CorpusFixtureKind.TICKER_24HR:
            if self.interval is not None:
                raise ValueError("ticker fixture interval must be null")
            if not isinstance(self.source_observation_id, str) or not (
                self.source_observation_id.strip()
            ):
                raise ValueError(
                    "ticker source_observation_id must be a non-empty string"
                )
            if self.expectation.is_final is not None:
                raise ValueError("ticker expected is_final must be null")
        else:
            if not isinstance(self.interval, str) or not self.interval.strip():
                raise ValueError("kline interval must be a non-empty string")
            if self.source_observation_id is not None:
                raise ValueError("kline source_observation_id must be null")
            expected_final = (
                self.fixture_kind is CorpusFixtureKind.FINALIZED_KLINE
            )
            if self.expectation.is_final is not expected_final:
                raise ValueError("kline expected is_final contradicts fixture kind")

    def to_dict(self) -> dict[str, Any]:
        return {
            "fixture_id": self.fixture_id,
            "fixture_kind": self.fixture_kind.value,
            "metric": self.metric,
            "instrument": self.instrument.to_dict(),
            "interval": self.interval,
            "raw_payload": json.loads(self.raw_payload.decode("utf-8")),
            "received_at": serialize_timestamp(self.received_at),
            "as_of": serialize_timestamp(self.as_of),
            "source_observation_id": self.source_observation_id,
            "expected": self.expectation.to_dict(),
            "synthetic": self.synthetic,
        }


@dataclass(frozen=True, slots=True)
class ShadowParityCorpus:
    corpus_version: str
    cases: tuple[ShadowParityCorpusCase, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.corpus_version, str) or not (
            self.corpus_version.strip()
        ):
            raise ValueError("corpus_version must be a non-empty string")
        if not isinstance(self.cases, tuple) or not self.cases:
            raise ValueError("cases must be a non-empty tuple")
        if any(not isinstance(case, ShadowParityCorpusCase) for case in self.cases):
            raise TypeError("every corpus case must be a ShadowParityCorpusCase")
        ordered = tuple(sorted(self.cases, key=lambda case: case.fixture_id))
        identities = [case.fixture_id for case in ordered]
        if len(identities) != len(set(identities)):
            raise CorpusValidationError("duplicate fixture_id")
        instrument_by_symbol: dict[tuple[str, MarketType], InstrumentIdentity] = {}
        for case in ordered:
            key = (case.instrument.venue_symbol, case.instrument.market_type)
            existing = instrument_by_symbol.get(key)
            if existing is not None and existing != case.instrument:
                raise CorpusValidationError(
                    "one venue symbol has conflicting instrument metadata"
                )
            instrument_by_symbol[key] = case.instrument
        object.__setattr__(self, "cases", ordered)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": CORPUS_SCHEMA_VERSION,
            "corpus_version": self.corpus_version,
            "cases": [case.to_dict() for case in self.cases],
        }


@dataclass(frozen=True, slots=True)
class CorpusFixtureResult:
    fixture_id: str
    fixture_kind: CorpusFixtureKind
    metric: str
    canonical_is_final: bool | None
    parity_report: ParityReport
    expectation_failures: tuple[str, ...]

    def __post_init__(self) -> None:
        if self.fixture_id != self.parity_report.fixture_identity:
            raise ValueError("fixture result identity must match parity report")
        if self.metric != self.parity_report.metric:
            raise ValueError("fixture result metric must match parity report")
        if tuple(sorted(self.expectation_failures)) != self.expectation_failures:
            raise ValueError("expectation_failures must be deterministically sorted")

    def to_dict(self) -> dict[str, Any]:
        return {
            "fixture_id": self.fixture_id,
            "fixture_kind": self.fixture_kind.value,
            "metric": self.metric,
            "canonical_is_final": self.canonical_is_final,
            "parity_report": self.parity_report.to_dict(),
            "expectation_failures": list(self.expectation_failures),
        }


@dataclass(frozen=True, slots=True)
class MetricParitySummary:
    metric: str
    fixture_count: int
    total_comparisons: int
    exact_parity_count: int
    numeric_equivalence_count: int
    expected_semantic_difference_count: int
    legacy_risk_count: int
    canonical_regression_count: int
    not_comparable_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "metric": self.metric,
            "fixture_count": self.fixture_count,
            "total_comparisons": self.total_comparisons,
            "exact_parity_count": self.exact_parity_count,
            "numeric_equivalence_count": self.numeric_equivalence_count,
            "expected_semantic_difference_count": (
                self.expected_semantic_difference_count
            ),
            "legacy_risk_count": self.legacy_risk_count,
            "canonical_regression_count": self.canonical_regression_count,
            "not_comparable_count": self.not_comparable_count,
        }


@dataclass(frozen=True, slots=True)
class CorpusAggregateSummary:
    total_fixtures: int
    finalized_kline_fixtures: int
    open_kline_fixtures: int
    ticker_fixtures: int
    total_comparisons: int
    exact_parity_count: int
    numeric_equivalence_count: int
    expected_semantic_difference_count: int
    legacy_risk_count: int
    canonical_regression_count: int
    not_comparable_count: int
    fixtures_with_legacy_risk: tuple[str, ...]
    fixtures_with_canonical_regression: tuple[str, ...]
    per_metric: tuple[MetricParitySummary, ...]

    @classmethod
    def from_results(
        cls,
        results: tuple[CorpusFixtureResult, ...],
    ) -> CorpusAggregateSummary:
        return cls(
            total_fixtures=len(results),
            finalized_kline_fixtures=_kind_count(
                results,
                CorpusFixtureKind.FINALIZED_KLINE,
            ),
            open_kline_fixtures=_kind_count(
                results,
                CorpusFixtureKind.OPEN_KLINE,
            ),
            ticker_fixtures=_kind_count(
                results,
                CorpusFixtureKind.TICKER_24HR,
            ),
            total_comparisons=_summary_sum(results, "total_comparisons"),
            exact_parity_count=_summary_sum(results, "exact_parity_count"),
            numeric_equivalence_count=_summary_sum(
                results,
                "numeric_equivalence_count",
            ),
            expected_semantic_difference_count=_summary_sum(
                results,
                "expected_semantic_difference_count",
            ),
            legacy_risk_count=_summary_sum(results, "legacy_risk_count"),
            canonical_regression_count=_summary_sum(
                results,
                "canonical_regression_count",
            ),
            not_comparable_count=_summary_sum(results, "not_comparable_count"),
            fixtures_with_legacy_risk=tuple(
                result.fixture_id
                for result in results
                if result.parity_report.summary.has_legacy_risk
            ),
            fixtures_with_canonical_regression=tuple(
                result.fixture_id
                for result in results
                if result.parity_report.summary.has_canonical_regression
            ),
            per_metric=tuple(
                _metric_summary(metric, results)
                for metric in sorted({result.metric for result in results})
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_fixtures": self.total_fixtures,
            "finalized_kline_fixtures": self.finalized_kline_fixtures,
            "open_kline_fixtures": self.open_kline_fixtures,
            "ticker_fixtures": self.ticker_fixtures,
            "total_comparisons": self.total_comparisons,
            "exact_parity_count": self.exact_parity_count,
            "numeric_equivalence_count": self.numeric_equivalence_count,
            "expected_semantic_difference_count": (
                self.expected_semantic_difference_count
            ),
            "legacy_risk_count": self.legacy_risk_count,
            "canonical_regression_count": self.canonical_regression_count,
            "not_comparable_count": self.not_comparable_count,
            "fixtures_with_legacy_risk": list(self.fixtures_with_legacy_risk),
            "fixtures_with_canonical_regression": list(
                self.fixtures_with_canonical_regression
            ),
            "per_metric": [summary.to_dict() for summary in self.per_metric],
        }


@dataclass(frozen=True, slots=True)
class ShadowParityCorpusReport:
    corpus_version: str
    fixture_results: tuple[CorpusFixtureResult, ...]
    aggregate_summary: CorpusAggregateSummary
    schema_version: str = CORPUS_REPORT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if self.schema_version != CORPUS_REPORT_SCHEMA_VERSION:
            raise ValueError("unsupported corpus report schema version")
        ordered = tuple(
            sorted(self.fixture_results, key=lambda result: result.fixture_id)
        )
        if ordered != self.fixture_results:
            raise ValueError("fixture_results must be deterministically sorted")
        if self.aggregate_summary != CorpusAggregateSummary.from_results(ordered):
            raise ValueError("aggregate_summary does not match fixture results")

    @property
    def canonical_regression_gate(self) -> CanonicalRegressionGate:
        if self.aggregate_summary.canonical_regression_count:
            return CanonicalRegressionGate.FAIL
        return CanonicalRegressionGate.PASS

    @property
    def migration_review_state(self) -> MigrationGate:
        return _migration_gate(
            self.aggregate_summary.canonical_regression_count,
            self.aggregate_summary.legacy_risk_count,
        )

    @property
    def expectation_failures(self) -> tuple[str, ...]:
        return tuple(
            f"{result.fixture_id}:{failure}"
            for result in self.fixture_results
            for failure in result.expectation_failures
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "corpus_version": self.corpus_version,
            "fixture_count": len(self.fixture_results),
            "fixture_reports": [
                result.to_dict() for result in self.fixture_results
            ],
            "aggregate_summary": self.aggregate_summary.to_dict(),
            "canonical_regression_gate": self.canonical_regression_gate.value,
            "migration_review_state": self.migration_review_state.value,
            "expectation_failures": list(self.expectation_failures),
        }

    def to_json(self) -> str:
        return json.dumps(
            self.to_dict(),
            allow_nan=False,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )


EvidenceTransform = Callable[
    [ShadowParityCorpusCase, EvidenceEnvelope],
    EvidenceEnvelope,
]


class ShadowParityCorpusRunner:
    """Run local cases through the existing adapter and parity harness."""

    def run(
        self,
        corpus: ShadowParityCorpus,
        *,
        evidence_transform: EvidenceTransform | None = None,
    ) -> ShadowParityCorpusReport:
        if not isinstance(corpus, ShadowParityCorpus):
            raise TypeError("corpus must be a ShadowParityCorpus")
        adapter = BinancePublicRestShadowAdapter(
            StaticBinanceInstrumentResolver(_corpus_instruments(corpus))
        )
        results = tuple(
            self._run_case(adapter, case, evidence_transform)
            for case in corpus.cases
        )
        return ShadowParityCorpusReport(
            corpus_version=corpus.corpus_version,
            fixture_results=results,
            aggregate_summary=CorpusAggregateSummary.from_results(results),
        )

    def _run_case(
        self,
        adapter: BinancePublicRestShadowAdapter,
        case: ShadowParityCorpusCase,
        evidence_transform: EvidenceTransform | None,
    ) -> CorpusFixtureResult:
        if case.metric == "klines":
            prepared = adapter.prepare_kline(
                case.raw_payload,
                symbol=case.instrument.venue_symbol,
                interval=case.interval,
                received_at=case.received_at,
                as_of=case.as_of,
                coverage_inputs=_coverage(BINANCE_KLINE_SOURCE),
            )
        else:
            prepared = adapter.prepare_ticker_24hr(
                case.raw_payload,
                received_at=case.received_at,
                source_observation_id=case.source_observation_id,
                coverage_inputs=_coverage(BINANCE_TICKER_SOURCE),
            )
        evidence = prepared.normalizer.normalize(prepared.observation).evidence
        if evidence_transform is not None:
            evidence = evidence_transform(case, evidence)
            if not isinstance(evidence, EvidenceEnvelope):
                raise TypeError("evidence_transform must return EvidenceEnvelope")

        if case.metric == "klines":
            parity_report = compare_kline_fixture(
                fixture_identity=case.fixture_id,
                observation_identity=prepared.observation.raw_record_id,
                symbol=case.instrument.venue_symbol,
                raw_payload=case.raw_payload,
                canonical_evidence=evidence,
            )
            canonical_is_final = evidence.value.get("is_final")
        else:
            parity_report = compare_ticker_24hr_fixture(
                fixture_identity=case.fixture_id,
                observation_identity=prepared.observation.raw_record_id,
                raw_payload=case.raw_payload,
                canonical_evidence=evidence,
            )
            canonical_is_final = None
        failures = _expectation_failures(
            case.expectation,
            canonical_is_final,
            parity_report,
        )
        return CorpusFixtureResult(
            fixture_id=case.fixture_id,
            fixture_kind=case.fixture_kind,
            metric=case.metric,
            canonical_is_final=canonical_is_final,
            parity_report=parity_report,
            expectation_failures=failures,
        )


def load_default_shadow_parity_corpus() -> ShadowParityCorpus:
    return load_shadow_parity_corpus(DEFAULT_CORPUS_PATHS)


def run_default_shadow_parity_corpus() -> ShadowParityCorpusReport:
    return ShadowParityCorpusRunner().run(load_default_shadow_parity_corpus())


def require_canonical_regression_gate(
    report: ShadowParityCorpusReport,
) -> ShadowParityCorpusReport:
    if not isinstance(report, ShadowParityCorpusReport):
        raise TypeError("report must be a ShadowParityCorpusReport")
    if report.canonical_regression_gate is CanonicalRegressionGate.FAIL:
        fixtures = ", ".join(
            report.aggregate_summary.fixtures_with_canonical_regression
        )
        raise CanonicalRegressionGateError(
            "canonical regression gate failed: " + fixtures
        )
    return report


def load_shadow_parity_corpus(
    paths: tuple[Path, ...],
) -> ShadowParityCorpus:
    if not isinstance(paths, tuple) or not paths:
        raise TypeError("paths must be a non-empty Path tuple")
    cases: list[ShadowParityCorpusCase] = []
    corpus_version: str | None = None
    for path in paths:
        if not isinstance(path, Path):
            raise TypeError("every corpus path must be a pathlib.Path")
        payload = _load_json(path)
        _require_fields(payload, _FILE_FIELDS, f"corpus file {path.name}")
        if payload["schema_version"] != CORPUS_SCHEMA_VERSION:
            raise CorpusValidationError("unsupported corpus schema version")
        current_version = _non_empty_text(
            payload["corpus_version"],
            "corpus_version",
        )
        if corpus_version is None:
            corpus_version = current_version
        elif corpus_version != current_version:
            raise CorpusValidationError("corpus files use different versions")
        try:
            fixture_kind = CorpusFixtureKind(payload["fixture_kind"])
        except (TypeError, ValueError) as error:
            raise CorpusValidationError("invalid fixture_kind") from error
        file_cases = payload["cases"]
        if not isinstance(file_cases, list) or not file_cases:
            raise CorpusValidationError("cases must be a non-empty list")
        cases.extend(_parse_case(item, fixture_kind) for item in file_cases)
    return ShadowParityCorpus(corpus_version, tuple(cases))


_FILE_FIELDS = frozenset(
    {"schema_version", "corpus_version", "fixture_kind", "cases"}
)
_CASE_FIELDS = frozenset(
    {
        "fixture_id",
        "synthetic",
        "metric",
        "venue_symbol",
        "market_type",
        "base_asset",
        "quote_asset",
        "interval",
        "raw_payload",
        "received_at",
        "as_of",
        "source_observation_id",
        "expected",
    }
)
_EXPECTATION_FIELDS = frozenset(
    {"canonical_regressions", "legacy_risk", "is_final", "migration_gate"}
)


def _load_json(path: Path) -> Mapping[str, Any]:
    try:
        text = path.read_text(encoding="utf-8")
        payload = json.loads(
            text,
            parse_constant=lambda value: _invalid_constant(value),
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise CorpusValidationError(
            f"corpus file is not valid UTF-8 JSON: {path.name}"
        ) from error
    if not isinstance(payload, Mapping):
        raise CorpusValidationError("corpus file root must be an object")
    return payload


def _parse_case(
    payload: Any,
    fixture_kind: CorpusFixtureKind,
) -> ShadowParityCorpusCase:
    _require_fields(payload, _CASE_FIELDS, "fixture case")
    fixture_id = _non_empty_text(payload["fixture_id"], "fixture_id")
    metric = _non_empty_text(payload["metric"], "metric")
    if metric not in {"klines", "ticker_24hr"}:
        raise CorpusValidationError("invalid metric")
    try:
        market_type = MarketType(payload["market_type"])
    except (TypeError, ValueError) as error:
        raise CorpusValidationError("invalid market_type") from error
    if market_type is not MarketType.PERPETUAL:
        raise CorpusValidationError("Binance corpus supports perpetual only")
    instrument = InstrumentIdentity(
        "binance",
        market_type,
        payload["base_asset"],
        payload["quote_asset"],
        payload["venue_symbol"],
    )
    received_at = _required_timestamp(payload["received_at"], "received_at")
    as_of = _required_timestamp(payload["as_of"], "as_of")
    if received_at > as_of:
        raise CorpusValidationError("received_at must not be after as_of")
    try:
        raw_payload = json.dumps(
            payload["raw_payload"],
            allow_nan=False,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
    except (TypeError, ValueError) as error:
        raise CorpusValidationError("raw_payload must be strict JSON") from error
    expectation = _parse_expectation(payload["expected"])
    return ShadowParityCorpusCase(
        fixture_id=fixture_id,
        fixture_kind=fixture_kind,
        metric=metric,
        instrument=instrument,
        interval=payload["interval"],
        raw_payload=raw_payload,
        received_at=received_at,
        as_of=as_of,
        source_observation_id=payload["source_observation_id"],
        expectation=expectation,
        synthetic=payload["synthetic"],
    )


def _parse_expectation(payload: Any) -> CorpusExpectation:
    _require_fields(payload, _EXPECTATION_FIELDS, "fixture expectation")
    try:
        gate = MigrationGate(payload["migration_gate"])
    except (TypeError, ValueError) as error:
        raise CorpusValidationError("invalid expected migration_gate") from error
    return CorpusExpectation(
        canonical_regressions=payload["canonical_regressions"],
        legacy_risk=payload["legacy_risk"],
        is_final=payload["is_final"],
        migration_gate=gate,
    )


def _require_fields(
    payload: Any,
    expected: frozenset[str],
    label: str,
) -> None:
    if not isinstance(payload, Mapping):
        raise CorpusValidationError(f"{label} must be an object")
    actual = set(payload)
    missing = expected - actual
    unknown = actual - expected
    if missing:
        raise CorpusValidationError(
            f"{label} is missing fields: " + ", ".join(sorted(missing))
        )
    if unknown:
        raise CorpusValidationError(
            f"{label} has unknown fields: " + ", ".join(sorted(unknown))
        )


def _required_timestamp(value: Any, field_name: str) -> datetime:
    try:
        parsed = parse_timestamp(value, field_name)
    except (TypeError, ValueError) as error:
        raise CorpusValidationError(f"invalid {field_name}") from error
    if parsed is None:
        raise CorpusValidationError(f"{field_name} must not be null")
    return parsed


def _non_empty_text(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise CorpusValidationError(f"{field_name} must be a non-empty string")
    return value.strip()


def _invalid_constant(value: str) -> None:
    raise CorpusValidationError(f"invalid numeric token: {value}")


def _corpus_instruments(
    corpus: ShadowParityCorpus,
) -> tuple[InstrumentIdentity, ...]:
    unique = {case.instrument.canonical_id: case.instrument for case in corpus.cases}
    return tuple(unique[key] for key in sorted(unique))


def _coverage(source: str) -> tuple[CoverageInput, ...]:
    return (
        CoverageInput(
            source=source,
            support_state=SupportState.SUPPORTED,
            health=SourceHealthState.HEALTHY,
            observed=True,
        ),
    )


def _expectation_failures(
    expectation: CorpusExpectation,
    canonical_is_final: bool | None,
    report: ParityReport,
) -> tuple[str, ...]:
    failures = []
    if (
        report.summary.canonical_regression_count
        != expectation.canonical_regressions
    ):
        failures.append("canonical_regressions")
    if report.summary.has_legacy_risk is not expectation.legacy_risk:
        failures.append("legacy_risk")
    if canonical_is_final is not expectation.is_final:
        failures.append("is_final")
    if report.migration_gate is not expectation.migration_gate:
        failures.append("migration_gate")
    return tuple(sorted(failures))


def _kind_count(
    results: Iterable[CorpusFixtureResult],
    kind: CorpusFixtureKind,
) -> int:
    return sum(result.fixture_kind is kind for result in results)


def _summary_sum(
    results: Iterable[CorpusFixtureResult],
    attribute: str,
) -> int:
    return sum(
        getattr(result.parity_report.summary, attribute) for result in results
    )


def _metric_summary(
    metric: str,
    results: tuple[CorpusFixtureResult, ...],
) -> MetricParitySummary:
    selected = tuple(result for result in results if result.metric == metric)
    return MetricParitySummary(
        metric=metric,
        fixture_count=len(selected),
        total_comparisons=_summary_sum(selected, "total_comparisons"),
        exact_parity_count=_summary_sum(selected, "exact_parity_count"),
        numeric_equivalence_count=_summary_sum(
            selected,
            "numeric_equivalence_count",
        ),
        expected_semantic_difference_count=_summary_sum(
            selected,
            "expected_semantic_difference_count",
        ),
        legacy_risk_count=_summary_sum(selected, "legacy_risk_count"),
        canonical_regression_count=_summary_sum(
            selected,
            "canonical_regression_count",
        ),
        not_comparable_count=_summary_sum(selected, "not_comparable_count"),
    )


def _migration_gate(
    canonical_regression_count: int,
    legacy_risk_count: int,
) -> MigrationGate:
    if canonical_regression_count:
        return MigrationGate.BLOCKED
    if legacy_risk_count:
        return MigrationGate.REVIEW_REQUIRED
    return MigrationGate.PARITY_ACCEPTABLE

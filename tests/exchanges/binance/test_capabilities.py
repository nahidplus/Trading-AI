import os
import subprocess
import sys
from pathlib import Path

from backend.domain import (
    AccessCostClass,
    AcquisitionMethod,
    AuthenticationRequirement,
    CapabilityIdentity,
    HistoryAvailability,
    MarketType,
    SupportState,
)
from backend.exchanges.binance.capabilities import (
    BINANCE_REST_CAPABILITY_VERSION,
    build_binance_rest_capability_registry,
)


def capability_identity(metric, market_type=MarketType.PERPETUAL):
    return CapabilityIdentity(
        venue="binance",
        market_type=market_type,
        metric=metric,
    )


def test_binance_ticker_24hr_declaration_matches_repository_surface():
    registry = build_binance_rest_capability_registry()
    capability = registry.resolve(capability_identity("ticker_24hr"))

    assert capability.support_state is SupportState.SUPPORTED
    assert capability.methods == (AcquisitionMethod.REST,)
    assert capability.retention.availability is HistoryAvailability.REALTIME_ONLY
    assert capability.authentication is AuthenticationRequirement.PUBLIC
    assert capability.access_cost is AccessCostClass.FREE
    assert "rolling-24-hour" in capability.limitations[0]


def test_binance_kline_declaration_matches_repository_surface():
    registry = build_binance_rest_capability_registry()
    capability = registry.resolve(capability_identity("klines"))

    assert capability.support_state is SupportState.SUPPORTED
    assert capability.methods == (AcquisitionMethod.REST,)
    assert (
        capability.retention.availability
        is HistoryAvailability.HISTORICAL_REPLAY
    )
    assert capability.retention.lookback_seconds is None
    assert any("not audited" in item for item in capability.limitations)


def test_binance_funding_declaration_matches_onboarded_rest_surface():
    registry = build_binance_rest_capability_registry()
    capability = registry.resolve(capability_identity("funding_rate"))

    assert capability.support_state is SupportState.SUPPORTED
    assert capability.methods == (AcquisitionMethod.REST,)
    assert capability.retention.availability is HistoryAvailability.HISTORICAL_REPLAY
    assert capability.authentication is AuthenticationRequirement.PUBLIC
    assert capability.access_cost is AccessCostClass.FREE
    assert any("BTCUSDT" in item and "8h" in item for item in capability.limitations)


def test_unimplemented_binance_features_are_not_falsely_supported():
    registry = build_binance_rest_capability_registry()
    identities = (
        capability_identity("open_interest"),
        capability_identity("liquidations"),
        capability_identity("order_book"),
        capability_identity("websocket_market_data"),
        capability_identity("options", MarketType.OPTION),
    )

    for item in identities:
        capability = registry.resolve(item)
        assert capability.support_state is SupportState.UNSUPPORTED
        assert not capability.is_supported
        assert capability.methods == ()


def test_undeclared_binance_feature_resolves_to_unknown():
    registry = build_binance_rest_capability_registry()

    capability = registry.resolve(capability_identity("taker_volume"))

    assert capability.support_state is SupportState.UNKNOWN
    assert not capability.is_supported


def test_static_binance_registry_and_startup_report_are_deterministic():
    first = build_binance_rest_capability_registry()
    second = build_binance_rest_capability_registry()

    assert first.version == BINANCE_REST_CAPABILITY_VERSION
    assert first == second
    assert first.to_json() == second.to_json()
    assert first.startup_report() == second.startup_report()
    assert [record.identity.canonical_id for record in first] == sorted(
        record.identity.canonical_id for record in first
    )
    assert [row["metric"] for row in first.startup_report()] == [
        record.identity.metric for record in first
    ]


def test_import_is_cwd_independent_and_side_effect_free(tmp_path):
    repository_root = Path(__file__).resolve().parents[3]
    environment = os.environ.copy()
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    environment["PYTHONPATH"] = str(repository_root)

    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import backend.domain.capability; "
                "import backend.exchanges.binance.capabilities"
            ),
        ],
        cwd=tmp_path,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stderr
    assert list(tmp_path.iterdir()) == []

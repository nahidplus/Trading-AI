# ADR-001: Canonical Contract Placement and Compatibility Boundary

- Status: Approved for WP-01 / Sprint S2
- Date: 2026-08-11
- Scope: Placement and dependency rules only; no Phase-0 contract implementation

## Context

WP-00 found a working scanner whose active imports use the `backend` package, alongside legacy modules and tests that still use top-level `core`, `data`, `database`, or `config` imports. It also found two configuration locations: active operational configuration under `backend.config` and a separate `backend.core.config` application-config object. Sprint S2 fixes ownership and import direction before Sprint S3 introduces the first Phase-0 domain contract.

This decision does not move modules, change runtime wiring, or make an existing consumer use a new contract.

## Decisions

### Canonical ownership

- Phase-0 domain contracts live only in `backend.domain`. These modules own transport-neutral domain types, enums, schema-version constants, validation, and serialization rules. They must not import exchange clients, scanner/feature logic, presentation code, databases, or runtime caches.
- Application and operational configuration lives only in `backend.config`. Paths, watchlists, timeframe rules, environment-backed settings, and future application settings belong there.
- `backend.core.config` is legacy and must not receive new configuration. A later approved migration may replace its consumers with `backend.config`; S2 and S3 must not delete it or change its behavior.
- All repository imports use the repository-qualified `backend.*` form. New top-level imports such as `from core...`, `from data...`, `from database...`, or `from config...` are prohibited.

### Consumers and compatibility boundary

Active compatibility consumers are the current scanner/daily path and the modules they directly rely on, including:

- `backend.main`
- `backend.scanner.realtime_scanner`
- `backend.scanner.pair_processor`
- `backend.daily.daily_cross_engine`
- `backend.data.processor`
- `backend.exchanges.binance.*`
- `backend.indicators.*`, `backend.behaviour.*`, and `backend.strategies.*` reached by those paths
- `backend.database.crossover_journal` and `backend.database.daily_cross_journal`
- `backend.market_data.*` and `backend.cache.file_cache`

These consumers keep their current inputs and outputs. When later work connects them to Phase-0 records, translation must occur in an explicit compatibility adapter outside `backend.domain`; domain contracts must not absorb DataFrame columns, scanner result dictionaries, terminal formatting, or SQLite row shapes merely to preserve legacy callers.

Legacy modules are code paths with stale package or data contracts, notably `backend.core.trade_engine`, `backend.core.multi_timeframe`, `backend.backtest.*`, `backend.risk.*`, `backend.ai.*`, and script-style tests using top-level `core`, `data`, `database`, or `config` imports. They may continue to exist, but they are not authorities for new Phase-0 types or configuration and must not be silently wired into an active live path.

### Allowed dependency direction

The allowed data and import direction is:

`exchange/source payload -> backend.domain contracts and normalization -> feature/scanner compatibility adapter -> existing feature/scanner consumer`

Additional boundary rules:

- Exchange/source adapters may depend on `backend.domain`; `backend.domain` never depends on an exchange/source adapter.
- Compatibility adapters may depend on domain contracts and the existing consumer-facing shapes; the domain package never imports a compatibility adapter.
- Presentation (`backend.formatter`, scanner display/summary, dashboard, alerts) consumes application results and may not become a domain-contract owner or feed display-only fields back into canonical records.
- Durable storage implementations consume canonical records through storage interfaces. Domain contracts do not import SQLite or another database implementation.
- Runtime caches may hold canonical records but do not define durable truth, lineage, retention, or schema ownership.

### Storage and runtime state

- Durable storage interfaces and repository abstractions will live under `backend.storage`; concrete database implementations may remain under or delegate to `backend.database` during an explicitly approved migration.
- Runtime-state and cache interfaces live under `backend.cache`; concrete cache implementations, including the existing `FileCache` and any future Redis implementation, remain behind that boundary.
- `backend.storage` and `backend.cache` are separate ownership domains. Redis/cache state is not a durable repository, and SQLite/database state is not a runtime cache.
- Sprint S2 creates neither interface. Sprint S7 owns durable storage interfaces; Sprint S8 owns Redis key/TTL and runtime-cache interfaces.

## Approved Sprint S3 file list

S3 is limited to the following proposed files:

- `backend/domain/__init__.py`
- `backend/domain/evidence.py` — canonical Evidence Envelope, evidence-status enum, and schema-version constant
- `tests/domain/test_evidence.py` — isolated serialization and validation tests, including missing, unsupported, and stale round trips

No adapter, exchange, scanner, storage, cache, database, configuration, or dependency file is approved for S3 by this ADR. Any additional file requires review before implementation.

## Migration guardrails

S2 and S3 must not behaviorally modify:

- `backend/main.py`
- `backend/scanner/realtime_scanner.py`
- `backend/scanner/pair_processor.py`
- `backend/data/processor.py`
- `backend/exchanges/binance/`
- `backend/indicators/`, `backend/behaviour/`, `backend/strategies/`, and `backend/scoring/`
- `backend/daily/`
- `backend/database/`, any `trades.db`, or `.db-backup/`
- `backend/cache/file_cache.py` and `backend/market_data/`
- `backend/config/` and `backend/core/config.py`
- legacy `backend/core/`, `backend/backtest/`, `backend/risk/`, and `backend/ai/` runtime behavior
- `requirements.txt`, existing DOCX files, and live execution scripts

S3 tests must be deterministic and isolated: no Binance/network calls, no production SQLite access, no cache-directory writes, and no import of script-style live tests. Compatibility wiring, import cleanup, configuration migration, database reconciliation, and Evidence Envelope adoption are separate reviewed work.

## Consequences

This placement establishes one authority for new domain contracts and one for configuration while preserving the current scanner. It also makes future migration explicit: source adapters normalize into domain records, compatibility adapters protect existing consumers, durable repositories remain distinct from runtime cache state, and legacy import drift cannot define new architecture.

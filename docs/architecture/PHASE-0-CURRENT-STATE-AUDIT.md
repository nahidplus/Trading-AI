# Phase 0 / 0A / 0B Current-State Audit

- Audit date: 2026-08-12
- Repository: `C:\Users\nahid\projects\Trading-AI`
- Branch: `main`
- Authority: Master Blueprint v1.3.1 and Implementation Work Plan v1.0
- Result: every mandatory Phase-0 (0.1–0.8) acceptance gate now has implemented
  and deterministic offline-tested behavior at the contract/unit level. Final
  production freeze is still not declared because broader live collector
  wiring, the real-Redis infrastructure gate, venue-specific onboarding, and
  production threshold calibration remain explicitly open.

This document is the living current-state status record. The
`PHASE-0-CHECKPOINT-S10.md` file remains the historical record of Sprint S10
and is superseded by this audit for current status purposes.

## 1. Verification evidence

- Safe deterministic tests: `515 passed, 3 skipped` on 2026-08-12.
- The skips are the opt-in real Redis test (no disposable server) and the
  opt-in Binance kline and funding live-shadow tests. Both Binance tests
  separately executed and passed against bounded public REST responses.
- AST parse validation across Phase-0 Python source/tests: pass; authoritative
  Markdown documents were present and readable.
- `git diff --check`: pass.
- `backend.domain` has no exchange, scanner, cache, storage, database, Redis,
  requests or SQLite dependency.
- The controlled live proofs used only public Binance `klines` and funding
  history; no scanner execution, production SQLite write or destructive
  cache/database command was used.
- No commit or push was performed.

Protected artifact hashes remain equal to the S10 checkpoint:

| Artifact | SHA-256 |
| --- | --- |
| `trades.db` | `D5D72FD6834DC84E8FA881894D2C040363A13A516CCF460454F920A9F7828B3A` |
| `backend/scanner/realtime_scanner.py` | `B84B8C5A2A031BE818F7308C45459CF938DE5F72357DDCE84921C70B354FD0CC` |
| `backend/scanner/pair_processor.py` | `233494B2DB2AC2E3F2B0E85A667A848B999004AF47F968EDDAB57D9A64A67931` |
| `backend/data/processor.py` | `5DFCE7192794C52ACF54B0584B3E5F6CBDE7FB85045EF0DC45ED49C3693BAF7B` |
| `backend/cache/file_cache.py` | `45444C465165DE37302D6AC4B2B79961E093A04D92C2A6B20D71E6AA486B7BA1` |

## 2. Phase 0 requirement audit

| Contract | Evidence | Audit status |
| --- | --- | --- |
| 0.1 Evidence Envelope | Typed v1.0 envelope, status model and deterministic serialization; missing/unsupported/stale round-trips tested. | Complete. Controlled Binance kline and funding REST paths now emit it live through the shadow pipeline; broader live transport wiring remains. |
| 0.2 Capability Registry | Registry plus conservative Binance REST declarations/startup projection; unsupported/unknown never becomes observed via coverage validation. | Complete. Binance funding is supported only for the explicitly onboarded REST/interval semantics; Core-7/source audits remain. |
| 0.3 Instrument & Unit | Canonical identity, quantity/unit and notional conversions with fixtures; funding native rate + interval normalized to 1h/8h/annualized. | Complete at contract level. Live BTCUSDT funding normalization passed using an explicit Binance 8h metadata declaration. |
| 0.4 Temporal Integrity | UTC/as-of primitives plus future-knowledge, skew, ingestion-lag and late/out-of-order policy; leakage-prevention replay tests pass. | Complete. Finalized/open behavior passed against live Binance klines; broader collector integration remains. |
| 0.5 Book Integrity | Sequence tracker and Binance snapshot/delta field adapter; forced sequence-gap test proves reset/recovery, not silent continuation. | Complete. Live order-book collector not wired. |
| 0.6 Data Quality Gate | Schema/status/freshness/quality/coverage gate, source health, anomaly and capability-aware coverage; critical failure yields SUPPRESS/NO_TRADE-compatible state. | Complete. Production thresholds and runtime suppression remain. |
| 0.7 Durable Lineage & Retention | SQLite raw/normalized/lineage/universe/instrument-history/compaction-manifest persistence; point-in-time as-of reads; immutable replay/conflict semantics; signal traced backward to raw through the SQLite store. | Complete for the current Phase-0 contract. |
| 0.8 Observability | Per source/metric freshness, lag, errors, gaps, quarantine, coverage and outage assessment; synthetic outage recorded in telemetry and propagates to downstream suppression. | Complete at contract level. Metrics backend/runtime emission remains. |

Work Plan 0.3's final partial component, funding native-interval
normalization, is closed by `backend.domain.funding`: an explicit native rate
and native interval normalize deterministically to `1h`, `8h` and
`annualized` horizons on an explicit 365-day convention. Decimal arithmetic
is exact for terminating results and uses a fixed 50-significant-digit,
half-even policy for non-terminating ratios; interval and derived-value
contradictions are rejected. Venue-specific native interval facts remain
onboarding inputs and are not guessed.

## 3. Phase 0A runtime-state audit

| Requirement | Evidence | Audit status |
| --- | --- | --- |
| Key namespace and families | Versioned keys for universe, buffer, health, normalized/features, regime and signal state. | Complete. |
| TTL/stale/invalidation | Explicit per-family policy; stale is not usable as current; expired is unavailable. | Complete at contract/unit level. |
| Ownership/recovery | Writer/readers/invalidation/recovery source explicit. | Complete at contract level. |
| Concrete Redis adapter | `redis-py` adapter, TTL-preserving JSON, corruption eviction, namespace clear and durable rebuilder. | Complete at unit level. |
| Flush/reconnect/rebuild | Fake-client flush/new-store/durable rebuild passes; opt-in real Redis test exists. | Simulated complete; real disposable-server test skipped. |
| Historical authority | Redis adapter accepts a durable projection source; normalized evidence rebuilds transient state from the SQLite durable store. | Boundary complete. |

The real Redis server restart/reconnect/clear/rebuild validation remains an
open infrastructure gate. Local audit found no Redis server/CLI, Docker,
Podman or installed WSL distribution. It remains the only unexecuted
acceptance gate; the separately opt-in Binance live test passed when enabled.

## 4. Phase 0B requirement audit

| Contract | Evidence | Audit status |
| --- | --- | --- |
| 0B.1 Resource envelope | Top-50 active, ranks 51–75 buffer, Top-100 capacity and required WS/CPU/memory/network/storage/replay measurements. | Contract complete. |
| 0B.2 Venue degraded mode | NORMAL/DEGRADED/SUPPRESS_CROSS_VENUE/NO_TRADE using eligible notional/reference health and recovery hysteresis. | Contract complete; runtime wiring/threshold calibration remain. |
| 0B.3 Event audit | Append-only event identity/source/times/assets/scope/severity/confidence/action/correction/retraction record. | Contract complete. |
| 0B.4 Event taxonomy | Tier 0–3 taxonomy; Tier 2/3 cannot alone trigger critical freeze. | Contract complete. |
| 0B.5 Model promotion | Mandatory calibration/OOS net-EV/latency/stability/interpretability/cost/rollback checks plus explicit approval. | Contract complete; model workflow not implemented. |
| 0B.6 Regime coverage | Nine mandatory regimes with configurable sample and OOS-window floors. | Contract complete; evidence collection not implemented. |

## 5. Phase-0 closure position

The mandatory Phase-0 acceptance gates are satisfied at the contract/unit
level with deterministic offline tests. Contract completion is not production
completion; the following evidence is still required before a final Phase-0
freeze claim:

1. A disposable real Redis environment proving reconnect plus namespace clear
   and deterministic durable rebuild (blocked on local infrastructure; the
   opt-in test remains skipped).
2. Broader live collectors/adapters emitting canonical evidence, book
   telemetry and quality/observability state without crossing the scanner
   boundary. Bounded Binance REST kline and funding paths now pass raw-first
   live ingestion with canonical temporal, quality and lineage behavior.
3. Source-specific capability, unit, funding/OI/book and retention semantics
   beyond the current conservative Binance proof (onboarding decisions).
4. Production threshold calibration, outage simulations and live-vs-replay
   parity.

None of these require weakening an approved contract. They are infrastructure,
wiring, onboarding, or measurement work.

## 6. Next independent work

The highest-value next work depends on environment approval:

1. **Real-Redis gate** — run the opt-in disposable-Redis integration when a
   server URL becomes available; completes 0A acceptance and the final
   skipped test.
2. **Shadow orchestration already provides the durable raw-first path** —
   the Binance shadow adapter, shadow pipeline and SQLite store are
   regression-tested end-to-end (ticker + finalized/open klines), including
   durable rebuild after runtime clear and immutable conflict semantics.
   The controlled live kline proof additionally persisted exact Binance
   response bytes before normalization and verified finalized/open semantics,
   quality, lineage and store reopen without scanner cutover.
   The funding proof likewise preserved two exact history rows, applied the
   explicit BTCUSDT 8h fundingInfo declaration through `FundingRateSet`, and
   verified normalized horizons, temporal/quality state, lineage and reopen.
3. **Phase 1 Universe Selection Service** can begin once the real-Redis gate
   and live collector wiring are approved; universe/instrument-history and
   compaction persistence contracts are already implemented under
   `backend.storage`.

Real Redis integration remains queued and must be run when a disposable
server URL becomes available. No final Phase-0/0A/0B completion claim should
be made until the real Redis gate and live wiring are verified.

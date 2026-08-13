> **Authoritative-reference note**
>
> - This Markdown file is the development-readable representation of the corresponding authoritative DOCX version: `Trading-AI_Implementation_Work_Plan_v1.0.docx` (Version 1.0).
> - Semantic changes must not be made independently in only one representation.
> - Architecture changes require deliberate versioning and review.

# **TRADING-AI**

# **IMPLEMENTATION WORK PLAN**

*Master Blueprint v1.3.1 → Executable Development Plan v1.0*

11 August 2026  |  Signal-provider architecture  |  Phase 0 → A → B → D1 → C → D2 → Validation

## 1. Work-plan purpose

এই Work Plan Master Blueprint v1.3.1-এর accepted architecture-কে implementation tasks, dependencies, deliverables, tests এবং promotion gates-এ ভেঙে দেয়। এটি নতুন signal feature যোগ করে না। কোনো task blueprint-এর hard boundary contradict করলে task নয়, blueprint-ই authority।

Primary execution rule: coding শুরু করার আগে existing repository inspect করতে হবে; duplicate module, parallel architecture বা hidden shortcut তৈরি করা যাবে না। Existing working code retain/refactor করা হবে যেখানে blueprint contract পূরণ করা সম্ভব।

## 2. Non-negotiable implementation rules

- Phase 0 is mandatory: raw/source data cannot enter the feature engine before capability, schema, unit, temporal-integrity and quality gates exist.

- event_time, available_at/knowledge_time and received_at remain separate fields; historical inference uses available_at ≤ as_of eligibility.

- Missing, stale, unsupported and quarantined are distinct states; no hidden imputation and no synthetic “observed” values.

- Redis is transient/shared realtime state only; persistent raw/history/features/signals/outcomes/universe lineage live in durable versioned storage.

- LLM is explanation-only. Quantitative/statistical/ML pipeline owns LONG/SHORT/NO_TRADE probabilities and risk numbers.

- Probability always references horizon + label_contract_version; triple-barrier is initial/default candidate, not an immutable formula.

- Transaction cost + net-EV is an actionability gate; high probability can still become NO_TRADE.

- Auto-execution is out of scope. Phase E remains reserved.

## 3. Master execution order

| **Order** | **Workstream** | **Dependency / purpose** |
| --- | --- | --- |
| WP-00 | Repository baseline audit | Before all coding — Map current code to blueprint; identify retain/refactor/remove/missing. |
| 0 | Data contracts & governance | Mandatory foundation — Evidence envelope, capability registry, unit/temporal/quality contracts, durable lineage. |
| 0A | Runtime state/cache contract | Before Universe service — Redis namespace, TTL, stale/invalidation, ownership. |
| 0B | Production-readiness contracts | Before production dependencies — Resource envelope, degraded mode, event audit, regime/model gates. |
| 1 | Universe Selection Service | After 0/0A/0B — Core-7 REST discovery, normalized USDT turnover, Top-50 + buffer + history. |
| 2 | Irreplaceable raw collection | Immediately after universe foundation — Trades/books/OI/funding/liquidations + replayable retention. |
| 3 | Phase A baseline | After raw collection stable — Realtime microstructure features. |
| 4 | Phase B | After A baseline — Cross-venue/relative/Hyperliquid context. |
| 5 | Basic D1 shadow engine | After A+B evidence — As-of features, regimes, labels, calibrated probabilities, net-EV gate. |
| 6 | Phase C | After core shadow path exists — Options/macro/event/ETF/on-chain context as cost/capability permits. |
| 7 | D2 | After D1 contract stabilizes — Risk, circuit breaker, XAI, LLM narrative, alerts, outcomes. |
| 8 | Validation & promotion | Continuous; final production gate — Walk-forward/OOS, calibration, replay parity, outage tests, shadow promotion. |

## 4. WP-00 — Current Repository Baseline Audit

Goal: coding agent প্রথমে repository-এর বর্তমান বাস্তব অবস্থা বুঝবে। এই step architecture change নয়; implementation safety step।

| **Task** | **Deliverable** | **Done condition** |
| --- | --- | --- |
| 00.1 | Repository tree + entry points — Current folders, main entry points, configuration, DB/cache, scanner, exchange adapters, tests-এর inventory. | No code changes during inventory. |
| 00.2 | Blueprint mapping matrix — Existing module → Blueprint phase/contract → status: RETAIN / REFACTOR / REPLACE / MISSING. | Every relevant existing module mapped once. |
| 00.3 | Runtime dependency audit — Python packages, async/runtime model, DB, Redis availability, environment variables, secrets handling. | No undocumented runtime dependency remains. |
| 00.4 | Current behavior smoke test — Existing main/scanner/tests run; capture pass/fail and representative output. | Baseline reproducible before refactor. |
| 00.5 | Implementation branch/checkpoint — Create a clean Git checkpoint before architectural refactor. | Working tree and baseline commit/state recorded. |

## 5. Phase 0 — Data Integrity & Evidence Contract

| **Task** | **Implementation deliverable** | **Acceptance gate** |
| --- | --- | --- |
| 0.1 Canonical Evidence Envelope | Typed canonical record carrying value, unit, event_time, available_at, received_at, source/venue, market/instrument identity, freshness, quality, coverage, status, schema_version. | Serialization + validation tests; missing/unsupported/stale states round-trip correctly. |
| 0.2 Capability Registry | venue × market type × metric × method × retention × auth/cost matrix; startup capability checks. | Unsupported capability never becomes fabricated observation. |
| 0.3 Instrument & Unit Contract | Canonical instrument identity; contract multiplier, base/quote/contracts/notional conversions; funding native interval + normalized 1h/8h/annualized. | Fixture tests across heterogeneous venue formats. |
| 0.4 Temporal Integrity Engine | UTC, clock-skew detection, available_at eligibility, late/out-of-order policy, as-of join primitive. | Replay test proves future/unknowable data cannot enter a feature. |
| 0.5 Book Integrity Contract | Snapshot/delta sequence, gap detection, reset/recovery semantics per venue. | Forced sequence-gap test causes reset/recovery, not silent continuation. |
| 0.6 Data Quality Gate | Schema/numeric checks, freshness, anomaly, source health, coverage by eligible notional, quarantine logic. | Critical gate failure produces suppression/NO_TRADE-compatible state. |
| 0.7 Durable Lineage & Retention | Raw → normalized → feature → signal → outcome + schema/feature/model/universe versions. | Any sampled signal can be traced backward to source records. |
| 0.8 Observability | Freshness, lag, error/gap/quarantine/coverage metrics by source and metric. | Synthetic stale/outage test appears in telemetry and downstream state. |

## 6. Phase 0A — Runtime State / Redis Contract

- Redis key namespaces: universe, candidate buffer, source/venue health, latest normalized snapshot, latest feature snapshot, regime/status, latest signal state.

- Explicit TTL per key family; expired data becomes unavailable, never silently current.

- Cache ownership: define writer/reader for each key family and invalidation/recovery semantics.

- Durable storage remains source of historical truth; Redis restart must not destroy replay/audit capability.

- Test: restart/flush Redis in a controlled environment and verify system can rebuild current projections from live/durable sources without corrupting historical lineage.

## 7. Phase 0B — Production-Readiness Contracts

| **Task** | **Contract** |
| --- | --- |
| 0B.1 Resource envelope | Top-50 active, 51–75 buffer, Top-100 capacity assumptions; WS depth/retention/CPU/network/storage measurement plan. |
| 0B.2 Venue degraded mode | NORMAL / DEGRADED / SUPPRESS CROSS-VENUE / NO_TRADE states based on notional/liquidity coverage and reference-venue health. |
| 0B.3 Event audit schema | event_id, source tier, first_seen/confirmed, assets/scope, severity, confidence, action, correction/retraction. |
| 0B.4 Event source taxonomy | Tier 0 direct official; Tier 1 official regulator/government structured authority; Tier 2 verified broad-news/newswire discovery; Tier 3 verified secondary media. |
| 0B.5 Model promotion gate | Calibration, OOS net-EV, latency, regime stability, interpretability, retraining cost, rollback. |
| 0B.6 Minimum regime coverage | Bull, bear, range, high/low vol, cascade, macro shock, BTC-led and alt-rotation coverage before promotion. |

## 8. Step 1 — Universe Selection Service

| **Task** | **Deliverable** |
| --- | --- |
| 1.1 Core-7 adapter interface | Binance, Bybit, OKX, Bitget, Gate.io, MEXC, KuCoin Futures through async REST capability-aware adapters. |
| 1.2 Market eligibility | swap=True, linear=True, quote=USDT, settle=USDT, active=True; metadata-based, not symbol-string guessing. |
| 1.3 Turnover normalization | Comparable observed USDT quote turnover with venue contribution and exchange_count retained. |
| 1.4 Ranking + hysteresis | Ranks 1–50 active; 51–75 buffer; baseline entry ≤45, exit >60 subject to liquidity/coverage/dwell rules. |
| 1.5 Refresh + health | 60-second target; timeout/latency telemetry; Redis TTL baseline and stale propagation. |
| 1.6 Point-in-time universe history | Persist every universe snapshot, ranks, ranking inputs, eligible coverage and entry/exit state. |

Acceptance gate: deterministic fixture test must reproduce the same eligible universe/rank from the same venue inputs; stale venue data must alter coverage transparently rather than silently reuse old membership.

## 9. Step 2 — Irreplaceable Raw Collection

| **Raw family** | **Collection rule** |
| --- | --- |
| Trades | Spot/perp public trade streams needed for CVD, large-print clustering and labels. |
| Order books | Snapshot + deltas / sufficient compacted states with sequence integrity. |
| Open interest | Native venue OI where supported; Binance OI units are undocumented (ADR-002) so store as source-native unknown-unit evidence; preserve semantics and timestamps; no unit conversion; keep snapshot and historical streams separate. |
| Funding | Native rate + native interval plus normalized comparable horizons. |
| Actual liquidations | Native public feeds where available; provider fallback only after capability/source audit. |
| Mark/index/spot references | Basis and dislocation ingredients. |
| Universe snapshots | Persist continuously from Step 1 for survivorship-safe replay. |

Collection priority rule: high-frequency information that is difficult/impossible to reconstruct later begins as early as practical; slow official historical series may be backfilled later.

## 10. Step 3 — Phase A Real-Time Microstructure

| **ID** | **Feature family** | **Done when** |
| --- | --- | --- |
| A1 | Price/OHLCV + public trades | Structure, returns, volatility and label ingredients. |
| A2 | Perp CVD | Aggressive leveraged flow, slope/acceleration/divergence. |
| A3 | Spot CVD | Cash participation kept separate from perp. |
| A4 | Spot–Perp Flow Divergence | Spot-supported vs leverage-led move. |
| A5 | OI + ΔOI | Positioning-pressure/change proxy via unit-invariant transformations only (relative change, z-score, percentile rank, relative acceleration); no absolute OI interpretation (ADR-002). |
| A6 | Funding | Crowding/squeeze context with normalized cross-venue semantics. |
| A7 | Order book/spread/depth | Liquidity, imbalance and depth bands. |
| A8 | Actual liquidations | Burst/cascade evidence separate from estimated future zones. |
| A9 | Mark/Index/Spot Basis | Dislocation/z-score/dispersion. |
| A10 | P1 micro features | Micro-price, ephemeral liquidity reliability, large-trade detector, VWAP/anchored VWAP. |

Phase A gate: all P0 features expose evidence quality/coverage/status and survive stale, missing and venue-outage tests. P1 features cannot delay P0 completion.

## 11. Step 4 — Phase B Cross-Market & Relative Intelligence

| **ID** | **Deliverable** |
| --- | --- |
| B1 | Quality-weighted Core-7 aggregation and robust composite price reference. |
| B2 | Cross-venue divergence: price, volume, OI, funding, basis, CVD, liquidity; OI comparison only through normalized/dimensionless derived features with source semantic compatibility (ADR-002). |
| B3 | Funding/basis spread on declared normalized horizons. |
| B4 | Spot/perp volume ratio on eligible venues. |
| B5 | Hyperliquid separate namespace: mark/funding/OI; derive CEX–DEX divergence; never mix blindly into Core-7 turnover; OI-derived comparisons require normalized features and absolute OI comparison is not allowed unless a future ADR proves semantics (ADR-002). |
| B6 | Market Dependency Engine: BTC/ETH correlation, beta, relative strength, BTC dominance, ETH/BTC trend. |
| B7 | P2/P3 controlled context: stablecoin liquidity, attention-participation divergence, platform-risk weighting. |

## 12. Step 5 — Basic D1 Shadow Engine

| **Task** | **Deliverable** |
| --- | --- |
| D1.1 As-of Feature Engine | Only available_at ≤ as_of evidence enters inference; event_time drives age/decay. |
| D1.2 Evidence groups | Structure, order flow, leverage, liquidity, cross-market, options, macro, on-chain; correlated metrics do not count as independent votes. |
| D1.3 Current regime | Trend/range/breakout/high-low vol/squeeze/cascade/risk-on-off. |
| D1.4 Transition stability | Calibrated transition probability + hysteresis/persistence/min dwell. |
| D1.5 Signal decay | Feature/horizon-specific empirical half-life; stale evidence gated rather than merely decayed. |
| D1.6 Label contract | Per horizon versioned mutually exclusive LONG/SHORT/NO_TRADE outcome contract. Triple-barrier is initial/default candidate. |
| D1.7 Baseline + first ML candidate | Simple logistic/rule baseline first; LightGBM/XGBoost/CatBoost family competes as first production candidate. |
| D1.8 Probability calibration | Disjoint calibration set; Platt/sigmoid or isotonic when sample size permits; Brier/log-loss/ECE by regime/horizon. |
| D1.9 Cost/Net-EV gate | Fees + spread + expected slippage + funding + impact + validated safety margin; fail → NO_TRADE. |
| D1.10 Shadow output | Versioned LONG/SHORT/NO_TRADE probabilities + timing/evidence/quality/risk-governance fields; no execution. |

## 13. Step 6 — Phase C Context Collectors

| **ID** | **Context** |
| --- | --- |
| C1 | BTC/ETH options IV, skew, put/call, expiry — Deribit primary, OKX secondary. |
| C2 | Estimated gamma concentration only; no unsupported dealer-net-position claim. |
| C3 | On-chain exchange/whale/miner and stablecoin context from audited/licensed/bootstrap providers. |
| C4 | BTC/ETH ETF daily/5D/20D institutional context with revision timestamps. |
| C5 | Macro: US10Y/VIX and other selected DXY/Nasdaq/Gold sources after capability/license audit. |
| C6 | Fed expectations: CME FedWatch canonical when licensed; prediction-market alternatives separately labelled by semantics. |
| C7 | Economic calendar; CPI/FOMC/NFP proximity can elevate to P0 risk gate. |
| C8 | Event Risk Classifier: deterministic/rule-based first, using unified Tier 0–3 source taxonomy. |
| C9 | P3 structural context: M2, COT/CME positioning; never intraday trigger. |

## 14. Step 7 — D2 Risk, Explanation, Delivery & Feedback

| **Task** | **Deliverable** |
| --- | --- |
| D2.1 Risk Engine | Volatility/structure/liquidation-aware invalidation, SL/TP zones, size suggestion, correlation exposure guidance. |
| D2.2 Event Circuit Breaker | Normal / penalty / critical freeze, every override linked to event_id. |
| D2.3 Explainability | Positive, negative, contradictory, missing factor contributions; SHAP only after compatible model exists. |
| D2.4 LLM Narrative | Explain machine decision, conflicts, risks and invalidation; cannot mutate payload. |
| D2.5 Alerts | Web/Telegram/Discord/push/webhook carrying decision, horizon, validity, risk and data-quality state. |
| D2.6 Outcome Journal | Outcome labels, MAE/MFE, path, invalidation, regime, quality, model/schema/feature versions. |
| D2.7 Recalibration workflow | Candidate model → validate → shadow → approval → promote → rollback; no uncontrolled self-learning. |

## 15. Step 8 — Validation & Promotion Gates

- Deterministic live-vs-replay feature parity, including knowledge-time and point-in-time universe reconstruction.

- No look-ahead, provider-release leakage or survivorship/current-universe bias.

- Coverage/stale/outage/degraded-mode simulations produce expected suppression/NO_TRADE behavior.

- Calibration acceptable overall and by regime/horizon under the exact label_contract_version.

- Walk-forward + true OOS lift over simple baselines after fees, spread, slippage, funding and impact.

- Actionable signals show positive net EV above validated threshold/safety margin.

- Shadow-live stability, alert validity, contradiction handling and rollback drill pass.

- LLM boundary test proves narrative layer cannot change decision/risk or execute orders.

## 16. First Implementation Sprint — Start Here

এই sprint-এর উদ্দেশ্য feature coding শুরু করা নয়; Phase 0-এর foundation তৈরি করা যাতে পরের সব code একই contract মেনে চলে।

| **Sprint task** | **Action** | **Exit artifact** |
| --- | --- | --- |
| S1 | Run WP-00 repository audit and baseline smoke tests. | Repository map + baseline report. |
| S2 | Create/confirm canonical configuration and domain-model location; do not duplicate existing modules. | Agreed module placement. |
| S3 | Implement canonical Evidence Envelope + status enum + schema version. | Unit tests passing. |
| S4 | Implement instrument identity + unit/notional normalization primitives. | Cross-venue fixture tests passing. |
| S5 | Implement temporal primitives: event_time / available_at / received_at / as_of eligibility. | Leakage-prevention tests passing. |
| S6 | Implement capability registry interface + one real adapter proof (Binance first if existing code supports it). | Startup capability report. |
| S7 | Define persistent storage interfaces for raw/normalized/universe history; avoid locking to Redis. | Write/read lineage test. |
| S8 | Define Redis key/TTL contract behind an interface; Redis may be introduced after interface tests if not already configured. | TTL/stale behavior test. |
| S9 | Implement Data Quality Gate skeleton: schema/freshness/status/coverage hooks. | Synthetic stale/missing/unsupported tests. |
| S10 | Produce Phase-0 checkpoint: tests, architecture mapping, unresolved source-specific semantics, next tickets. | Git checkpoint + report. |

## 17. What is explicitly NOT in the first sprint

- No 15–20 exchange expansion.

- No GMX/dYdX integration.

- No own liquidation heatmap model.

- No SHAP implementation before model choice.

- No deep-learning sequence model.

- No generic social-sentiment direction engine.

- No LLM signal generation or override.

- No auto-execution / Phase E.

## 18. Definition of Done for every coding ticket

- Code is mapped to a specific blueprint requirement and phase.

- Inputs/outputs and temporal semantics are explicit.

- Missing/stale/unsupported behavior is tested.

- Unit/normalization assumptions are covered by fixtures.

- Errors are observable; silent fallback is prohibited for critical evidence.

- Persistent vs Redis/cache ownership is explicit.

- Unit/integration tests pass and baseline behavior is not accidentally broken.

- Documentation/change log records why the implementation choice was made.

- Git checkpoint exists for material milestones.

## 19. Immediate next action

Start with WP-00 on the current Trading-AI repository. The coding agent should inspect the repository first, run the existing smoke/tests, produce the blueprint mapping matrix, and only then implement Sprint S2–S10. The first architecture-changing code should therefore be Phase-0 contract code, not a new signal feature.

**WORK PLAN STATUS: READY TO EXECUTE  |  Blueprint baseline: v1.3.1  |  Work Plan: v1.0**

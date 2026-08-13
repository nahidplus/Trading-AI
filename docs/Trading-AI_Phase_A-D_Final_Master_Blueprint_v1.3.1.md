> **Authoritative-reference note**
>
> - This Markdown file is the development-readable representation of the corresponding authoritative DOCX version: `Trading-AI_Phase_A-D_Final_Master_Blueprint_v1.3.1.docx` (Version 1.3.1).
> - Semantic changes must not be made independently in only one representation.
> - Architecture changes require deliberate versioning and review.

TRADING-AI  |  MASTER ARCHITECTURE BLUEPRINT

SYSTEM ARCHITECTURE REFERENCE

# **Trading-AI**

# **Phase A–D Master Blueprint**

*Highest-quality signal architecture: data integrity → microstructure → cross-market → macro/institutional → fusion*

**FINAL MASTER BLUEPRINT • Version 1.3.1 • 11 August 2026**

**MASTER DECISION<br>**Phase 0 is a mandatory prerequisite. Phases A–C produce verified evidence; Phase D produces the machine decision and risk recommendation. The LLM may explain that decision but may not create, override, or execute it.

**Document purpose**

এই ফাইলটি পুরো referenced conversation-এর accepted, controlled, simplified এবং deferred সিদ্ধান্ত একত্র করে Trading-AI-এর living master architecture হিসেবে নির্ধারণ করে। এটি signal-provider architecture; auto-execution system নয়।

*Design note: compact_reference_guide preset; named Bengali Typeface Override = Nirmala UI.*

## 1. Executive verdict

VERDICT<br>মূল A–D blueprint sound এবং retain করা হয়েছে। Version 1.3 finalization-এ v1.2-এর পাঁচটি mandatory correction-এর সাথে production-readiness contracts যোগ করা হয়েছে: deployment/resource assumptions, model-selection policy, minimum regime coverage, event-risk governance, venue degraded-mode, CCXT/Redis runtime boundary, compliance boundary এবং verified free-first/bootstrap source strategy।

### 1.1 Material corrections made in this review

| **ক্ষেত্র** | **আগের ambiguity** | **Master rule** |
| --- | --- | --- |
| Venue capability | Core-7 সব metric সমানভাবে দেয়—এমন অনুমান বাদ। | প্রতি metric/market-type-এর live capability audit; unsupported field null, কখনো synthesized ‘observed’ নয়। |
| Temporal integrity | শুধু timestamp/freshness যথেষ্ট ছিল না। | event_time, received_at, clock skew, watermark/as-of join ও late-event policy বাধ্যতামূলক; look-ahead রোধ। |
| Signal decay | ingestion age বনাম market-event age অস্পষ্ট ছিল। | decay event_time থেকে; stale/invalid data decay নয়—hard gate বা NO-TRADE। |
| Regime transition | transition probability ছিল, stability rule ছিল না। | calibration + persistence/hysteresis + minimum dwell time; flip-flop কমানো। |
| FedWatch | API availability থাকলেও licensing/cost স্পষ্ট ছিল না। | CME official paid REST API; EOD ও 60-second tiers; P1/P2 macro context, blanket free realtime dependency নয়। |
| Options gamma | dealer positioning হিসেবে ভুল ব্যাখ্যার ঝুঁকি ছিল। | Estimated gamma exposure/concentration; public chain থেকে dealer net sign নিশ্চিত দাবি নয়। |
| Model governance | offline recalibration accepted হলেও promotion gate অসম্পূর্ণ ছিল। | versioned feature/model, shadow test, calibration gate, approval, rollback; uncontrolled self-modification নিষিদ্ধ। |
| Outcome / probability semantics | LONG/SHORT/NO_TRADE probability-এর exact event definition formal ছিল না। | Per horizon versioned triple-barrier/label contract; probability সেই নির্দিষ্ট outcome event-এর calibrated probability। |
| Knowledge time | event_time ও received_at ছিল, কিন্তু historical replay-এ data earliest কখন knowable ছিল তা explicit ছিল না। | available_at (knowledge_time) mandatory; as-of/backtest feature release actual knowable time-এর আগে নয়। |
| Trade feasibility | Probability ও risk ছিল, কিন্তু fees/spread/slippage/funding/impact-এর পর edge positive কিনা explicit gate ছিল না। | Transaction Cost & Expected-Value Gate; net EV threshold fail করলে NO_TRADE। |
| Funding comparability | Cross-exchange funding spread ছিল, কিন্তু native funding interval ভিন্ন হলে direct comparison ambiguous। | Store native rate/interval; normalize to common 1h/8h/annualized basis before cross-venue comparison. |
| Historical universe / retention | Replayability ও survivorship guardrail ছিল, কিন্তু point-in-time Top-50 membership contract explicit ছিল না। | Persist universe membership/rank/entry/exit/coverage-at-time plus raw→feature→signal→outcome/model versions for deterministic point-in-time replay. |
| Runtime architecture | CCXT ও Redis-এর ভূমিকা ছিল, কিন্তু cache boundary ও streaming split যথেষ্ট explicit ছিল না। | ccxt.async_support = Core-7 concurrent REST discovery/normalization/capability/turnover; high-frequency WS = native WS বা validated CCXT Pro. Redis = transient shared realtime state, historical authority নয়। |
| Production readiness | Scale/resource, model-family selection, regime-coverage floor, event-risk audit, degraded-mode এবং compliance boundary অসম্পূর্ণ ছিল। | v1.3 production-readiness contracts যোগ: resource envelope, model-selection gate, minimum regime coverage, event governance, venue failure policy, compliance pre-launch review। |



### 1.2 Non-negotiable architectural rules

- Garbage-in protection: quality/coverage threshold fail করলে confidence কমানো যথেষ্ট নয়; critical evidence অনুপস্থিত হলে NO-TRADE বা signal suppression হবে।

- Decision separation: quantitative/statistical engine LONG/SHORT/NO-TRADE probability তৈরি করবে; LLM শুধু structured evidence ব্যাখ্যা করবে।

- No hidden imputation: stale, missing ও unsupported data আলাদা state; historical fill current observation হিসেবে ব্যবহার করা যাবে না।

- No look-ahead: সব feature, label, regime এবং outcome একই as-of discipline অনুসরণ করবে; event_time ঘটনার সময়, available_at/knowledge_time data earliest কখন জানা সম্ভব ছিল, received_at collector arrival। Historical replay available_at-এর আগে data ব্যবহার করতে পারবে না।

- Signal provider only: SL/TP/position size recommendation হতে পারে; order placement, routing বা autonomous execution Phase E-এর বাইরে।

- Computation later, collection early: পুনর্গঠন-কঠিন high-frequency raw data যত আগে সম্ভব versioned retention-এ সংগ্রহ হবে; একইসাথে point-in-time universe membership/rank/coverage history সংরক্ষণ হবে যাতে survivorship bias ছাড়া replay সম্ভব হয়।

### 1.3 Priority meaning

| **Priority** | **অর্থ** | **Production interpretation** |
| --- | --- | --- |
| P0 | Mandatory live foundation / risk gate | না থাকলে baseline signal নির্ভরযোগ্য নয় বা event-time safety ভাঙে। |
| P1 | High-value signal improvement | Core signal prove হওয়ার পর দ্রুত যোগ; measurable out-of-sample lift দরকার। |
| P2 | Controlled context | Lower/slower weight; coverage, cost ও asset applicability অনুযায়ী। |
| P3 | Slow/optional/system-risk context | Intraday trigger নয়; dashboard, regime বা source-risk control। |



## 2. End-to-end architecture

**Canonical flow**

1. Phase 0 — Source onboarding, normalization, temporal integrity, data-quality gate, lineage and coverage.

1. Phase A — Real-time market and derivatives microstructure.

1. Phase B — Cross-exchange, relative-market and CEX–DEX contextual intelligence.

1. Phase C — Options, on-chain, ETF, macro, policy-expectation and event-risk context.

1. Phase D1 — Feature normalization, regime + transition, decay, independent evidence, dynamic weighting, ensemble and calibrated machine decision.

1. Phase D2 — Risk recommendation, circuit breaker, explainability, LLM narrative, alerts, outcome tracking and governed recalibration.

### 2.1 Canonical output contract

| **Output** | **Required fields / rule** |
| --- | --- |
| Decision | LONG \| SHORT \| NO_TRADE; probabilities must sum to 1, be model-versioned, and reference an explicit label_contract_version + horizon. |
| Probability meaning | Per-horizon Outcome/Label Contract defines upper/lower/time barriers and ambiguous/tie rules. Probability is the calibrated likelihood of that exact mutually exclusive outcome, not an informal “chance price goes up/down”. |
| Timing | as_of, horizon, valid_until, generated_at, signal_age, decay policy; source features obey available_at/knowledge_time as-of eligibility. |
| Evidence | positive, negative, contradictory and unavailable evidence groups; factor contribution. |
| Quality | overall quality, coverage by group, stale/late source flags, excluded venues and reasons. |
| Risk | invalidation, volatility/structure-aware SL, TP zones, size suggestion, event-risk multiplier, expected transaction cost and net expected-value gate result. |
| Governance | feature-set version, model version, regime version, calibration window, decision trace ID. |



### 2.2 Core-7 exchange universe

| **Venue** | **Role** | **Use rationale** |
| --- | --- | --- |
| Binance | Core CEX | Large-liquidity reference; spot + USDT linear perpetual where available. |
| Bybit | Core CEX | Rich derivatives/public market feeds; order-book sequence and matching-engine timestamps. |
| OKX | Core CEX | Perpetuals plus useful public options/economic-calendar endpoints. |
| Bitget | Core CEX | Perpetual market data and selected positioning metrics. |
| Gate.io | Core CEX | Broader altcoin USDT perpetual coverage; validate contract semantics. |
| MEXC | Core CEX | Broad altcoin activity; quality-weight and anomaly checks are essential. |
| KuCoin Futures | Core CEX | Additional USDT perpetual coverage and venue distribution context. |



**CORE-7 RULE<br>**Core-7 is the observed CEX universe, not seven equal authorities. Ranking uses normalized observed USDT turnover; signal weighting uses venue/metric quality, depth, coverage and reliability. The system must label the metric as observed cross-exchange turnover—not ‘global unique volume’.

### 2.3 Universe Selection Service

- Market filter: swap=True, linear=True, quote=USDT, settle=USDT, active=True; metadata first, symbol-string guessing নয়।

- Normalize 24h quote turnover in comparable USDT terms; preserve exchange contribution and exchange_count.

- Active ranks 1–50; candidate/buffer 51–75; Top-100 capacity from day one.

- Hysteresis baseline: new entry rank ≤45; existing member exits after rank >60, subject to liquidity/coverage floor and configurable dwell time.

- 60-second refresh target; latency SLO is measured, not guaranteed. Target <3s, acceptable <5s, venue-specific timeout.

- Redis TTL baseline 180 seconds; stale expiry must propagate as unavailable, not silently reuse old Top-50.

- Top-50 membership activates collectors/indicators; exit stops high-frequency collection while historical data remains.

Point-in-time universe rule: every refresh persists active Top-50, buffer ranks, entry/exit state, eligible venue coverage and ranking inputs. Historical backtests must reconstruct the universe that existed at that timestamp—not today’s universe.

## 3. Phase 0 — Data Integrity & Evidence Contract (mandatory prerequisite)

Phase 0 optional infrastructure নয়; এটি signal validity-এর boundary। Raw source data কোনো feature engine-এ যাওয়ার আগে এই layer pass করবে।

### 3.1 Required evidence envelope

| **Field** | **Definition / use** |
| --- | --- |
| value | Normalized value; unit explicitly declared. |
| event_time | Exchange/provider event time: when the market/source event occurred. Used for market-age/decay semantics, but not by itself sufficient for historical availability. |
| available_at (knowledge_time) | Earliest timestamp at which the system could legitimately know/use the datum after provider publication/release. Historical as-of joins and backtests must not consume the datum before this time. |
| received_at | Collector arrival time; operational latency = received_at - available_at where available. Distinguishes provider/release delay from our ingestion delay. |
| source / venue | Origin, endpoint/feed, market type and instrument ID. |
| source_count | Contributing valid sources, not configured source count. |
| freshness_ms | as_of - event_time for market age, while eligibility is governed by available_at ≤ as_of; negative/clock-skew anomalies flagged. |
| quality_score | Integrity, latency, sequence, anomaly and source-health composite. |
| coverage_score | Expected eligible notional/venues covered; simple venue count alone নয়। |
| is_stale / status | fresh \| late \| stale \| missing \| unsupported \| quarantined. |
| schema_version | Parser/normalizer/data-contract version. |



### 3.2 Gate sequence

1. Source health, authentication/public access status, rate-limit and circuit state.

1. Schema validation, numeric/unit validation, contract multiplier and quote/settlement normalization.

1. Clock-skew, event_time, available_at/knowledge_time এবং received_at check; provider publication delay বনাম ingestion latency আলাদা করা।

1. Order-book snapshot/delta/update-sequence integrity; reset local book on new snapshot/restart semantics.

1. Missing interval, duplicate, out-of-order and late-event policy.

1. Outlier detection with cross-source sanity check; anomalous venue may be down-weighted or quarantined, not averaged blindly.

1. Freshness, capability-aware coverage and confidence calculation.

1. As-of aligned feature release uses only records with available_at ≤ as_of; critical gate failure routes to NO-TRADE/suppression.

### 3.3 Phase 0 acceptance criteria

| **Gate** | **Minimum requirement** |
| --- | --- |
| Capability registry | Per venue × market type × metric × method × retention × auth/cost; checked at startup and monitored. |
| Unit contract | Price, base/quote volume, contracts and USD/USDT notional have explicit conversions/tests. Binance Open Interest is source-native unknown-unit evidence (ADR-002): exact source values preserved, no CanonicalUnit attached, no OI unit conversion. Funding stores native_rate + native_interval and normalized_1h / normalized_8h / annualized forms for comparison. |
| Book integrity | Snapshot/delta replay tests, gap recovery, restart reset and sequence monitoring. |
| Temporal integrity | Deterministic as-of join uses available_at/knowledge_time eligibility; event_time, received_at, late-event cutoff and provider release lag remain explicit; UTC throughout; no future/unknowable data in replay. |
| Coverage | Expected coverage denominator is eligible sources/notional; absent sources reduce confidence transparently. |
| Observability | Freshness, lag, error rate, gap rate, quarantine count and coverage alerts per source/metric. |
| Replayability | Immutable/versioned raw events or sufficient compacted states plus normalized data, feature versions, signals, outcomes, model/schema versions and point-in-time universe membership/rank/coverage history for deterministic regeneration. |



### 3.4 Historical Universe & Data Retention Contract

- Point-in-time universe: persist every active Top-50 and buffer snapshot, rank, ranking metric, universe entry/exit, eligible venue set and coverage/quality state at each refresh.

- Retention lineage: preserve raw events → normalized records → derived feature snapshots → signal payloads → outcomes, with schema_version, feature_set_version, model_version and decision trace.

- Identity history: symbol rename, contract migration, listing/delisting and venue eligibility changes must be time-versioned; historical replay may not silently map using current metadata.

- Backtest rule: reconstruct the exact universe and only the information available at that historical as_of. Using today’s Top-50 or later-known membership is prohibited survivorship/look-ahead bias.

- Storage tiers may differ by data rate, but retention duration, compaction and deletion must be explicit enough to reproduce the validated feature set and audit any final signal.

## 4. Phase A — Real-Time Microstructure

| **Pri** | **Feature** | **Primary source** | **Signal use / acceptance rationale** |
| --- | --- | --- | --- |
| P0 | Price/OHLCV + public trades | Core-7 spot/perp feeds | Structure, returns, volatility, labels and trade-flow ingredients; event-time aligned. |
| P0 | Perp CVD | Perpetual trade streams | Aggressive leveraged buy/sell delta; slopes, acceleration and price divergence. |
| P0 | Spot CVD | Spot trade streams on eligible venues | Genuine spot participation context; must remain separate from perp flow. |
| P0 | Spot–Perp Flow Divergence | Derived from separate CVD series | Differentiate spot-supported move from leverage-led speculation. |
| P0 | Open Interest + ΔOI | Venue native APIs/feeds where supported | Positioning-pressure/change proxy via unit-invariant transformations only (relative change, z-score, percentile rank, relative acceleration); OI units are undocumented (ADR-002) so no absolute-level, notional or absolute cross-venue use; horizons 1m–4h; cross-venue dispersion only on normalized features; policy enforced via backend/domain/oi_policy.py. |
| P0 | Funding + history | Venue native APIs/feeds | Crowding, squeeze fuel, percentile, acceleration and OI-weighted cross-venue context. |
| P0 | Order book, spread, depth | Core-7 WS + REST snapshot as required | Liquidity, imbalance, walls, depth bands; wide spread + shallow depth = poor liquidity. |
| P1 | Micro-price / fair-price estimate | Best bid/ask + queue size | Very-short-horizon timing/micro-confirmation only; not a 1h directional predictor. |
| P1 | Ephemeral Liquidity Reliability | Book add/cancel/execution behaviour | Discount walls with short time-in-book, high cancel ratio and low execution persistence; no intent claim. |
| P0 | Actual liquidations | Native public feeds where available; provider fallback | Liquidation bursts/cascades. Keep distinct from estimated future liquidation zones. |
| P0 | Mark/Index/Spot Basis | Perp mark/index + spot reference | Leverage pressure, dislocation, z-score, acceleration and venue dispersion. |
| P1 | Large trade detector | Public trade streams | Pair/venue percentile-based prints and clustering; no universal fixed ‘whale’ threshold. |
| P1 | VWAP / Anchored VWAP | Trades/OHLCV | Session/daily/weekly and event anchors; support/resistance and average-price context. TWAP not a major independent signal. |



**PHASE A CORRECTNESS<br>**A wall disappearance can be cancellation or execution; public order-book data cannot prove spoofing intent. The accepted name is Ephemeral Liquidity / Order-book Reliability Engine.

## 5. Phase B — Cross-Market & Relative Intelligence

| **Pri** | **Feature** | **Primary source** | **Signal use / acceptance rationale** |
| --- | --- | --- | --- |
| P0 | Core-7 aggregation | Seven CEX adapters | Broad CEX participation, venue distribution and resilient coverage; quality-weighted, capability-aware. |
| P1 | Cross-venue divergence | Core-7 | Price, volume, OI, funding, basis, CVD and liquidity dispersion; filter localized pumps/dislocations. |
| P1 | Funding/basis spread | Core-7 | Funding comparison uses native rate + native interval normalized to common 1h/8h/annualized basis; then min/max/mean/std and OI-weighted measures. Basis remains separately normalized by comparable reference price. |
| P1 | Spot/Perp volume ratio | Eligible spot + linear perp venues | Participation quality: cash demand vs leveraged turnover. |
| P1 | Hyperliquid context | Hyperliquid public API/WS | DEX OI, funding, mark and CEX–DEX positioning divergence; first external derivatives source. |
| P1 | Market Dependency Engine | BTC/ETH + alt returns | Multi-horizon correlation, beta, relative strength, BTC dominance and ETH/BTC trend. |
| P2 | Stablecoin liquidity context | Licensed/on-chain provider | USDT/USDC exchange flows and balance trend; slow context, not direct coin trigger. |
| P2 | Attention–Participation Divergence | Crypto-native social + market data | Hype confirmed or contradicted by volume, normalized OI features and spot flow; low/controlled weight. |
| P3 | Platform Risk Layer | Status, withdrawal/security/reserve/insurance signals | Exclude or reduce risky source weight; not a pair-direction feature. |



### 5.1 Hyperliquid role — explicit boundary

- Hyperliquid Core-7 volume ranking-এর অংশ নয় এবং তার volume blindভাবে CEX turnover-এ মিশবে না।

- Accepted fields: mark price, funding, open interest and venue-specific context where documented/available; OI remains source-native unknown-unit evidence per ADR-002.

- Derived use: CEX–DEX positioning divergence from normalized/dimensionless OI-derived features only (source semantics must be compatible per pair; absolute CEX OI vs DEX OI comparison is not permitted per ADR-002); CEX funding vs DEX funding on declared normalized horizons.

- GMX/dYdX পরে capability, coverage, semantics এবং cost audit পাস করলে যোগ হবে।

### 5.2 Core-7 source authority rule

| **Context** | **Rule** |
| --- | --- |
| Universe ranking | Normalized observed USDT quote turnover may be summed; retain venue contribution and coverage. |
| Price reference | Use robust composite/median or liquidity-weighted reference; isolate venue-specific outliers. |
| OI/funding/CVD | Only documented eligible venues; denominator/missing status travel with feature. Funding must preserve native interval and use common normalized horizon for cross-venue dispersion/weighting. |
| Signal weighting | Venue depth, uptime, latency, anomaly rate and metric reliability determine weight; no blind equality. |



### 5.2.1 Cross-exchange Funding Normalization Rule

- Store native_funding_rate and native_funding_interval exactly as reported by each venue before any transformation.

- Derive normalized_funding_1h, normalized_funding_8h and annualized_funding using documented interval semantics; do not compare raw rates from different native intervals directly.

- Funding mean/std/spread and OI-weighted funding must declare the normalized horizon and eligible venue coverage; unsupported or stale venues remain missing, never fabricated.

## 6. Phase C — Institutional, Options, On-chain & Macro

| **Pri** | **Feature** | **Primary source** | **Signal use / acceptance rationale** |
| --- | --- | --- | --- |
| P1/P2 | Options IV, skew, put/call, expiry | Deribit primary; OKX secondary | BTC/ETH regime, tail demand, expiry/strike concentration; applicability differs by asset. |
| P2 | Estimated Gamma Concentration | Public options chain + OI/Greeks | Gamma clusters/zero-gamma estimate; never claim known dealer net positioning from public chain alone. |
| P2 | On-chain exchange/whale/miner flows | Licensed/on-chain provider | BTC/ETH/major-asset supply context; slow, entity-label dependent, not deterministic direction. |
| P2 | BTC/ETH ETF flows | Issuer/regulated filings or licensed normalized feed | Daily/5D/20D institutional context; source timestamp/revisions tracked, not intraday trigger. |
| P2 | Macro market data | Licensed market feed / official series where applicable | DXY, US10Y, Nasdaq, Gold, VIX changes and current relevance; vendor selected by SLA/license. |
| P1/P2 | Correlation Regime Break | BTC + macro series | Detect relevance decay/breakdown and dynamically reduce stale historical macro weight. |
| P1/P2 | Fed Policy Expectations | CME FedWatch official paid REST API | Meeting probabilities, 1h/24h repricing and curve shock; licensing/cost explicit. |
| P2→P0 | Economic calendar | Official/licensed calendar | Ordinarily context; before CPI/FOMC/NFP becomes P0 risk gate and size/confidence reduction. |
| P0 risk | Event Risk Classifier | Trusted newswire + deterministic rules + classifier | Hack/depeg/regulatory/war/exploit severity, assets, scope, confidence, age; critical event can freeze new trades. |
| P3 | M2 / central-bank liquidity | Official macro series | Weekly/monthly structural liquidity regime; never 1m/5m entry trigger. |
| P3 | CME/COT positioning | CFTC/CME | Weekly/higher-timeframe institutional context; not realtime fusion trigger. |



**EVENT-RISK RULE<br>**News/LLM directional trade prediction is not accepted. Event text is converted to structured severity, scope, confidence and age; Phase D uses it as confidence penalty, size reduction or circuit breaker.

## 7. Phase D — Signal Fusion & Intelligence

### 7.1 D1 — Fusion Engine

| **Module** | **Master requirement** |
| --- | --- |
| As-of Feature Engine | Normalize A/B/C features by horizon and unit; join only data with available_at ≤ as_of while retaining event_time for age/decay. Prevent future leakage, provider-release leakage and join drift. |
| Current Regime | Trend bull/bear, range, breakout, high/low vol, squeeze, cascade, risk-on/off. |
| Transition Probability | Predict next-regime probability using compression/expansion, depth, OI, volume, basis, CVD, liquidation and options structure. |
| Transition Stability | Calibrate probabilities; persistence/hysteresis and minimum dwell prevent flip-flopping. |
| Signal Decay | Feature/timeframe-specific half-life using event_time. Stale/invalid evidence is gated, not merely decayed. |
| Independent Evidence Groups | Structure, order flow, leverage, liquidity, cross-market, options, macro and on-chain; correlated features do not count as independent votes. |
| Dynamic Weighting | Regime-, horizon-, quality- and coverage-aware weights; caps per evidence group. |
| Strategy Ensemble | Trend, breakout, mean reversion, squeeze, liquidation reversal and momentum; regime selects weights. |
| Confluence | Agreement + contradiction + missingness across independent groups; not a raw YES count. |
| Outcome / Probability Label Contract | For each horizon, define versioned upper/lower/time barriers plus tie/ambiguous handling. LONG/SHORT/NO_TRADE labels are mutually exclusive historical outcomes under that exact contract. |
| Probability Calibration | LONG/SHORT/NO_TRADE calibrated against the versioned per-horizon Outcome/Label Contract on walk-forward/out-of-sample data; track Brier/log loss/ECE by regime and horizon. |
| Transaction Cost & Expected-Value Gate | Estimate maker/taker fees, spread, slippage, funding cost and liquidity/market impact. Require net expected value above configured minimum and liquidity feasibility; otherwise force NO_TRADE even if directional probability is high. |
| Machine Decision | Only validated quantitative/statistical/ML pipeline generates probabilities. Final TRADE eligibility additionally requires quality gates, risk constraints and positive net expected value; otherwise NO_TRADE. |



### 7.1.1 Outcome / Probability Label Contract

- Every prediction horizon (e.g., 1m/5m/15m/1h) has a label_contract_version. The model probability is meaningful only together with that version and horizon.

- Initial/default implementation candidate is a versioned triple-barrier outcome: LONG if the configured upper success barrier is reached before the lower invalidation barrier within the time horizon; SHORT if the lower success barrier is reached first; NO_TRADE/neutral if neither directional barrier resolves before the time barrier or if the contract’s explicit ambiguity rule applies. The mandatory master requirement is a versioned, mutually exclusive Outcome/Label Contract; one permanently fixed barrier formula is not mandatory.

- Barrier definitions may be volatility/structure-aware, but they must be frozen/versioned for training, validation and live inference. Labels may not be reinterpreted after seeing the outcome.

- Probability semantics: “LONG 0.74” means an estimated 74% probability of the LONG outcome defined by that exact label contract—not a vague 74% chance that price merely rises at some point.

- Trade selection is separate from outcome probability: after probabilities are produced, the Transaction Cost & Expected-Value Gate may still convert the actionable decision to NO_TRADE.

### 7.2 Signal decay contract

| **Feature class** | **Relative half-life policy** | **Rule** |
| --- | --- | --- |
| Order-book imbalance / micro-price | Very fast | Seconds-to-minutes; latest valid book state only. |
| Large-trade burst / 1m CVD | Fast | Minutes; horizon-specific event-time decay. |
| OI 1h / funding regime | Moderate/slow | Longer persistence; change/acceleration may decay faster than level. Raw OI level is not a usable signal (unknown unit, ADR-002); only unit-invariant OI features decay. |
| Options / macro regime | Slow | Hours-to-days depending update cadence and event proximity. |
| COT / structural liquidity | Very slow | Weekly context; timestamp and release lag explicit. |



*Conceptual form: effective_signal = raw_signal × exp(-λ × age). λ is learned/validated per feature family and horizon; it is not one global constant.*

### 7.3 D2 — Risk, Explanation, Delivery & Feedback

| **Module** | **Master requirement** |
| --- | --- |
| Risk Engine | Volatility/structure/liquidation-aware invalidation, SL/TP, size suggestion and portfolio/correlation exposure guidance; consumes net-EV/transaction-cost feasibility but does not execute orders. |
| Event Circuit Breaker | Normal = no override; high severity = confidence/size penalty; critical = new-trade freeze/NO_TRADE. |
| Explainability / XAI | Positive, negative, contradictory and missing factor contributions. SHAP only after a compatible trained model exists. |
| LLM Explanation | Summarize machine output, contradictions, risks and invalidation. Cannot alter probability, direction, size or execute. |
| Alerts / Delivery | Web/Telegram/Discord/push/webhook with decision, horizon, validity, risk and data-quality state. |
| Outcome Tracking | Record labels, MAE/MFE, realized path, invalidation, regime, quality and model version. |
| Walk-forward Validation | Train → validate → walk-forward → out-of-sample → live shadow. Prevent leakage, survivorship and overfit. |
| Offline Recalibration | Candidate model is versioned, tested, approved, promoted and rollback-capable; no unrestricted production self-modification. |



### 7.4 LLM explanation-only rule

**HARD BOUNDARY<br>**Quant data → Feature Engine → Regime/Transition → Calibrated Model → Risk Engine → FINAL MACHINE DECISION → LLM narrative. The LLM can say why, what conflicts, what may invalidate and what data is missing. It cannot invent a LONG/SHORT call, override NO-TRADE, change numeric risk, or send an order.

## 8. Source-to-use decision matrix

| **Source family** | **Planned use** | **Guardrail** |
| --- | --- | --- |
| CCXT / ccxt.async_support | Concurrent Core-7 REST market discovery, metadata/capability discovery, symbol/market normalization, ticker/24h quote-turnover collection and common adapter surface. | Pinned CCXT version + startup capability audit. Do not assume unified fields mean identical venue semantics. High-frequency trades/order-book/ticker streams use native WS or validated CCXT Pro when sequence/recovery semantics require it. |
| Core-7 native WS | Trades, books, tickers, selected OI/funding/liquidations | Exchange semantics differ; adapter tests and sequence recovery mandatory. |
| Hyperliquid API/WS | DEX mark, funding, OI context | Separate namespace; do not blend blindly into Core-7 turnover. |
| Deribit | Primary BTC/ETH options IV/Greeks/OI | Options-specific normalization, expiry and contract multiplier tests. |
| OKX | Secondary options + public market context | Cross-check Deribit and extend coverage; capability audit remains required. |
| CME FedWatch API | Market-implied FOMC probabilities | Paid/licensed; choose EOD vs 60-second tier by validated signal value. |
| CFTC COT | Weekly institutional positioning | Official weekly release; P3 context with release lag. |
| Official/licensed macro feed | DXY, yields, equity, gold, VIX | Vendor not locked until SLA, redistribution and historical access pass audit. |
| On-chain provider | Entity-labelled exchange/stablecoin/whale flows | Provider selection deferred; label revisions and chain coverage must be versioned. |
| Trusted newswire/calendar | Event severity and scheduled risk | License, latency, correction/retraction handling and asset mapping required. |
| Redis | Transient/shared realtime state: Top-50/Top-100 universe, candidate buffer, gainers/losers/volume leaders, source health, latest normalized market snapshot, latest derived feature snapshot, latest signal state, regime/status cache. | Redis is NOT the authoritative historical DB, raw-event archive, model-training store, or permanent signal/outcome store. TTL/staleness must propagate as unavailable; persistent/versioned storage remains separate. |



### 8.1 Source onboarding checklist

- Official documentation and terms/license reviewed; redistribution and retention rights recorded.

- Metric meaning, units, contract multiplier, market type, cadence, native funding interval, history limit, provider publication/available_at semantics and revision behaviour documented.

- Rate limit, timeout, retry, circuit breaker and degraded-mode behaviour tested.

- Capability matrix and fixture-based parser/normalizer tests pass.

- Cross-source sanity baseline, latency SLO and coverage denominator defined.

- Cost-to-signal-lift hypothesis and kill criterion recorded before production dependency.

## 9. Implementation sequence

| **Order** | **Workstream** | **Deliverable / reason** |
| --- | --- | --- |
| 0 | Data contracts & governance | Capability registry, units, event_time/available_at/received_at as-of policy, per-horizon label contract, storage/retention tiers, quality gate, source licensing and observability. |
| 0A | Runtime state/cache contract | Define Redis key namespace, TTL by data class, invalidation rules, cache ownership and separation from persistent/versioned stores. |
| 0B | Production-readiness contracts | Define deployment scale assumptions, venue degraded-mode thresholds, event-risk audit schema, minimum regime coverage and model promotion criteria before production dependency. |
| 1 | Universe Selection Service | Core-7 adapters, derivative filtering, quote-turnover normalization, health/coverage, Top-50 buffer/hysteresis, Redis TTL and persistent point-in-time membership/rank history. |
| 2 | Irreplaceable raw collection | Start trades, book states/deltas, OI, native+normalized funding and actual liquidations early; immutable/versioned retention with lineage sufficient for deterministic replay. |
| 3 | Phase A baseline | Perp/spot CVD, OI/funding, book/depth, basis, liquidations, micro-price, reliability and VWAP features. |
| 4 | Phase B | Cross-venue divergence, spot/perp ratio, dependency engine, Hyperliquid contextual feed; platform-risk source controls. |
| 5 | Basic D1 shadow engine | As-of features using knowledge-time eligibility, evidence groups, initial regimes, decay, transparent weights, explicit outcome label contract, probability outputs and net-EV NO_TRADE gate in shadow mode. |
| 6 | Phase C collectors/context | Options, macro, FedWatch, events, ETF and on-chain based on license/cost. Historical-easy sources may compute later. |
| 7 | D2 risk & explanation | Risk recommendation, circuit breaker, factor contribution, LLM narrative, alerts and audit trace. |
| 8 | Validation & promotion | Walk-forward/out-of-sample under point-in-time universe, calibration against versioned label contracts, fee/spread/slippage/funding/impact-adjusted net EV, ensemble, live shadow, approval, registry and rollback. |



**SEQUENCING PRINCIPLE<br>Development may proceed A → B → basic D → C, but collection priority is historical recoverability. High-frequency order-book/trade/OI/funding ingredients and point-in-time universe snapshots begin early; slow official macro history can often be backfilled later. All historical joins obey available_at/knowledge_time, not hindsight.**

### 9.1 Production promotion gates

- Deterministic replay parity between live and historical feature generation, including event_time/available_at eligibility and point-in-time universe reconstruction.

- No look-ahead, provider-release leakage, survivorship or current-universe-only backtest bias; label_contract_version and universe snapshot are reproducible for every sample.

- Coverage and stale-data stress tests; venue outage/degraded mode produces expected NO-TRADE behaviour.

- Probability calibration acceptable overall and by regime/horizon under the explicit versioned Outcome/Label Contract; confidence is not just a score label.

- Walk-forward and true out-of-sample lift over simple baselines after maker/taker fees, spread, expected slippage, funding and liquidity/market-impact assumptions; actionable signals must show positive net EV above threshold.

- Shadow-live stability, alert validity window, contradiction handling and rollback drill pass.

- LLM boundary test: explanation cannot mutate decision payload or call execution tools.

## 10. Deferred, rejected or simplified proposals

| **Proposal** | **Status** | **Reason** | **Re-evaluation trigger** |
| --- | --- | --- | --- |
| Insurance fund as coin-direction input | Simplified / P3 | Slow and venue-systemic; keep in Platform Risk dashboard/source weighting. | Revisit only if stress changes show validated predictive value. |
| Google Trends / generic Fear & Greed | Deprioritized | Lagging/noisy and easy to double-count attention. | Use only if out-of-sample incremental lift survives market-data controls. |
| Generic social sentiment direction | Rejected for core | Narrative/noise/manipulation risk; direction must remain quantitative. | Attention–Participation Divergence may stay P2 with source-specific filters. |
| Proof-of-reserves as pair signal | Rejected for direction | Platform/source-risk information, not pair-level directional evidence. | Revisit as venue exclusion/weighting input only. |
| GMX and dYdX immediately | Deferred | Additional semantics/integration cost; Hyperliquid gives first DEX context. | Add after Hyperliquid value, coverage and normalization are validated. |
| Hyperliquid in Core-7 volume sum | Rejected | CEX/DEX venue semantics and market universes differ; blind sum obscures interpretation. | Keep separate; derive CEX–DEX divergence. |
| Certain ‘spoofing detector’ label | Rejected terminology | Public book data cannot establish intent. | Use Ephemeral Liquidity / Reliability measures. |
| Guaranteed dealer positioning from GEX | Rejected claim | Public chain supports estimated gamma concentration, not certain dealer net sign. | Improve only with validated positioning assumptions/data. |
| Full COT in realtime fusion | Rejected | Weekly, lagged positioning snapshot. | Keep P3 daily/weekly regime context. |
| Global M2 as intraday trigger | Rejected | Low frequency and structural, not 1m/5m causal timing. | Keep P3 structural liquidity regime. |
| LLM autonomous signal/override | Hard rejected | Non-determinism, hallucination and auditability risk. | No revisit before separate governance and proven bounded system; not Phase A–D. |
| Uncontrolled self-learning | Hard rejected | Silent production drift and feedback-loop risk. | Offline recalibration + validation + approval + rollback only. |
| Phase E execution | Reserved, not implemented | Current product is a signal provider; execution materially expands risk/scope. | Revisit only after stable calibrated shadow/live signal evidence. |
| 15–20 exchanges in V1 | Deferred | Marginal coverage may not justify normalization, reliability and maintenance cost. | Add venue only for measurable unique coverage/intelligence. |
| Own liquidation heatmap immediately | Deferred | Estimated zones require assumptions and validation; native actual liquidations are higher-certainty. | Research after baseline dataset and provider benchmark exist. |
| SHAP immediately | Deferred implementation | Meaningful only for a compatible trained model and stable feature pipeline. | Reserve XAI interface now; implement when model family is chosen. |
| TWAP as major independent signal | Simplified | Less informative than VWAP/anchored VWAP for this use. | Retain only as execution/reference context if later needed. |



## 11. Decision register — accepted architectural commitments

| **Decision** | **Status** | **Why retained** |
| --- | --- | --- |
| Phase 0 prerequisite | Accepted — mandatory | Signal correctness depends on freshness, sequence, coverage and temporal alignment. |
| Core-7 | Accepted | Binance, Bybit, OKX, Bitget, Gate.io, MEXC, KuCoin Futures; adapter-based and capability-aware. |
| Top-50 + buffer | Accepted | Dynamic active universe with hysteresis, health/coverage metadata and Top-100 capacity. |
| Spot vs Perp CVD | Accepted — high value | Separates spot demand from leveraged speculation; cross-flow divergence retained. |
| Micro-price | Accepted P1 | Entry timing/micro-confirmation, not medium-horizon predictor. |
| Ephemeral liquidity | Accepted with renamed scope | Measures reliability/persistence without manipulation-intent claim. |
| Hyperliquid | Accepted contextual | First external DEX derivatives source; separate CEX–DEX divergence role. |
| Signal decay | Accepted — essential | Feature/horizon-specific event-time half-life; stale evidence gated. |
| Regime transition | Accepted | Current regime plus calibrated transition probability with stability controls. |
| Independent evidence groups | Accepted | Prevents correlated metrics from inflating confidence. |
| Strategy ensemble | Accepted future D1 | Regime-aware model weights; testable alternative to one everything-model. |
| Options/on-chain/macro | Accepted as context | High value but cadence/asset/source limitations mean controlled P1–P3 weights. |
| FedWatch | Accepted P1/P2 | Market-implied policy repricing; official paid API and tier choice explicit. |
| Event circuit breaker | Accepted | Structured risk override rather than news-driven directional prediction. |
| LLM explanation-only | Accepted hard rule | Machine decision remains quantitative, versioned and auditable. |
| Offline learning loop | Accepted with governance | Outcome tracking and recalibration; no uncontrolled production self-modification. |
| Outcome / Probability Label Contract | Accepted — mandatory v1.2 | Defines exactly what LONG/SHORT/NO_TRADE probability means per horizon; enables valid calibration and reproducible labels. |
| Knowledge-time temporal contract | Accepted — mandatory v1.2 | available_at prevents provider-release/look-ahead leakage; event_time and received_at retain market-age and ingestion-latency semantics. |
| Transaction Cost & Net-EV Gate | Accepted — mandatory v1.2 | High directional probability is not actionable if fees/spread/slippage/funding/impact consume the edge; failed gate becomes NO_TRADE. |
| Funding interval normalization | Accepted — mandatory v1.2 | Cross-venue funding rates are comparable only on a declared common time basis while preserving native rate/interval. |
| Point-in-time universe & retention | Accepted — mandatory v1.2 | Historical Top-50/rank/coverage and full data→feature→signal→outcome lineage prevent survivorship bias and enable deterministic audit/replay. |
| CCXT role | Accepted — explicit | ccxt.async_support handles concurrent Core-7 REST discovery/normalization/capability/turnover; native WS/validated CCXT Pro handles sequence-sensitive high-frequency streams. |
| Redis cache boundary | Accepted — mandatory | Redis is shared realtime/transient state only; persistent historical/raw/training/signal-outcome authority remains outside Redis. |
| Model selection gate | Accepted | No model family locked before data validation; candidate families compete on calibration, OOS lift, latency, stability, interpretability and retraining cost. |
| Minimum regime coverage | Accepted — promotion gate | Threshold/model promotion requires materially diverse bull/bear/range/high-vol/low-vol/liquidation/macro-shock/BTC-led/alt-rotation coverage. |
| Event-risk governance | Accepted | Tiered sources, event lineage, classifier audit and false-breaker/missed-event metrics required. |
| Venue degraded-mode policy | Accepted — mandatory | Signal state depends on liquidity/notional coverage and reference-venue health, not simple venue count. |
| Compliance boundary | Accepted pre-launch | Commercial/public launch requires jurisdiction, advice classification, data-license, disclosure, privacy/retention, terms and marketing-claim review. |



### 11.1 Master ownership and change control

- এই DOCX Version 1.3.1-ই final master blueprint baseline; future change decision register-এ date, reason, evidence এবং affected phase সহ versioned amendment হিসেবে যোগ হবে।

- Priority change বা new source production dependency করার আগে capability/license/cost audit এবং measurable signal-lift hypothesis দরকার।

- Phase A–D-এর scope থেকে auto-execution আলাদা থাকবে।

- Architecture diagrams, schemas and implementation tickets এই master-এর rules contradict করতে পারবে না; conflict হলে master decision review হবে।

## 12. Official source references used for verification

- [CCXT Manual — exchange classes, async Python and unified API](https://github.com/ccxt/ccxt/wiki/manual)

- [Bybit V5 WebSocket Orderbook — snapshot/delta/update IDs/sequence](https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook)

- [Hyperliquid WebSocket Subscriptions — markPx/funding/openInterest context](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions)

- [Hyperliquid Info Endpoint — perpetual market context](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint/perpetuals)

- [Deribit Public Ticker — options mark IV and Greeks](https://docs.deribit.com/api-reference/market-data/public-ticker)

- [OKX API Guide — open interest, options market data, mark/funding and public channels](https://www.okx.com/docs-v5/en/)

- [CME FedWatch API — REST, paid EOD/realtime tiers and history](https://www.cmegroup.com/market-data/market-data-api/fedwatch-api.html)

- [CFTC Commitments of Traders — weekly positioning and public data](https://www.cftc.gov/MarketReports/CommitmentsofTraders/index.htm)

- [FRED U.S. 10-Year Treasury Constant Maturity Rate](https://fred.stlouisfed.org/series/DGS10)

- [FRED M2 Money Stock](https://fred.stlouisfed.org/series/M2SL)

- [FRED CBOE Volatility Index](https://fred.stlouisfed.org/series/VIXCLS)

Source note: source documentation confirms availability and semantics at review time; production still requires a pinned-version capability audit, licensing review and ongoing health monitoring. Version 1.2 additionally requires explicit label, knowledge-time, funding-normalization, net-EV and point-in-time-universe contracts before production promotion. Version 1.3 bootstrap verification additionally confirms public CCXT async support, Bybit historical kline/recent-trade access, public Polymarket/Kalshi market-data access, official SEC/CFTC release feeds, Etherscan free-tier limits and Dune plan/rate-limit constraints as time-sensitive capabilities to re-audit before production.

## 13. Version 1.3 — Production Readiness, Runtime & Governance Contracts

Version 1.3 Phase A–D feature architecture পরিবর্তন করে না। এটি v1.2-এর accepted design-কে বাস্তব deployment, model promotion, event governance, degraded-mode, runtime cache এবং pre-launch compliance boundary দিয়ে complete করে।

### 13.1 Deployment Scale & Resource Assumptions

| **Assumption** | **Master rule** |
| --- | --- |
| Baseline team | Architecture must remain implementable by a single developer/small team in staged delivery; institutional-grade breadth is a target, not a requirement to activate every source on day one. |
| Development vs production | Local/dev may use reduced universe, reduced WS depth and mocked/recorded feeds; production requires monitored collectors, persistent storage, Redis shared state, alerting and recovery. |
| Universe target | Top-50 full-depth active universe; Top-51–75 buffer; infrastructure planned for at least Top-100 analyzed capacity without pair-specific code. |
| Refresh classes | Universe/ranking and slower derivatives metrics may refresh on minute-scale; trades/order-book/ticker streams that need microstructure fidelity remain WebSocket/event-driven. |
| Storage assumption | Raw high-frequency data growth must be measured before production. Retention tiers may separate hot recent data, warm normalized data and compacted/archive data; immutable/versioned replayability remains mandatory. |
| Paid sources | FedWatch, licensed macro/on-chain/news feeds are capability/cost-gated. Core signal must degrade gracefully when optional paid context is absent. |
| Scale-up trigger | Increase venues, pair count, depth or paid-source spend only when measured coverage/signal-lift justifies compute, storage, network and maintenance cost. |

### 13.2 Model Selection & Promotion Framework

No single model family is hard-locked before real feature distributions, missingness, latency and historical label coverage are measured. A simple calibrated baseline is mandatory before a more complex model can claim improvement.

| **Candidate family** | **Examples** | **Promotion rationale** |
| --- | --- | --- |
| Baseline statistical | Logistic regression / transparent score model | Calibration baseline, interpretability, low latency. |
| Tabular ML | XGBoost / LightGBM / CatBoost or equivalent | Strong nonlinear baseline for engineered features; compare calibration and stability. |
| Sequence models | Temporal CNN / LSTM-GRU / transformer-style temporal model | Only if sequence information produces robust incremental OOS lift after higher data/latency cost. |
| Regime ensemble | Trend / breakout / momentum / mean-reversion / squeeze / liquidation-reversal specialists | Regime-aware weighting; each specialist must outperform appropriate simple baseline in its intended regime. |

Promotion criteria: probability calibration (including Brier/log-loss/ECE), walk-forward/OOS net-EV lift after costs, latency budget, regime stability, interpretability/auditability, data requirement, retraining cost, failure behaviour and rollback readiness.

### 13.3 Minimum Validation & Regime-Coverage Contract

Calendar length alone is not sufficient. A threshold, decay parameter, dwell-time rule, model or ensemble weight cannot be promoted merely because it performs well over one long but homogeneous market period.

- Sustained bull trend

- Sustained bear trend

- Range/sideways

- High-volatility regime

- Low-volatility/compression regime

- Liquidation cascade / forced-flow episode

- Macro shock / major scheduled-event window

- BTC-led broad market move

- Altcoin rotation / relative-strength regime

Master rule: promotion requires materially diverse regime coverage plus true walk-forward/out-of-sample evidence. Exact minimum sample counts are determined after label frequency and horizon are known; insufficient regime evidence keeps the component in shadow/research status.

### 13.4 Event Risk Governance & Audit

Event Risk Classifier is a risk-control system, not a directional news-trading engine. Critical circuit-breakers require source lineage and auditability.

| **Area** | **Rule** |
| --- | --- |
| Source tiers | Master taxonomy: Tier 0 = direct official source (exchange/protocol/company/regulator/government); Tier 1 = official regulator/government release feeds used as structured authority; Tier 2 = verified structured broad-news discovery / trusted financial newswire; Tier 3 = verified secondary crypto/financial media. Tier 2/3 discovery cannot by itself trigger a critical circuit breaker without Tier 0/1 confirmation or corroboration under the event policy. Social posts alone cannot trigger a critical breaker. |
| Event record | event_id, source, source_tier, headline/reference, first_seen_at, confirmed_at, affected_assets, market_scope, severity, classifier_confidence, reason, final_action, resolution/retraction state. |
| Audit metrics | False circuit breaker, missed major event, late detection, wrong asset mapping, wrong severity, duplicate event, retraction/correction handling. |
| Action policy | Normal = no override; high severity = confidence/size penalty; critical = new-trade freeze/NO_TRADE. Any override is traceable to event_id. |

### 13.5 Venue Failure & Degraded-Mode Policy

Degraded-mode decisions use eligible liquidity/notional coverage and venue role, not raw venue count. Losing a major reference venue is not equivalent to losing a small venue.

| **State** | **Condition** | **Action** |
| --- | --- | --- |
| NORMAL | Coverage above configured normal threshold; reference venues healthy; no material cross-venue disagreement. | Normal signal rules. |
| DEGRADED | Coverage reduced or one important venue unavailable, but robust composite/reference remains valid. | Quality/confidence penalty; exclude bad venue; alert source-health state. |
| SUPPRESS CROSS-VENUE | Coverage below cross-market evidence floor or major venue disagreement cannot be resolved. | Do not use affected cross-venue evidence group; dependent signals suppressed. |
| NO_TRADE | Multiple critical feeds unavailable, price reference cannot be trusted, temporal/data integrity fails, or critical evidence floor is breached. | No new signal/trade recommendation until recovery. |

Thresholds are configured from observed notional/liquidity coverage, uptime and source importance, then validated in outage simulations. Automatic quarantine/recovery requires hysteresis to avoid venue flapping.

### 13.6 Runtime Integration Boundary — CCXT, Native WebSockets & Redis

CCXT/ccxt.async_support role: concurrent Core-7 REST market discovery, market metadata/capability discovery, symbol/contract normalization, ticker/24h quote-turnover collection and adapter standardization. It is the common REST abstraction layer, not a guarantee that every venue exposes identical semantics.

High-frequency streaming role: trades, order-book deltas, sequence-sensitive tickers and other feeds that require venue-specific replay/recovery use native exchange WebSockets or a separately validated CCXT Pro implementation. Sequence integrity remains a Phase 0 requirement.

Redis role: fast transient/shared realtime state used by collectors, scanners, signal services and frontend processes. Persistent truth lives elsewhere.

| **Boundary** | **Rule** |
| --- | --- |
| Use Redis | Top-50/Top-100 universe and buffer; gainers/losers/volume leaders; source/exchange health; latest normalized market snapshot; latest feature snapshot; latest signal state; current regime/status; short-lived coordination/state where appropriate. |
| Do NOT use Redis as | Authoritative historical database; immutable raw archive; model-training feature store of record; permanent signal/outcome journal; sole audit/replay store. |
| TTL/invalidation | Each key family has explicit TTL/stale policy. Expired/stale values become unavailable and must not silently masquerade as current data. |
| Persistence boundary | Versioned raw/normalized/features/signals/outcomes/universe history are written to persistent replayable storage; Redis can cache the latest projection of that state. |

### 13.7 Compliance Boundary & Pre-Launch Review

The technical blueprint defines a signal/research system, not legal status. Before public or commercial launch, a jurisdiction-specific review is mandatory. This section is a governance gate, not legal advice.

- Product classification: research/signal service vs regulated investment-advice or other local category.

- Risk disclosures and performance-claim methodology; no “guaranteed profit” or unsupported accuracy claims.

- Market-data/news/on-chain redistribution, storage and commercial-use licenses.

- User terms, limitation-of-liability language and jurisdiction restrictions where required.

- Privacy, account/alert data handling and retention/deletion policy.

- Marketing claims, backtest presentation, simulated-vs-live performance distinction and conflict disclosures.

### 13.8 v1.3.1 Freeze Rule

Version 1.3.1 is the final master baseline for the current planning cycle. Further changes should require one of: verified source-capability change, demonstrated implementation constraint, measured out-of-sample signal lift, material regulatory/licensing requirement, or a documented failure found in replay/shadow production. New indicators are not added merely because they sound sophisticated.

**FINAL MASTER BLUEPRINT • Version 1.3.1 • Production-readiness contracts integrated**

## 14. Version 1.3.1 — Verified Bootstrap & Model Implementation Decisions

এই section নতুন signal feature যোগ করে না; accepted architecture কীভাবে ছোট টিম/একক developer কম খরচে bootstrap করবে তা নির্ধারণ করে। Production dependency হওয়ার আগে প্রতিটি source-এর capability, terms, retention, redistribution rights এবং reliability Phase 0 audit পাস করবে।

### 14.1 Initial Model Family — Gradient-Boosted Trees First

| **Decision** | **Master rule** |
| --- | --- |
| Preferred first production candidate | LightGBM / XGBoost / CatBoost family, plus a simple logistic/rule baseline for comparison. |
| Why accepted | A–C থেকে তৈরি CVD, OI, funding, basis, liquidity, regime ও macro features মূলত structured/tabular; boosted trees small-team friendly, CPU-capable, fast to iterate and relatively explainable. |
| Probability calibration | Use disjoint calibration data with sigmoid/Platt or isotonic calibration; isotonic only when calibration sample size is sufficient. Track Brier score, log loss and ECE by horizon/regime. |
| Deep learning | LSTM/GRU/temporal Transformer is deferred. Promote only if a walk-forward/OOS experiment shows material net-EV and calibration improvement after extra latency, data and maintenance cost. |
| No hard vendor lock | LightGBM/XGBoost/CatBoost are candidates, not permanent truth. Final winner is selected by calibrated OOS performance, latency, stability, explainability and operational cost. |

### 14.2 Data-Driven Threshold & Hyperparameter Calibration

| **Parameter** | **Accepted calibration rule** |
| --- | --- |
| Historical bootstrap | Use exchange-native historical endpoints/official archives where available for klines, mark/index data, funding/OI and trades. Never assume identical history depth across venues; capability registry records actual retention. |
| Barrier construction | Start with volatility-adaptive barrier candidates (ATR and/or realized-volatility multiples) rather than arbitrary fixed percentages. Triple-barrier is the initial/default implementation candidate under the existing Outcome/Probability Label Contract. The mandatory contract is versioned, mutually exclusive outcome semantics; the exact barrier formula may change only through validated, versioned promotion. |
| Signal decay | Initialize feature-family half-life from empirical predictive decay/correlation-to-outcome tests using time-series cross-validation. λ/half-life remains horizon- and regime-specific and must pass OOS validation. |
| Net-EV threshold | Estimate exchange-specific round-trip maker/taker fees + spread + expected slippage + funding + market-impact allowance. Trade only when expected payoff clears estimated costs plus a validated safety margin. |
| Safety margin | A 1.5× cost margin may be tested as an initial research hypothesis, but it is NOT a fixed master threshold; optimize and validate without leakage/overfit. |

### 14.3 Event Risk — Free-First Source Hierarchy & Classifier

### Consistency rule: the Tier 0–3 labels below are the master source-tier taxonomy used by Section 13.4 event records and runtime policy.

Initial classifier is deterministic/rule-based first; a local/open model may be evaluated later. Paid LLM classification is not required for bootstrap.

| **Source tier** | **Use rule** |
| --- | --- |
| Tier 0 — Direct official source | Exchange official announcements/status endpoints where documented; protocol/company security advisories; direct regulator/government releases. Highest authority for venue-specific or regulatory facts. |
| Tier 1 — Official regulators | SEC press releases/RSS and CFTC press releases/RSS for U.S. regulatory/enforcement events. |
| Tier 2 — Structured broad-news discovery | GDELT or another verified broad-news dataset may be used for discovery/coverage after API and terms verification; it cannot by itself trigger a critical circuit breaker without confirmation. |
| Tier 3 — Crypto media | CoinDesk/The Block/CoinTelegraph or similar media can be secondary discovery only after feed/API/terms are verified. They are not authoritative override sources by default. |
| Audit | Persist event_id/source_url-or-provider-id, first_seen_at, confirmed_at, affected assets, severity, classifier confidence, action, later correction/retraction; track false breaker, missed event, late detection, wrong asset mapping and wrong severity. |

### 14.4 Venue-Level Circuit Breaker — Explicit Runtime Behaviour

| **Control** | **Policy** |
| --- | --- |
| Heartbeat | Per venue: WebSocket heartbeat, REST success rate, latency, sequence gaps, stale ratio and error-rate telemetry. |
| Auto quarantine | Threshold breach can down-weight or temporarily exclude only the affected venue; system continues when remaining eligible notional/liquidity coverage is sufficient. |
| Recovery | Require health persistence/hysteresis before restoring normal weight; avoid rapid venue flapping. |
| Coverage logic | 5 healthy venues can be enough or not enough depending on which venues and how much eligible notional/depth they represent. Decisions use coverage, not raw count. |
| Hard stop | If critical reference coverage falls below validated floor, cross-venue disagreement becomes extreme, or multiple major venues are unavailable, affected signal groups are suppressed and final decision may become NO_TRADE. |

### 14.5 Phase C — Free/Bootstrap Alternatives (Semantics Must Stay Separate)

| **Context** | **v1.3 rule** |
| --- | --- |
| Fed expectations | CME FedWatch remains the canonical futures-implied source when licensed. Polymarket and Kalshi public market-data APIs may provide separately labelled prediction-market-implied Fed expectations when a relevant liquid market exists. Never relabel them as “CME FedWatch probability”. |
| US10Y / VIX / eligible macro series | Use official FRED series where suitable. Other DXY/Gold/Nasdaq sources remain provider-selection items until reliability, terms and redistribution are verified; unofficial convenience feeds may be research-only. |
| EVM/on-chain bootstrap | Etherscan free tier is usable for selected-chain queries subject to current documented limits; do not build high-frequency whale intelligence around free-tier assumptions. |
| Dune | Useful for research/prototyping and slower on-chain queries, but current plan/credit/rate-limit rules must be checked before automated production dependency. Treat as controlled P2 source, not guaranteed free production infrastructure. |
| BTC public chain APIs / Blockscout / other explorers | Candidate bootstrap sources only after official API, rate limits, data semantics and commercial/redistribution terms are verified. Do not hard-code into the master solely because access appears free. |
| General rule | Free-first is a cost strategy, not a data-quality exemption. If a free source fails coverage/latency/label-quality requirements, the feature stays degraded/disabled until a better source is justified. |

### 14.6 CCXT + Redis — Final Runtime Placement

CCXT/ccxt.async_support is the concurrent Core-7 REST abstraction for load_markets/capability discovery, normalized market metadata, symbol/contract filtering, tickers/24h turnover and selected non-sequence-sensitive REST data. Exchange objects are reused and rate limits respected. Sequence-sensitive high-frequency trades/order-book streams use native WebSockets or a separately validated CCXT Pro path.

Redis is the transient shared realtime state/cache layer: Top-50/Top-100 universe, gainers/losers/volume leaders, source/venue health, latest normalized market snapshot, latest feature snapshot, current regime/status and latest signal state. Redis TTL/freshness is part of Phase 0. Redis is NOT the authoritative raw archive, historical database, model-training store or permanent signal/outcome ledger; those require durable versioned storage.

### 14.7 Resource/Budget Interpretation

V1.3 is designed to start with one developer/small team and a free-first data strategy, but the architecture remains institutional-grade. Phase A/B should avoid paid vendors where public exchange APIs are sufficient. Phase C paid feeds are optional until a measured OOS signal-lift/cost case is demonstrated. Resource growth is driven first by WebSocket fan-out, raw retention, order-book depth and backtest/replay storage—not by the gradient-boosted model itself.

**v1.3.1 FINALIZATION NOTE: Latest free/bootstrap source choices are deliberately labelled by semantics and maturity; “free” never overrides Phase 0 quality, licensing, capability or retention gates.**

Final master blueprint v1.3  |  11 August 2026

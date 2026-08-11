# P0-RUNTIME-1D Offline Shadow Parity Corpus

- Status: implemented and locally verified
- Date: 2026-08-11
- Corpus schema: `1.0`
- Corpus version: `1.0`
- Structured report schema: `1.0`
- Fixture origin: deterministic synthetic market data
- Runtime authority: unchanged

## Purpose

This ticket extends the single-case P0-RUNTIME-1C proof into a deterministic,
offline corpus and a reusable canonical-regression gate. It broadens semantic
coverage without adding network, scanner, database, cache, or runtime-state
behavior.

The gate protects the approved canonical adapter and comparison behavior from
regression. It does not authorize scanner migration or claim production
readiness.

## Corpus contract

Each UTF-8 JSON file declares:

- `schema_version`;
- `corpus_version`;
- one `fixture_kind`;
- a non-empty case list.

Every case provides explicit fixture identity, synthetic provenance, metric,
venue symbol, market type, base and quote assets, interval where applicable,
raw Binance-style payload, aware `received_at`, aware `as_of`, source
observation identity where required, and semantic expectations.

Expected properties are intentionally high-level: canonical-regression count,
legacy-risk presence, completion state, and migration gate. The fixture files
do not copy implementation-generated field reports as golden output.

The loader fails closed on malformed JSON, unknown schema, missing or unknown
fields, duplicate fixture identity, conflicting instrument metadata, invalid
metric, invalid or naive timestamp, inconsistent temporal input, and
kind-specific metadata mismatch. Cases are immutable typed objects and are
sorted by fixture ID.

## Fixture inventory and diversity

The corpus contains 16 cases:

- 6 finalized klines;
- 4 open/in-progress klines;
- 6 rolling 24-hour tickers.

Explicit instruments are BTCUSDT, ETHUSDT, XRPUSDT, SHIBUSDT, SOLUSDT, and
DOGEUSDT, all synthetic Binance perpetual identities with explicit base and
USDT quote assets.

The cases cover:

- prices above 60,000;
- medium prices near 2,500 and 150;
- sub-dollar prices;
- eight-decimal small prices;
- one 19-decimal source value;
- base quantities from 0.000001 to 5,000,000,000,000;
- zero and very large trade-count boundaries;
- small-quantity/high-price and large-quantity/small-price combinations;
- receipt exactly at a final boundary and materially after close;
- aware non-UTC offsets canonicalized to UTC;
- 1m, 5m, 15m, and 1h open intervals;
- positive, negative, and zero ticker changes.

## Finalized-kline coverage

Six finalized cases produced 156 comparisons:

- exact parity: 6;
- numeric equivalence: 71;
- expected semantic differences: 78;
- legacy risks: 1;
- canonical regressions: 0;
- not comparable: 0.

Every case emits `is_final = true`. OHLCV, quote volume, trade count,
taker-buy volumes, and timestamp meaning remain comparable. Completion,
instrument, units, and knowledge-time metadata remain explicit.

The single finalized legacy risk is deliberate: the XRP close source fact
`0.1234567890123456789` cannot be retained by the legacy float conversion.
The canonical Decimal-backed value matches the source, so the comparator
correctly reports a source-proven legacy precision loss rather than weakening
comparison tolerance.

All finalized cases have zero canonical regressions. Their canonical
`available_at` values are no earlier than both close time and receipt time.

## Open/in-progress-kline coverage

Four open cases produced 104 comparisons:

- exact parity: 4;
- numeric equivalence: 48;
- expected semantic differences: 48;
- legacy risks: 4;
- canonical regressions: 0;
- not comparable: 0.

Every canonical case emits `is_final = false` and acquisition-safe
`available_at`. Shared legacy OHLCV remains numerically comparable. Each case
retains the known independent legacy risk because the legacy parser exposes the
row without a completion or eligibility concept.

The risk is not relabelled as canonical regression and does not fail the narrow
canonical-regression gate.

## Ticker coverage

Six ticker cases produced 204 comparisons:

- exact parity: 6;
- numeric equivalence: 96;
- expected semantic differences: 102;
- legacy risks: 0;
- canonical regressions: 0;
- not comparable: 0.

The cases cover positive, negative, and zero price and percentage changes,
different price/volume scales, large trade counts, stable rolling-window times,
and explicit base-versus-quote volume units.

Every report retains `rolling-24-hour`. No case is interpreted as a
calendar-day return, historical 24-hour candle, or historical Top Movers
candle source.

## Precision stress strategy

The corpus does not introduce approximate tolerance. It exercises:

- scientific notation from a legacy float whose Decimal meaning is still
  equal to the source;
- a 19-decimal source value that proves meaningful legacy float loss;
- very small prices and quantities;
- large base quantities, quote notionals, and trade counts.

This preserves the P0-RUNTIME-1C rule: representational difference may be
numeric equivalence, while source-proven precision loss is a legacy risk.

## Runner and aggregate report

The runner constructs one explicit static instrument resolver, uses the
existing Binance shadow adapter, obtains canonical `EvidenceEnvelope` values,
and delegates every field comparison to P0-RUNTIME-1C. No parity classification
logic is duplicated.

The structured corpus report includes schema and corpus versions, ordered
fixture reports, aggregate and per-metric counts, expectation failures, the
canonical-regression gate, and migration review state.

Actual aggregate result:

- fixtures: 16;
- comparisons: 464;
- exact parity: 16;
- numeric equivalence: 215;
- expected semantic differences: 228;
- legacy risks: 5;
- canonical regressions: 0;
- not comparable: 0.

Per-metric totals:

- klines: 10 fixtures, 260 comparisons, 5 legacy risks, 0 regressions;
- ticker_24hr: 6 fixtures, 204 comparisons, 0 risks, 0 regressions.

Risk fixture identities are deterministic: one precision-loss finalized case
and all four open cases. The canonical-regression fixture list is empty.

## Canonical-regression CI gate

The narrow gate is:

- `pass` when canonical-regression count is zero;
- `fail` when canonical-regression count is non-zero.

The valid corpus result is `pass`. A reusable assertion returns the report on
pass and raises a focused error listing failing fixture identities on failure.

One controlled test-only evidence transformation changes a canonical close
while leaving the source fixture and legacy value intact. The affected record
becomes `canonical_regression`, the fixture identity is surfaced, and the gate
becomes `fail`. Other fixture reports and source bytes remain unchanged.

## Migration review state

Migration review reuses the existing P0-RUNTIME-1C semantics:

- canonical regression: `blocked`;
- no canonical regression but legacy risk: `review_required`;
- neither: `parity_acceptable`.

The valid corpus migration state is `review_required` because the four
open-candle risks and one precision-loss risk remain visible. This does not
contradict the passing canonical-regression gate: the two assessments answer
different questions.

## Determinism proof

The loader and report use explicit file paths relative to the module, stable
fixture sorting, explicit IDs, aware timestamps, compact stable raw bytes,
stable report ordering, and sorted JSON keys. There is no wall clock, random
identity, process-local sequence, or machine-local timezone input.

Repeated complete runs produce byte-identical JSON. Separate subprocess runs
with different timezone environment values produce the same report digest.
Reports remain in memory unless a caller explicitly handles the returned JSON.

## Fixture safety

All fixtures are labelled synthetic and contain only public-style market data.
They contain no credentials, API keys, authorization values, user data, private
endpoints, or secrets. They validate deterministic semantics and do not claim
to detect live provider drift.

## Limitations and authority statement

The corpus covers only repository-supported Binance public REST klines and
rolling tickers. It does not prove live transport ordering, reconnect,
rate-limit behavior, provider schema drift, runtime publication, or scanner
compatibility. The disposable real Redis integration remains separately
unverified.

No scanner authority changed. P0-RUNTIME-1D modifies no existing parity,
adapter, pipeline, processor, domain, storage, cache, database, transport, or
scanner module. It creates no database table, cache entry, hosted CI workflow,
commit, or push. Phase 0 is not declared frozen.

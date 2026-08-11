# P0-RUNTIME-1C Shadow Parity Harness

- Status: implemented and locally verified
- Date: 2026-08-11
- Report schema: `1.0`
- Scope: fixture-driven audit evidence only
- Runtime authority: unchanged

## 1. Purpose

The harness compares deterministic source facts exposed by the existing legacy
Binance transformation path with the normalized output of the canonical shadow
adapter. It makes migration differences explicit before any scanner consumer is
switched. It does not require equality where Phase-0 deliberately adds safer
semantics.

The report is review evidence, not scanner-switch authorization. It performs no
network access, database writes, runtime-state writes, or automatic report
persistence.

## 2. Compared paths

For a kline fixture, the same local Binance-style row follows two paths:

1. `backend.data.processor.klines_to_dataframe`, which is the actual existing
   legacy parser used by `MarketDataProcessor.process`;
2. the already-normalized `EvidenceEnvelope` emitted from the Binance public
   REST shadow adapter.

For a ticker fixture, the legacy path is limited to the deterministic portion
of current acquisition behavior. `BinanceClient.ticker_24hr` returns the REST
dictionary unchanged, and current consumers convert selected dictionary fields
to floats. The harness performs that same local conversion over supplied
fixture data. It never constructs a client or calls the transport.

The parity module does not import the Binance client, REST transport, scanner,
storage, cache, or shadow adapter. Tests create canonical envelopes outside the
harness and supply them as inputs.

## 3. Classification definitions

Each `ParityRecord` contains fixture and observation identity, metric, symbol,
field, deterministic JSON representations, a classification, a stable reason
code, an optional decimal delta, and optional audit notes.

- `exact_parity`: type, deterministic representation, and comparison meaning
  are identical.
- `numerically_equivalent`: representation differs, but deliberate Decimal or
  UTC comparison proves equal meaning.
- `expected_semantic_difference`: the canonical contract intentionally makes
  previously implicit metadata explicit.
- `legacy_risk`: the fixture proves legacy ambiguity or loss while canonical
  output matches the source and approved contract.
- `canonical_regression`: the fixture proves canonical output contradicts a
  source fact or approved shared contract.
- `not_comparable`: no justified shared semantic comparison or source
  authority exists.

Reason codes are enums, not free-text explanations. They include identity,
numeric, UTC, unit, knowledge-time, completion, rolling-window, absent-field,
non-finite, and mismatch cases. Notes supplement but never replace the reason
code.

## 4. Numeric comparison semantics

Canonical quantities remain Decimal-backed strings. Legacy DataFrame or ticker
values originate as floats. The comparison converts the stable textual form of
a legacy float with `Decimal(str(value))`; it does not convert the canonical
Decimal to float and does not make binary floating-point output authoritative.

Equal Decimal meaning with different representations is
`numerically_equivalent`, normally with reason
`decimal_float_equivalence`. An actual mismatch is attributed only when the
caller supplies the original source fact:

- legacy equals the source and canonical differs: `canonical_regression`;
- canonical equals the source and legacy differs: `legacy_risk`;
- source authority absent or inconclusive: `not_comparable`.

NaN, positive or negative infinity, and booleans are never numeric parity.
Float-origin precision remains limited to the float's stable text. A test with
more source precision than the legacy float can retain classifies that loss as
a legacy risk.

## 5. Timestamp and knowledge-time semantics

Legacy kline timestamps are integer milliseconds. The legacy parser preserves
`open_time` and `close_time` as `int64` and aliases `timestamp` to
`open_time`. Canonical values use aware UTC strings and an aware UTC evidence
envelope.

The harness converts epoch milliseconds exactly with integer division and a UTC
epoch. Equivalent instant meaning is `numerically_equivalent` with reason
`utc_representation_equivalence`. A source-proven instant mismatch is a
`canonical_regression` stop signal.

Shared event-time meaning is assessed separately from additional canonical
`available_at` and `received_at` fields. The legacy parser has no knowledge-time
fields, so their presence is an `expected_semantic_difference`, not a canonical
regression. The harness never removes those fields to make outputs appear equal.

## 6. Ticker rolling-window distinction

The ticker fixture is explicitly `ticker_24hr` with canonical
`window_semantics = rolling-24-hour`. This is a rolling Binance 24-hour snapshot.
It is not a historical 24-hour candle, a calendar-day return, or the historical
candle source for timeframe Top Movers.

The visible semantic label is an expected difference because legacy consumers
identify the endpoint in code but do not carry explicit window metadata in their
numeric projections.

## 7. Finalized-kline findings

The deterministic finalized fixture produced 26 field-level comparisons:

- exact parity: 1;
- numeric equivalence: 12;
- expected semantic differences: 13;
- legacy risks: 0;
- canonical regressions: 0;
- not comparable: 0;
- migration gate: `parity_acceptable`.

OHLC, base volume, quote volume, trade count, taker-buy volumes, open time,
close time, and event time have matching numeric or instant meaning. Canonical
completion, unit, instrument, `available_at`, and `received_at` metadata remain
visible as expected semantic differences. Final `available_at` is not earlier
than the candle close or collector receipt justified by the approved adapter.

## 8. Open/in-progress-kline findings

The deterministic open fixture also produced 26 comparisons:

- exact parity: 1;
- numeric equivalence: 12;
- expected semantic differences: 12;
- legacy risks: 1;
- canonical regressions: 0;
- not comparable: 0;
- migration gate: `review_required`.

The actual legacy parser accepts and exposes the open row with normal OHLCV
values. It has no completion field. The canonical adapter explicitly emits
`is_final = false`, uses the injected receipt time as current knowledge time,
and assigns quality `0.0`; P0-RUNTIME-1B therefore keeps it durable for audit
but suppresses it from runtime publication.

Shared numeric facts still match. The completion comparison alone is
`legacy_risk` with reason `open_candle_completion_difference`, preventing an
overall numeric match from hiding the temporal eligibility ambiguity.

## 9. Legacy risks discovered

One fixture-proven risk was found: open-candle completion ambiguity.

- Affected semantic: completion and runtime eligibility.
- Legacy behavior: parses the row without an explicit completion or
  eligibility flag.
- Canonical behavior: emits `is_final = false` and keeps the open candle
  audit-only with quality `0.0`.
- Migration implication: any future compatibility adapter must preserve
  canonical completion eligibility; raw OHLCV parity alone is insufficient.

The generic numeric comparator also proves that a legacy float may lose source
precision. That edge-case test is a comparator contract test, not a finding in
the selected valid Binance kline or ticker fixtures.

No legacy code was changed to address either observation.

## 10. Canonical regressions discovered

No canonical regression was produced by the valid finalized-kline,
open-kline, or ticker fixtures.

The test suite independently proves the stop rule: a deliberately incorrect
canonical numeric or timestamp value that contradicts the supplied source fact
is classified `canonical_regression`, and the migration gate becomes `blocked`.
No approved contract or P0-RUNTIME-1B code is modified in response by this
ticket.

## 11. Parity summary and migration-gate meaning

The three valid fixture reports contain 86 comparisons in total:

- exact parity: 3;
- numeric equivalence: 40;
- expected semantic differences: 42;
- legacy risks: 1;
- canonical regressions: 0;
- not comparable: 0.

Each report deterministically aggregates classification and reason-code counts.
Gate evaluation is:

1. `blocked` when at least one canonical regression exists;
2. `review_required` when no canonical regression exists but a legacy risk does;
3. `parity_acceptable` when remaining results are exact, numerically equal,
   expected semantic differences, or understood non-comparability.

`parity_acceptable` means only that the fixture contains no canonical
regression. It is not approval to switch a scanner, feature, or decision-engine
consumer. The combined fixture evidence remains review-required because the
open-candle legacy risk is intentional and visible.

## 12. Deterministic report projection and limitations

`ParityReport.to_dict()` and `to_json()` produce a JSON-compatible projection
with schema version, fixture identity, metric, ordered comparison records,
summary, reason-code counts, and migration gate. Records are sorted by stable
machine fields. Representations use canonical JSON text and never arbitrary
Python `repr()` output. Repeated fixture execution produces identical JSON.

Limitations:

- the harness covers only current repository-supported Binance public REST
  `klines` and `ticker_24hr` semantics;
- it does not call or validate live Binance transport behavior;
- ticker comparison is limited to deterministic dictionary-to-consumer
  semantics and does not refactor the transport boundary;
- fixture evidence cannot establish live ordering, reconnect, rate-limit, or
  real-provider drift behavior;
- one open-candle fixture demonstrates the risk class but does not calibrate a
  production threshold;
- the opt-in real Redis restart/rebuild gate remains outside this ticket.

## 13. Authority statement

Scanner authority has **not** changed. The realtime scanner, pair processor,
legacy processor, Binance client/REST/WebSocket modules, shadow adapter,
ingestion pipeline, domain contracts, storage implementation, cache, and legacy
databases are unchanged by P0-RUNTIME-1C. No consumer uses the parity report at
runtime, and no report is automatically persisted.

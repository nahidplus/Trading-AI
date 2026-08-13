# ADR-002: Source-Native Unknown-Unit Evidence Policy

- Status: Approved
- Date: 2026-08-12
- Scope: Domain/data-policy decision for source-native unknown-unit evidence, applied first to Binance Open Interest. No code changes accompany this decision.

## Context

- Binance USD-M Open Interest units are not officially declared. The exchangeInfo market-data documentation does not document `contractSize` for USD-M symbols, and the official openInterest documentation describes the value only as "Open Interest." without a unit.
- `contractSize` conversion is therefore not an approved fact; OI cannot legitimately be converted to contracts, base-asset quantity, or quote notional.
- An unknown unit must not be converted into a false canonical unit.
- The existing `CanonicalUnit` system requires known semantics: every `UnitKind` carries explicit asset/instrument/period context, and attaching any `UnitKind` to OI would assert a semantic that has not been established.
- Core principle: **unknown unit != dimensionless unit**. A dimensionless unit asserts "this quantity has no dimension"; an unknown unit makes no assertion at all.
- Established foundation (previously reviewed and accepted): the OI adapter and shadow transport capture and preserve exact source values; capability `open_interest` remains UNSUPPORTED; `backend/domain/oi_policy.py` (`OI_FEATURE_POLICY_SCHEMA_VERSION` 1.0) codifies the analytical allowlist/denylist.

## Decision

- Unknown-unit evidence remains source-native.
- Exact source values are preserved at the source-evidence boundary. For numeric fields where lexical preservation is required, the original source string representation is retained.
- `EvidenceEnvelope` v1.0 carries the value unchanged; no envelope schema change.
- No `CanonicalUnit`/`CanonicalQuantity` is attached to undocumented OI values.
- Unknown semantics remain explicit via per-field markers inside the value (`source_unit_status` / `sum_open_interest_unit_status` / `sum_open_interest_value_unit_status` = "unknown", plus `measurement_semantics`) and are never silently upgraded to a known unit.
- RAW evidence remains the authoritative original source record, and any future transformation must preserve lineage back to the original source-native value.

## OI Specific Rules

- Two independent streams, never merged:
  - `CURRENT_SNAPSHOT`: instant snapshot; source timestamp = transaction time.
  - `HISTORICAL_PERIOD`: period aggregate; source timestamp = period end.
- Allowed transformations (unit-invariant): `relative_change`, `percent_change`, `relative_velocity`, `relative_acceleration`, `z_score`, `percentile_rank`, `within_symbol_anomaly`, `normalized_cross_symbol_comparison` (only after per-symbol dimensionless normalization).
- Forbidden: absolute level thresholds, notional conversion, OI x price, leverage inference, liquidation inference, absolute cross-symbol comparison, absolute cross-venue comparison (plus contract-count interpretation, base-asset conversion, and current/historical stream merge).
- Cross-venue positioning divergence is permitted only on normalized OI-derived features where source semantics are compatible; normalization does not fully resolve semantic mismatch between venues, so compatibility must be established per pair.

## Capability Decision

- `open_interest` remains UNSUPPORTED.
- No new capability state (`SUPPORTED_RAW_ONLY` / `SUPPORTED_ANALYTICAL`) is created for this single source; capability-model generalization is deferred until the same requirement appears across multiple sources.

## Consequences

Positive:

- Prevents semantic corruption: no false unit claims are ever made.
- Preserves future flexibility: source-native values can later be upgraded to real units if Binance officially declares them or `contractSize` evidence is approved.
- Guards the future AI signal engine: `OIFeaturePolicy.evaluate` must pass before any OI-derived feature is consumed.

Negative:

- Some absolute OI analytics (notional positioning size, cross-asset absolute comparison, leverage/liquidation inference) remain unavailable until unit semantics are proven.

## Alternatives Considered

- A. Treat OI as contracts — REJECTED: undocumented assumption; would fabricate a unit semantic.
- B. Treat OI as dimensionless — REJECTED: false semantic claim; unknown is not the same as dimensionless.
- C. Add a generic UNKNOWN unit to the unit system — DEFERRED: requires a broader unit-system review; this may be reconsidered only through a broader unit-system ADR, not through a single-source exception.
- D. Source-native `EvidenceEnvelope` representation with explicit unknown-unit markers — ACCEPTED.

## Future Implications

- Future feature layers must run the OI policy evaluation before consuming any unknown-unit metric (feature registry -> feature policy gate -> signal engine; the signal engine must not know venue-specific rules).
- The reusable principle — unknown measurement semantics remain unknown until proven — applies to exchange-specific metrics, proprietary feeds, alternative data, and on-chain analytics.
- If/when Binance officially declares OI units or `contractSize` evidence is approved, a follow-up ADR will decide unit upgrade and capability state while retaining lineage of the original source-native values.
- Blueprint, Work Plan, and architecture references are updated to align with this decision before further OI feature work proceeds.

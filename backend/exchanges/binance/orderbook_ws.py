"""Binance USD-M futures order-book (diff-depth) WebSocket foundation.

Layers live here:

1. ``BinanceDepthDiffParser`` — strict parse of one ``<symbol>@depth@100ms``
   WS message into a ``BinanceDepthDiff`` and the matching domain
   ``BookSequenceUpdate``. No indicators, no derived calculations.

2. ``BinanceOrderBookSynchronizer`` — the REST snapshot -> WS diff-depth
   synchronization flow. The REST snapshot is validated and parsed by the
   existing P0-ORDERBOOK-01 adapter, seeded into a domain
   ``BookIntegrityTracker``, then each WS diff is applied with full sequence
   enforcement (snapshot required first, gap / previous-final mismatch /
   stale update handling). Level quantities are merged source-natively
   (quantity ``"0"`` removes a price level, per the documented venue
   semantics); prices and quantities stay exact source decimal strings.

3. ``OrderBookObservation`` + ``BinanceOrderBookWSObservationNormalizer`` —
   the minimal observation model and representation-only normalizer that
   bridge synchronizer state into the shadow evidence architecture
   (P0-ORDERBOOK-WS-02). RAW payload bytes are preserved unchanged and
   persisted before any parsing/normalization; ``order_book`` stays
   UNSUPPORTED so the shadow pipeline persists RAW then stops with
   CAPABILITY_UNSUPPORTED.

Capability state is deliberately untouched: ``order_book`` remains
UNSUPPORTED. This module performs NO imbalance, liquidity, notional-depth,
pressure, spread, or market-impact calculations.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Protocol, runtime_checkable

from backend.domain.book import (
    BookIntegrityReason,
    BookIntegrityResult,
    BookIntegrityTracker,
    BookSequenceUpdate,
    BookSyncState,
    BookUpdateAction,
    BookUpdateKind,
)
from backend.domain.capability import CapabilityIdentity, SupportState
from backend.domain.coverage import CoverageInput, SourceHealthState
from backend.domain.evidence import EvidenceEnvelope, EvidenceStatus
from backend.domain.instrument import InstrumentIdentity, MarketType
from backend.domain.temporal import canonical_utc
from backend.domain.units import CanonicalQuantity, CanonicalUnit
from backend.exchanges.binance.shadow_ingestion_adapter import (
    BINANCE_ORDER_BOOK_SOURCE,
    BinancePreparedShadowIngestion,
    BinancePublicRestShadowAdapter,
    BinanceShadowAdapterError,
    BinanceShadowErrorCode,
    binance_millis_to_utc,
)
from backend.ingestion import NormalizationResult, SourceObservation
from backend.exchanges.binance.websocket import (
    BinanceRealWebSocketClient,
    BinanceStreamTransport,
)

BINANCE_DEPTH_WS_SOURCE = "binance:fstream:depth_100ms"
BINANCE_DEPTH_WS_OBSERVATION_NORMALIZER_NAME = (
    "binance_futures_depth_ws_observation_normalizer"
)
BINANCE_DEPTH_WS_OBSERVATION_VERSION = "1.0"
# Documented USD-M futures diff-depth event type.
BINANCE_DEPTH_WS_EVENT_TYPE = "depthUpdate"

_DEPTH_WS_FIELDS = {"e", "E", "s", "U", "u", "pu", "b", "a"}
_SYMBOL_PATTERN = re.compile(r"^[A-Z0-9]+$")


def build_depth_ws_stream_path(symbol: str) -> str:
    """Return the ``<symbol>@depth@100ms`` stream path for a venue symbol.

    Binance stream paths use lowercase symbol segments (``btcusdt@depth@100ms``)
    even though the ``s`` field inside each message is uppercase; the symbol is
    lowercased for the stream path only.
    """

    if not isinstance(symbol, str) or not symbol.strip():
        raise ValueError("symbol must be a non-empty string")
    trimmed = symbol.strip()
    if not _SYMBOL_PATTERN.fullmatch(trimmed):
        raise ValueError("symbol contains unsupported characters")
    return f"{trimmed.casefold()}@depth@100ms"


@dataclass(frozen=True, slots=True)
class BinanceDepthLevel:
    """One source-native price level (exact source decimal strings)."""

    price: str
    quantity: str


@dataclass(frozen=True, slots=True)
class BinanceDepthDiff:
    """One parsed diff-depth WS event, with venue field names kept explicit.

    ``U``/``u``/``pu`` are the venue's first, final and previous-final update
    IDs; ``E`` is the venue event time in milliseconds.
    """

    symbol: str
    event_type: str
    event_time_ms: int
    first_update_id: int
    final_update_id: int
    previous_final_update_id: int
    bids: tuple[BinanceDepthLevel, ...]
    asks: tuple[BinanceDepthLevel, ...]

    def sequence_update(self) -> BookSequenceUpdate:
        return BookSequenceUpdate(
            BookUpdateKind.DELTA,
            self.first_update_id,
            self.final_update_id,
            self.previous_final_update_id,
        )


@dataclass(frozen=True, slots=True)
class BinanceDepthSyncResult:
    """Projection of the tracker outcome plus the applied diff."""

    action: BookUpdateAction
    state: BookSyncState
    last_update_id: int | None
    reason: BookIntegrityReason
    diff: BinanceDepthDiff | None = None

    @property
    def can_apply_levels(self) -> bool:
        return self.action is BookUpdateAction.APPLIED


class BinanceDepthDiffParser:
    """Strict parser for one raw diff-depth WS message."""

    def parse(self, raw_payload: bytes) -> BinanceDepthDiff:
        if not isinstance(raw_payload, bytes):
            raise TypeError("raw_payload must be bytes")
        payload = _parse_strict_json(raw_payload)
        if not isinstance(payload, dict):
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "diff-depth payload must be an object",
            )
        missing = _DEPTH_WS_FIELDS - set(payload)
        if missing:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "diff-depth fields missing: " + ", ".join(sorted(missing)),
            )
        if payload["e"] != BINANCE_DEPTH_WS_EVENT_TYPE:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "diff-depth event type",
            )
        symbol = payload["s"]
        if not isinstance(symbol, str) or not symbol.strip():
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "diff-depth symbol",
            )
        event_time_ms = _count(payload["E"], "E")
        first_update_id = _count(payload["U"], "U")
        final_update_id = _count(payload["u"], "u")
        previous_final_update_id = _count(payload["pu"], "pu")
        if first_update_id > final_update_id:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "diff-depth first_update_id exceeds final_update_id",
            )
        bids = _parse_levels(payload["b"], "bids")
        asks = _parse_levels(payload["a"], "asks")
        return BinanceDepthDiff(
            symbol=symbol,
            event_type=payload["e"],
            event_time_ms=event_time_ms,
            first_update_id=first_update_id,
            final_update_id=final_update_id,
            previous_final_update_id=previous_final_update_id,
            bids=bids,
            asks=asks,
        )


class BinanceOrderBookSynchronizer:
    """REST snapshot -> WS diff-depth synchronization with sequence integrity.

    Owns the domain ``BookIntegrityTracker`` and the current source-native
    price-level book. ``apply_snapshot`` validates and seeds the REST depth
    snapshot through the existing P0-ORDERBOOK-01 adapter; ``apply_diff``
    parses one WS diff and applies it only when the tracker reports APPLIED
    (merging levels with venue ``"0"``-quantity deletion semantics). No
    derived calculations are produced.
    """

    def __init__(
        self,
        adapter: BinancePublicRestShadowAdapter,
        *,
        symbol: str,
        clock: Callable[[], datetime],
    ) -> None:
        if not isinstance(adapter, BinancePublicRestShadowAdapter):
            raise TypeError("adapter must be a BinancePublicRestShadowAdapter")
        if not isinstance(symbol, str) or not symbol.strip():
            raise ValueError("symbol must be a non-empty string")
        if not callable(clock):
            raise TypeError("clock must be callable")
        self._adapter = adapter
        self._symbol = symbol.strip()
        self._clock = clock
        self._tracker = BookIntegrityTracker()
        self._parser = BinanceDepthDiffParser()
        self._bids: dict[str, str] = {}
        self._asks: dict[str, str] = {}
        # Per Binance's documented sync algorithm, the first delta applied
        # after a REST snapshot must satisfy only the bracket rule
        # (U <= lastUpdateId+1 <= u); its pu refers to a pre-snapshot event
        # that was deliberately dropped, so it is not chain-checked against
        # the REST-snapshot id. For every subsequent delta the only required
        # continuity is pu == previous u (live-verified: U routinely exceeds
        # last+1 on the real stream), which apply_diff enforces via the
        # tracker's PREVIOUS_SEQUENCE_MISMATCH check.
        self._awaiting_first_delta = False

    @property
    def symbol(self) -> str:
        return self._symbol

    @property
    def state(self) -> BookSyncState:
        return self._tracker.state

    @property
    def last_update_id(self) -> int | None:
        return self._tracker.last_update_id

    @property
    def bid_levels(self) -> tuple[BinanceDepthLevel, ...]:
        return tuple(
            BinanceDepthLevel(price, quantity)
            for price, quantity in self._bids.items()
        )

    @property
    def ask_levels(self) -> tuple[BinanceDepthLevel, ...]:
        return tuple(
            BinanceDepthLevel(price, quantity)
            for price, quantity in self._asks.items()
        )

    @property
    def level_count(self) -> int:
        return len(self._bids) + len(self._asks)

    def apply_snapshot(self, raw_payload: bytes, *, limit: int) -> BookIntegrityResult:
        """Validate and seed a REST depth snapshot through the REST adapter."""

        received_at = canonical_utc(self._clock(), "received_at")
        if received_at is None:
            raise ValueError("received_at is required")
        return self._apply_snapshot_at(raw_payload, limit=limit, received_at=received_at)

    def _apply_snapshot_at(
        self,
        raw_payload: bytes,
        *,
        limit: int,
        received_at: datetime,
    ) -> BookIntegrityResult:
        prepared = self._adapter.prepare_order_book(
            raw_payload,
            symbol=self._symbol,
            limit=limit,
            received_at=received_at,
            coverage_inputs=(),
        )
        payload = _parse_strict_json(raw_payload)
        last_update_id = payload["lastUpdateId"]
        snapshot = BookSequenceUpdate(
            BookUpdateKind.SNAPSHOT,
            last_update_id,
            last_update_id,
        )
        result = self._tracker.apply(snapshot)
        if result.action is BookUpdateAction.APPLIED:
            self._bids = {level[0]: level[1] for level in payload["bids"]}
            self._asks = {level[0]: level[1] for level in payload["asks"]}
            self._awaiting_first_delta = True
        return result

    def apply_diff(self, raw_payload: bytes) -> BinanceDepthSyncResult:
        """Parse one WS diff and apply it under sequence enforcement."""

        diff = self._parser.parse(raw_payload)
        if diff.symbol != self._symbol:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_IDENTITY,
                "diff-depth symbol",
            )
        # Always pass the venue's true U/u/pu into the domain tracker. The
        # tracker owns the distinction between first-delta bracket validation
        # and subsequent pu-chain validation.
        update = diff.sequence_update()
        result = self._tracker.apply(update)
        if result.action is BookUpdateAction.APPLIED:
            self._merge(diff)
            self._awaiting_first_delta = False
        elif result.action is BookUpdateAction.RESET_REQUIRED:
            # A gap or mismatch means a fresh snapshot is required; the
            # first-delta relaxation no longer applies until re-seeded.
            self._awaiting_first_delta = False
        return BinanceDepthSyncResult(
            action=result.action,
            state=result.state,
            last_update_id=result.last_update_id,
            reason=result.reason,
            diff=diff,
        )


    def _merge(self, diff: BinanceDepthDiff) -> None:
        for level in diff.bids:
            if Decimal(level.quantity) == 0:
                self._bids.pop(level.price, None)
            else:
                self._bids[level.price] = level.quantity
        for level in diff.asks:
            if Decimal(level.quantity) == 0:
                self._asks.pop(level.price, None)
            else:
                self._asks[level.price] = level.quantity

    def instrument(self) -> InstrumentIdentity:
        """Resolve the instrument identity for the bound venue symbol."""

        instrument = self._adapter.resolver.resolve(
            self._symbol,
            MarketType.PERPETUAL,
        )
        if instrument is None:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.UNKNOWN_SYMBOL,
                self._symbol,
            )
        return instrument

    def prepare_snapshot_observation(
        self,
        raw_payload: bytes,
        *,
        limit: int,
    ) -> BinancePreparedShadowIngestion:
        """Apply a REST snapshot and bridge it to a shadow-pipeline input.

        RAW bytes are preserved unchanged on the observation; the capability
        stays UNSUPPORTED (order_book), so the shadow pipeline persists RAW
        and stops with CAPABILITY_UNSUPPORTED without normalizing. REST
        depth carries no exchange event timestamp, so source_event_time stays
        None (no invented exchange timestamp).
        """

        received_at = canonical_utc(self._clock(), "received_at")
        if received_at is None:
            raise ValueError("received_at is required")
        # Single clock instant: the same received_at seeds the tracker and
        # becomes the observation's received/available time.
        result = self._apply_snapshot_at(
            raw_payload,
            limit=limit,
            received_at=received_at,
        )
        instrument = self.instrument()
        book_observation = OrderBookObservation(
            symbol=self._symbol,
            venue="binance",
            source=BINANCE_ORDER_BOOK_SOURCE,
            kind=BookUpdateKind.SNAPSHOT,
            last_update_id=result.last_update_id,
            requested_limit=limit,
            snapshot_semantics="rest-snapshot",
            action=result.action,
            tracker_state=result.state,
            last_accepted_update_id=result.last_update_id,
            reason=result.reason,
        )
        source_observation = SourceObservation(
            raw_record_id=(
                "raw:binance:perpetual:order_book:"
                f"{self._symbol.casefold()}:{result.last_update_id}"
            ),
            raw_payload=raw_payload,
            media_type="application/json",
            source=BINANCE_ORDER_BOOK_SOURCE,
            venue="binance",
            capability=CapabilityIdentity(
                "binance",
                MarketType.PERPETUAL,
                "order_book",
            ),
            received_at=received_at,
            source_schema_version="binance-fapi-depth-v1",
            coverage_inputs=(
                CoverageInput(
                    BINANCE_ORDER_BOOK_SOURCE,
                    SupportState.UNSUPPORTED,
                    SourceHealthState.UNAVAILABLE,
                    False,
                ),
            ),
            instrument=instrument,
            source_event_time=None,
            source_available_at=received_at,
        )
        return BinancePreparedShadowIngestion(
            source_observation,
            BinanceOrderBookWSObservationNormalizer(book_observation),
        )

    def prepare_diff_observation(
        self,
        raw_payload: bytes,
    ) -> BinancePreparedShadowIngestion:
        """Apply one WS diff and bridge it to a shadow-pipeline input."""

        result = self.apply_diff(raw_payload)
        received_at = canonical_utc(self._clock(), "received_at")
        if received_at is None:
            raise ValueError("received_at is required")
        instrument = self.instrument()
        diff = result.diff
        if diff is None:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "diff observation requires a parsed diff",
            )
        event_time = binance_millis_to_utc(diff.event_time_ms, "E")
        book_observation = OrderBookObservation(
            symbol=self._symbol,
            venue="binance",
            source=BINANCE_DEPTH_WS_SOURCE,
            kind=BookUpdateKind.DELTA,
            event_type=diff.event_type,
            event_time_ms=diff.event_time_ms,
            first_update_id=diff.first_update_id,
            final_update_id=diff.final_update_id,
            previous_final_update_id=diff.previous_final_update_id,
            action=result.action,
            tracker_state=result.state,
            last_accepted_update_id=result.last_update_id,
            reason=result.reason,
        )
        source_observation = SourceObservation(
            raw_record_id=(
                "raw:binance:perpetual:order_book:"
                f"{self._symbol.casefold()}:{diff.final_update_id}"
            ),
            raw_payload=raw_payload,
            media_type="application/json",
            source=BINANCE_DEPTH_WS_SOURCE,
            venue="binance",
            capability=CapabilityIdentity(
                "binance", MarketType.PERPETUAL, "order_book"
            ),
            received_at=received_at,
            source_schema_version="binance-fstream-depth-v1",
            coverage_inputs=(
                CoverageInput(
                    BINANCE_DEPTH_WS_SOURCE,
                    SupportState.UNSUPPORTED,
                    SourceHealthState.UNAVAILABLE,
                    False,
                ),
            ),
            instrument=instrument,
            source_event_time=event_time,
            source_available_at=received_at,
        )
        return BinancePreparedShadowIngestion(
            source_observation,
            BinanceOrderBookWSObservationNormalizer(book_observation),
        )


@runtime_checkable
class BinanceDepthSnapshotClient(Protocol):
    def get_depth_raw(self, symbol: str, limit: int) -> bytes: ...


@dataclass(frozen=True, slots=True)
class BinanceOrderBookCoordinationResult:
    snapshots_fetched: int
    messages_received: int
    results: tuple[BinanceDepthSyncResult, ...]
    synchronized: bool


class BinanceOrderBookSynchronizationCoordinator:
    """Bounded, caller-controlled connect/snapshot/diff/recovery lifecycle."""

    def __init__(self, transport: BinanceStreamTransport,
                 snapshot_client: BinanceDepthSnapshotClient,
                 synchronizer: BinanceOrderBookSynchronizer, *, limit: int) -> None:
        if not isinstance(transport, BinanceStreamTransport):
            raise TypeError("transport must be a BinanceStreamTransport")
        if not isinstance(snapshot_client, BinanceDepthSnapshotClient):
            raise TypeError("snapshot_client must implement get_depth_raw")
        if not isinstance(synchronizer, BinanceOrderBookSynchronizer):
            raise TypeError("synchronizer must be a BinanceOrderBookSynchronizer")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError("limit must be a positive integer")
        self._transport = transport
        self._snapshot_client = snapshot_client
        self._synchronizer = synchronizer
        self._limit = limit

    @classmethod
    def with_real_websocket(cls, snapshot_client: BinanceDepthSnapshotClient,
                            synchronizer: BinanceOrderBookSynchronizer, *,
                            limit: int, timeout_seconds: float):
        return cls(
            BinanceStreamTransport(
                BinanceRealWebSocketClient(),
                timeout_seconds=timeout_seconds,
                stream_path=build_depth_ws_stream_path(synchronizer.symbol),
            ), snapshot_client, synchronizer, limit=limit,
        )

    def run(self, *, max_messages: int, max_snapshots: int = 2
            ) -> BinanceOrderBookCoordinationResult:
        for value, name in ((max_messages, "max_messages"), (max_snapshots, "max_snapshots")):
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be a positive integer")
        self._transport.connect()
        snapshots = received = 0
        results = []
        needs_snapshot = True
        while received < max_messages:
            if needs_snapshot:
                if snapshots >= max_snapshots:
                    break
                raw_snapshot = self._snapshot_client.get_depth_raw(
                    symbol=self._synchronizer.symbol, limit=self._limit)
                if not isinstance(raw_snapshot, bytes):
                    raise TypeError("snapshot client must return bytes")
                self._synchronizer.apply_snapshot(raw_snapshot, limit=self._limit)
                snapshots += 1
                needs_snapshot = False
            result = self._synchronizer.apply_diff(self._transport.receive())
            received += 1
            results.append(result)
            needs_snapshot = result.action is BookUpdateAction.RESET_REQUIRED
        return BinanceOrderBookCoordinationResult(
            snapshots, received, tuple(results),
            self._synchronizer.state is BookSyncState.SYNCHRONIZED
            and any(item.action is BookUpdateAction.APPLIED for item in results),
        )

@dataclass(frozen=True, slots=True)
class OrderBookObservation:
    """Minimal order-book observation bridging synchronizer state to evidence.

    Carries identity (symbol/venue/source), kind-specific metadata (snapshot:
    lastUpdateId/requested_limit/snapshot_semantics; delta: event_type,
    first/final/previous-final update ids, event time ms) and the sequence
    outcome (applied/ignored/rejected, tracker state, last accepted update
    id, rejection reason). RAW bytes live on the SourceObservation and are
    preserved unchanged.
    """

    symbol: str
    venue: str
    source: str
    kind: BookUpdateKind
    # snapshot metadata
    last_update_id: int | None = None
    requested_limit: int | None = None
    snapshot_semantics: str | None = None
    # delta metadata
    event_type: str | None = None
    event_time_ms: int | None = None
    first_update_id: int | None = None
    final_update_id: int | None = None
    previous_final_update_id: int | None = None
    # sequence result
    action: BookUpdateAction | None = None
    tracker_state: BookSyncState | None = None
    last_accepted_update_id: int | None = None
    reason: BookIntegrityReason | None = None

    def __post_init__(self) -> None:
        for field_name in ("symbol", "venue", "source"):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field_name} must be a non-empty string")
            object.__setattr__(self, field_name, value.strip())
        if not isinstance(self.kind, BookUpdateKind):
            raise TypeError("kind must be a BookUpdateKind")
        if self.kind is BookUpdateKind.SNAPSHOT:
            for field_name in (
                "last_update_id",
                "requested_limit",
                "snapshot_semantics",
            ):
                if getattr(self, field_name) is None:
                    raise ValueError(
                        f"{field_name} is required for snapshot observations"
                    )
            _validate_positive_int(self.last_update_id, "last_update_id")
            _validate_positive_int(self.requested_limit, "requested_limit")
        else:
            for field_name in (
                "event_type",
                "event_time_ms",
                "first_update_id",
                "final_update_id",
                "previous_final_update_id",
            ):
                if getattr(self, field_name) is None:
                    raise ValueError(
                        f"{field_name} is required for delta observations"
                    )
            for field_name in (
                "event_time_ms",
                "first_update_id",
                "final_update_id",
                "previous_final_update_id",
            ):
                _validate_positive_int(getattr(self, field_name), field_name)
        for field_name in ("action", "tracker_state", "reason"):
            if getattr(self, field_name) is None:
                raise ValueError(f"{field_name} is required")
        if not isinstance(self.action, BookUpdateAction):
            raise TypeError("action must be a BookUpdateAction")
        if not isinstance(self.tracker_state, BookSyncState):
            raise TypeError("tracker_state must be a BookSyncState")
        if not isinstance(self.reason, BookIntegrityReason):
            raise TypeError("reason must be a BookIntegrityReason")
        if self.last_accepted_update_id is not None:
            _validate_positive_int(
                self.last_accepted_update_id,
                "last_accepted_update_id",
            )

    def to_dict(self) -> dict[str, Any]:
        projection = {
            "identity": {
                "symbol": self.symbol,
                "venue": self.venue,
                "source": self.source,
            },
            "kind": self.kind.value,
            "sequence": {
                "action": self.action.value,
                "tracker_state": self.tracker_state.value,
                "last_accepted_update_id": self.last_accepted_update_id,
                "reason": self.reason.value,
            },
        }
        if self.kind is BookUpdateKind.SNAPSHOT:
            projection["snapshot"] = {
                "last_update_id": self.last_update_id,
                "requested_limit": self.requested_limit,
                "snapshot_semantics": self.snapshot_semantics,
            }
        else:
            projection["delta"] = {
                "event_type": self.event_type,
                "event_time_ms": self.event_time_ms,
                "first_update_id": self.first_update_id,
                "final_update_id": self.final_update_id,
                "previous_final_update_id": self.previous_final_update_id,
            }
        return projection


class BinanceOrderBookWSObservationNormalizer:
    """Representation-only normalizer bound to one order-book observation.

    Produces the EvidenceEnvelope value projection from the bound
    ``OrderBookObservation`` and the source raw payload (levels re-parsed
    deterministically). event_time is None for REST snapshots
    (NOT_AVAILABLE_FROM_SOURCE) and the venue E timestamp for WS deltas.
    available_at == received_at. No derived calculations are produced.
    """

    def __init__(self, observation: OrderBookObservation) -> None:
        if not isinstance(observation, OrderBookObservation):
            raise TypeError("observation must be an OrderBookObservation")
        self._observation = observation

    @property
    def bound_observation(self) -> OrderBookObservation:
        return self._observation

    def normalize(self, observation: SourceObservation) -> NormalizationResult:
        book = self._observation
        if (
            observation.capability.metric != "order_book"
            or observation.source != book.source
        ):
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_IDENTITY,
                "order_book",
            )
        if (
            observation.instrument is None
            or observation.instrument.venue_symbol != book.symbol
        ):
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_IDENTITY,
                book.symbol,
            )
        instrument = observation.instrument
        value = book.to_dict()
        value["metric"] = "order_book"
        value["instrument"] = instrument.to_dict()
        value["bids"], value["asks"] = _levels_from_raw_payload(
            observation.raw_payload,
            book.kind,
        )
        value["depth_level_count"] = len(value["bids"]) + len(value["asks"])
        value["unit_semantics"] = {
            "price": (
                f"quote ({instrument.quote_asset}) per base "
                f"({instrument.base_asset})"
            ),
            "quantity": f"base asset ({instrument.base_asset})",
        }
        if book.kind is BookUpdateKind.SNAPSHOT:
            # Per the P0-ORDERBOOK-WS-02 spec, REST snapshots carry no exchange
            # timestamp, so event_time stays None (NOT_AVAILABLE_FROM_SOURCE).
            # Note for a future promotion: the shadow pipeline's
            # _validate_normalized_context requires a non-None event_time, so
            # the snapshot path would need an explicit receipt-proxy decision
            # before order_book could ever be promoted to SUPPORTED.
            event_time = observation.received_at
            value["event_time_semantics"] = (
                "provider event time not-available-from-source; received_at "
                "used as the canonical receipt-time proxy (lastUpdateId is a "
                "sequence id, not a clock)"
            )
        else:
            event_time = binance_millis_to_utc(book.event_time_ms, "E")
            value["event_time_semantics"] = (
                "binance ws event time (E) used as the exchange timestamp"
            )
        value["bids"] = _typed_levels(value["bids"], instrument)
        value["asks"] = _typed_levels(value["asks"], instrument)
        value["semantic_scope"] = (
            "source-native representation only; no imbalance, liquidity, "
            "notional-depth, pressure, spread, or market-impact calculations"
        )
        freshness_ms = 0
        if event_time is not None:
            freshness_ms = max(
                0,
                int((observation.received_at - event_time).total_seconds() * 1000),
            )
        evidence = EvidenceEnvelope(
            value=value,
            event_time=event_time,
            available_at=observation.received_at,
            received_at=observation.received_at,
            source=observation.source,
            venue=observation.venue,
            source_count=1,
            freshness_ms=freshness_ms,
            quality_score=1.0,
            coverage_score=1.0,
            status=EvidenceStatus.FRESH,
        )
        return NormalizationResult(
            evidence=evidence,
            normalized_record_id=f"normalized:{observation.raw_record_id}",
            normalized_schema_version=BINANCE_DEPTH_WS_OBSERVATION_VERSION,
            transformation_name=BINANCE_DEPTH_WS_OBSERVATION_NORMALIZER_NAME,
            transformation_version=BINANCE_DEPTH_WS_OBSERVATION_VERSION,
        )


def _validate_positive_int(value: Any, field_name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{field_name} must be a non-negative integer")


def _typed_levels(levels: list[dict[str, str]], instrument: InstrumentIdentity) -> list[dict[str, Any]]:
    return [
        {
            "price": CanonicalQuantity(
                level["price"],
                CanonicalUnit.price(instrument.base_asset, instrument.quote_asset),
            ).to_dict(),
            "quantity": CanonicalQuantity(
                level["quantity"],
                CanonicalUnit.base_quantity(instrument.base_asset),
            ).to_dict(),
        }
        for level in levels
    ]


def _levels_from_raw_payload(
    raw_payload: bytes,
    kind: BookUpdateKind,
) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
    """Deterministically re-parse source-native levels from RAW bytes."""

    payload = _parse_strict_json(raw_payload)
    if kind is BookUpdateKind.SNAPSHOT:
        if not isinstance(payload, dict):
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "depth payload must be an object",
            )
        bids_raw = payload.get("bids")
        asks_raw = payload.get("asks")
        if not isinstance(bids_raw, list) or not isinstance(asks_raw, list):
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "depth bids/asks",
            )
    else:
        if not isinstance(payload, dict):
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "diff-depth payload must be an object",
            )
        bids_raw = payload.get("b")
        asks_raw = payload.get("a")
        if not isinstance(bids_raw, list) or not isinstance(asks_raw, list):
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "diff-depth b/a",
            )
    bids = []
    for level in bids_raw:
        if not isinstance(level, list) or len(level) != 2:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "bid level",
            )
        bids.append(
            {
                "price": _source_decimal(level[0], "bid price"),
                "quantity": _source_decimal(level[1], "bid quantity"),
            }
        )
    asks = []
    for level in asks_raw:
        if not isinstance(level, list) or len(level) != 2:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                "ask level",
            )
        asks.append(
            {
                "price": _source_decimal(level[0], "ask price"),
                "quantity": _source_decimal(level[1], "ask quantity"),
            }
        )
    return bids, asks


def _source_decimal(value: Any, field_name: str) -> str:
    if isinstance(value, bool) or isinstance(value, float):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_NUMERIC,
            field_name,
        )
    if isinstance(value, str):
        try:
            decimal_value = Decimal(value)
        except (InvalidOperation, ValueError) as error:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_NUMERIC,
                field_name,
            ) from error
        if not decimal_value.is_finite():
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_NUMERIC,
                field_name,
            )
        return value
    if isinstance(value, int):
        return str(value)
    raise BinanceShadowAdapterError(
        BinanceShadowErrorCode.INVALID_NUMERIC,
        field_name,
    )


def _parse_strict_json(raw_payload: bytes) -> Any:
    try:
        text = raw_payload.decode("utf-8")
        return json.loads(
            text,
            parse_constant=lambda value: (_raise_invalid_numeric(value)),
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.MALFORMED_JSON,
            "payload is not strict UTF-8 JSON",
        ) from error


def _raise_invalid_numeric(value: str) -> None:
    raise BinanceShadowAdapterError(
        BinanceShadowErrorCode.INVALID_NUMERIC,
        value,
    )


def _count(value: Any, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_NUMERIC,
            field_name,
        )
    return value


def _parse_levels(levels: Any, side: str) -> tuple[BinanceDepthLevel, ...]:
    # A diff event may touch only one side, so an empty side array is valid
    # (e.g. ``b: []`` when only asks changed); it must still be an array.
    if not isinstance(levels, list):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_STRUCTURE,
            f"diff-depth {side} must be an array",
        )
    parsed = []
    for level in levels:
        if not isinstance(level, list) or len(level) != 2:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_STRUCTURE,
                f"diff-depth {side} level must be a [price, quantity] pair",
            )
        price = _decimal_string(level[0], f"{side} price", allow_zero=False)
        quantity = _decimal_string(level[1], f"{side} quantity", allow_zero=True)
        parsed.append(BinanceDepthLevel(price, quantity))
    return tuple(parsed)


def _decimal_string(
    value: Any,
    field_name: str,
    *,
    allow_zero: bool,
) -> str:
    """Validate a source-native decimal and return its exact lexical form."""

    if isinstance(value, bool) or isinstance(value, float):
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_NUMERIC,
            field_name,
        )
    if isinstance(value, int):
        decimal_value = Decimal(value)
        serialized = str(value)
    elif isinstance(value, str):
        try:
            decimal_value = Decimal(value)
        except (InvalidOperation, ValueError) as error:
            raise BinanceShadowAdapterError(
                BinanceShadowErrorCode.INVALID_NUMERIC,
                field_name,
            ) from error
        serialized = value
    else:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_NUMERIC,
            field_name,
        )
    if not decimal_value.is_finite():
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_NUMERIC,
            field_name,
        )
    if not allow_zero and decimal_value <= 0:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_NUMERIC,
            field_name,
        )
    if allow_zero and decimal_value < 0:
        raise BinanceShadowAdapterError(
            BinanceShadowErrorCode.INVALID_NUMERIC,
            field_name,
        )
    return serialized

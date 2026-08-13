"""Venue-neutral async transport contracts for STEP-1C.

The transport boundary performs one physical request attempt. It does not know
exchange semantics, parse payloads, retry, or retain credentials.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Mapping, Protocol, runtime_checkable

from backend.domain.temporal import canonical_utc, parse_timestamp, serialize_timestamp
from backend.exchanges.safety import sanitize_headers, sanitize_pairs, sanitize_url
from backend.domain.universe import OperationIdentity, UnknownValue


TRANSPORT_SCHEMA_VERSION = "1.0"
def _canonical_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(
        payload,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _json_value(value: Any, field_name: str) -> None:
    if value is None or isinstance(value, (str, bool, int)):
        return
    if isinstance(value, float):
        if value != value or value in {float("inf"), float("-inf")}:
            raise ValueError(f"{field_name} must not contain non-finite floats")
        return
    if isinstance(value, list) or isinstance(value, tuple):
        for item in value:
            _json_value(item, field_name)
        return
    if isinstance(value, Mapping):
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError(f"{field_name} mapping keys must be strings")
            _json_value(item, field_name)
        return
    raise TypeError(f"{field_name} must contain JSON-compatible values")


def _pairs(value: Mapping[str, Any] | tuple[tuple[str, Any], ...], field_name: str) -> tuple[tuple[str, Any], ...]:
    if isinstance(value, Mapping):
        items = tuple(value.items())
    elif isinstance(value, tuple):
        items = value
    else:
        raise TypeError(f"{field_name} must be a mapping or tuple of pairs")
    normalized: list[tuple[str, Any]] = []
    for key, item in items:
        if not isinstance(key, str) or not key.strip():
            raise ValueError(f"{field_name} keys must be non-empty strings")
        _json_value(item, field_name)
        normalized.append((key.strip(), item))
    if len({key for key, _ in normalized}) != len(normalized):
        raise ValueError(f"{field_name} must not contain duplicate keys")
    return tuple(sorted(normalized, key=lambda pair: pair[0]))


def _required_timestamp(value: Any, field_name: str) -> datetime:
    result = canonical_utc(value, field_name)
    if result is None:
        raise ValueError(f"{field_name} is required")
    return result


def _decimal(value: Any, field_name: str, *, non_negative: bool = False) -> Decimal:
    if not isinstance(value, Decimal):
        raise TypeError(f"{field_name} must be a Decimal")
    if not value.is_finite():
        raise ValueError(f"{field_name} must be finite")
    if non_negative and value < Decimal("0"):
        raise ValueError(f"{field_name} must be non-negative")
    return value


@dataclass(frozen=True, slots=True)
class TransportRequest:
    """One immutable physical request attempt description."""

    operation_identity: OperationIdentity
    method: str
    endpoint_reference: str
    parameters: Mapping[str, Any] | tuple[tuple[str, Any], ...]
    sanitized_headers: Mapping[str, str] | tuple[tuple[str, str], ...] = ()
    configuration_reference: str | UnknownValue = UnknownValue.UNKNOWN
    request_cost: Decimal = Decimal("0")
    deadline: datetime | None = None
    correlation_id: str = ""
    schema_version: str = TRANSPORT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.operation_identity, OperationIdentity):
            raise TypeError("operation_identity must be an OperationIdentity")
        method = self.method.strip().upper() if isinstance(self.method, str) else ""
        if not method:
            raise ValueError("method must be non-empty")
        object.__setattr__(self, "method", method)
        if not isinstance(self.endpoint_reference, str) or not self.endpoint_reference.strip():
            raise ValueError("endpoint_reference must be non-empty")
        object.__setattr__(self, "endpoint_reference", self.endpoint_reference.strip())
        object.__setattr__(self, "parameters", _pairs(self.parameters, "parameters"))
        headers = _pairs(self.sanitized_headers, "sanitized_headers")
        for key, value in headers:
            if not isinstance(value, str):
                raise TypeError("header values must be strings")
        object.__setattr__(self, "sanitized_headers", headers)
        configuration = self.configuration_reference
        if configuration is None or configuration == UnknownValue.UNKNOWN.value:
            configuration = UnknownValue.UNKNOWN
        elif not isinstance(configuration, (str, UnknownValue)):
            raise TypeError("configuration_reference must be text or unknown")
        object.__setattr__(self, "configuration_reference", configuration)
        object.__setattr__(self, "request_cost", _decimal(self.request_cost, "request_cost", non_negative=True))
        object.__setattr__(self, "deadline", _required_timestamp(self.deadline, "deadline"))
        if not isinstance(self.correlation_id, str) or not self.correlation_id.strip():
            raise ValueError("correlation_id must be non-empty")
        object.__setattr__(self, "correlation_id", self.correlation_id.strip())
        if self.schema_version != TRANSPORT_SCHEMA_VERSION:
            raise ValueError(f"schema_version must be {TRANSPORT_SCHEMA_VERSION!r}")

    @property
    def request_weight(self) -> Decimal:
        """Compatibility terminology for the numeric request cost."""

        return self.request_cost

    def to_dict(self) -> dict[str, Any]:
        return {
            "operation_identity": self.operation_identity.to_dict(),
            "method": self.method,
            "endpoint_reference": sanitize_url(self.endpoint_reference),
            "parameters": {key: value for key, value in sanitize_pairs(self.parameters)},
            "sanitized_headers": {key: value for key, value in sanitize_headers(self.sanitized_headers)},
            "configuration_reference": self.configuration_reference.value if self.configuration_reference is UnknownValue.UNKNOWN else sanitize_url(self.configuration_reference) if isinstance(self.configuration_reference, str) else self.configuration_reference,
            "request_cost": format(self.request_cost, "f"),
            "deadline": serialize_timestamp(self.deadline),
            "correlation_id": self.correlation_id,
            "schema_version": self.schema_version,
        }

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    def __repr__(self) -> str:
        return f"TransportRequest({self.to_json()})"

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> TransportRequest:
        expected = frozenset({"operation_identity", "method", "endpoint_reference", "parameters", "sanitized_headers", "configuration_reference", "request_cost", "deadline", "correlation_id", "schema_version"})
        if set(payload) != expected:
            raise ValueError("transport request payload fields do not match schema")
        return cls(
            operation_identity=OperationIdentity.from_dict(payload["operation_identity"]),
            method=payload["method"],
            endpoint_reference=payload["endpoint_reference"],
            parameters=payload["parameters"],
            sanitized_headers=payload["sanitized_headers"],
            configuration_reference=payload["configuration_reference"],
            request_cost=Decimal(payload["request_cost"]),
            deadline=None if payload["deadline"] is None else parse_timestamp(payload["deadline"], "deadline"),
            correlation_id=payload["correlation_id"],
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> TransportRequest:
        decoded = json.loads(payload)
        if not isinstance(decoded, dict):
            raise ValueError("transport request JSON must contain an object")
        return cls.from_dict(decoded)


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One exact response from one physical request attempt."""

    status_code: int | None
    code: str | None
    headers: Mapping[str, str] | tuple[tuple[str, str], ...]
    body: bytes
    sent_at: datetime
    received_at: datetime
    latency_ms: Decimal | None = None
    schema_version: str = TRANSPORT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if self.status_code is not None and (isinstance(self.status_code, bool) or not isinstance(self.status_code, int) or self.status_code < 0):
            raise ValueError("status_code must be null or a non-negative integer")
        if self.code is not None and (not isinstance(self.code, str) or not self.code.strip()):
            raise ValueError("code must be null or non-empty text")
        if not isinstance(self.body, bytes):
            raise TypeError("body must be exact response bytes")
        object.__setattr__(self, "headers", _pairs(self.headers, "headers"))
        object.__setattr__(self, "sent_at", _required_timestamp(self.sent_at, "sent_at"))
        object.__setattr__(self, "received_at", _required_timestamp(self.received_at, "received_at"))
        if self.received_at < self.sent_at:
            raise ValueError("received_at cannot precede sent_at")
        delta = self.received_at - self.sent_at
        derived_latency = Decimal(delta.days * 86_400_000) + Decimal(delta.seconds * 1_000) + (Decimal(delta.microseconds) / Decimal("1000"))
        latency = derived_latency if self.latency_ms is None else _decimal(self.latency_ms, "latency_ms", non_negative=True)
        if latency != derived_latency:
            raise ValueError("latency_ms must equal received_at minus sent_at")
        object.__setattr__(self, "latency_ms", latency)
        if self.schema_version != TRANSPORT_SCHEMA_VERSION:
            raise ValueError(f"schema_version must be {TRANSPORT_SCHEMA_VERSION!r}")

    @property
    def response_bytes(self) -> bytes:
        """Explicit name for the unmodified response payload."""

        return self.body

    def to_dict(self) -> dict[str, Any]:
        return {
            "status_code": self.status_code,
            "code": self.code,
            "headers": {key: value for key, value in sanitize_headers(self.headers)},
            "body_hex": self.body.hex(),
            "sent_at": serialize_timestamp(self.sent_at),
            "received_at": serialize_timestamp(self.received_at),
            "latency_ms": format(self.latency_ms, "f"),
            "schema_version": self.schema_version,
        }

    @property
    def diagnostic_headers(self) -> tuple[tuple[str, str], ...]:
        """Safe response-header projection; ``headers`` remains physical data."""

        return sanitize_headers(self.headers)

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    def __repr__(self) -> str:
        return f"TransportResponse({self.to_json()})"

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> TransportResponse:
        expected = frozenset({"status_code", "code", "headers", "body_hex", "sent_at", "received_at", "latency_ms", "schema_version"})
        if set(payload) != expected:
            raise ValueError("transport response payload fields do not match schema")
        return cls(
            status_code=payload["status_code"],
            code=payload["code"],
            headers=payload["headers"],
            body=bytes.fromhex(payload["body_hex"]),
            sent_at=parse_timestamp(payload["sent_at"], "sent_at"),
            received_at=parse_timestamp(payload["received_at"], "received_at"),
            latency_ms=Decimal(payload["latency_ms"]),
            schema_version=payload["schema_version"],
        )

    @classmethod
    def from_json(cls, payload: str) -> TransportResponse:
        decoded = json.loads(payload)
        if not isinstance(decoded, dict):
            raise ValueError("transport response JSON must contain an object")
        return cls.from_dict(decoded)


@runtime_checkable
class AsyncTransport(Protocol):
    """One-attempt async transport boundary."""

    async def request(self, request: TransportRequest) -> TransportResponse:
        """Perform exactly one physical request attempt."""
        ...

    async def close(self) -> None:
        """Release transport resources; implementations must be idempotent."""
        ...

"""Deterministic redaction helpers for exchange execution diagnostics."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

REDACTED = "[REDACTED]"

_SENSITIVE_NAME = re.compile(
    r"(?:api[_-]?key|x-mbx-api[_-]?key|authorization|proxy[_-]?authorization|"
    r"cookie|set-cookie|session(?:[_-]?id)?|signature|signed|token|secret|"
    r"password|passwd|credential|private[_-]?key|access[_-]?key|auth)",
    re.IGNORECASE,
)
_ASSIGNMENT = re.compile(
    r"(?P<name>api[_-]?key|x-mbx-api[_-]?key|authorization|proxy[_-]?authorization|"
    r"cookie|set-cookie|session(?:[_-]?id)?|signature|signed|token|secret|"
    r"password|passwd|credential|private[_-]?key|access[_-]?key|auth)"
    r"(?P<separator>\s*[:=]\s*)(?P<value>(?:Bearer\s+)?[^\s,;&]+)",
    re.IGNORECASE,
)


def is_sensitive_name(name: object) -> bool:
    return isinstance(name, str) and bool(_SENSITIVE_NAME.search(name))


def sanitize_text(value: str) -> str:
    """Redact credential assignments and credential-bearing URLs in free text."""

    if not isinstance(value, str):
        raise TypeError("diagnostic text must be a string")
    sanitized = _ASSIGNMENT.sub(
        lambda match: f"{match.group('name')}{match.group('separator')}{REDACTED}",
        value,
    )
    # URL query redaction is applied after assignment redaction so signed URLs
    # and URLs embedded in exception messages use the same boundary.
    return re.sub(r"https?://[^\s\]\[\}\)>,;]+", _sanitize_url_match, sanitized, flags=re.IGNORECASE)


def sanitize_url(value: str) -> str:
    """Return a URL with sensitive query values and userinfo removed."""

    if not isinstance(value, str):
        raise TypeError("endpoint reference must be text")
    try:
        parsed = urlsplit(value)
    except ValueError:
        return sanitize_text(value)
    if not parsed.scheme or not parsed.netloc:
        return sanitize_text(value)
    try:
        hostname = parsed.hostname or ""
        port = f":{parsed.port}" if parsed.port is not None else ""
    except ValueError:
        return sanitize_text(value)
    netloc = hostname + port
    query = []
    for key, item in parse_qsl(parsed.query, keep_blank_values=True):
        query.append((key, REDACTED if is_sensitive_name(key) else sanitize_text(item)))
    return urlunsplit((parsed.scheme, netloc, parsed.path, urlencode(query), parsed.fragment))


def _sanitize_url_match(match: re.Match[str]) -> str:
    return sanitize_url(match.group(0))


def sanitize_value(value: Any, *, field_name: str = "") -> Any:
    """Recursively produce a JSON-safe diagnostic projection."""

    if is_sensitive_name(field_name):
        return REDACTED
    if isinstance(value, str):
        return sanitize_text(value)
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, Mapping):
        return {str(key): sanitize_value(item, field_name=str(key)) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [sanitize_value(item, field_name=field_name) for item in value]
    return sanitize_text(str(value))


def sanitize_pairs(pairs: tuple[tuple[str, Any], ...]) -> tuple[tuple[str, Any], ...]:
    return tuple((key, sanitize_value(value, field_name=key)) for key, value in pairs)


def sanitize_headers(pairs: tuple[tuple[str, str], ...]) -> tuple[tuple[str, str], ...]:
    return tuple((key, REDACTED if is_sensitive_name(key) else sanitize_text(value)) for key, value in pairs)

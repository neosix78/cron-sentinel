"""
Stable hashing for idempotency: input_hash and side_effect_hash.

Rules:
- stable_json: canonical JSON (sort_keys, compact separators, ascii). For hashing only.
- canonical_date: normalize a datetime into a 'bucket' (e.g. 'day') in a chosen tz.
- compute_input_hash: assumes the caller has already dropped volatile fields and
  normalized dates / sorted order-insensitive collections.
"""
from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timezone
from typing import Any, Literal, Mapping, Sequence
from zoneinfo import ZoneInfo

from .envelope import JSONValue, SideEffect

DEFAULT_TZ_NAME = "UTC"

DateGranularity = Literal["day", "hour", "minute"]


def stable_json(value: Any) -> str:
    """
    Canonical JSON for hashing. ensure_ascii=True so the hash stays stable
    even if encodings drift. Don't use for logs/display.
    """
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"),
        ensure_ascii=True, default=str,
    )


def canonical_date(value: str | datetime | date,
                   *,
                   granularity: DateGranularity = "day",
                   tz: ZoneInfo | None = None) -> str:
    """
    Normalize a temporal value into a local bucket string.

    For daily reports: every datetime within the same local business day
    collapses to the same 'YYYY-MM-DD'.
    """
    tz = tz or ZoneInfo(DEFAULT_TZ_NAME)
    if isinstance(value, str):
        if len(value) == 10 and value[4] == "-":
            return value if granularity == "day" else f"{value}T00"
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    elif isinstance(value, datetime):
        dt = value
    elif isinstance(value, date):
        return value.isoformat() if granularity == "day" else f"{value.isoformat()}T00"
    else:
        raise TypeError(f"canonical_date: unsupported type {type(value)}")

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    dt_local = dt.astimezone(tz)

    if granularity == "day":
        return dt_local.date().isoformat()
    if granularity == "hour":
        return dt_local.strftime("%Y-%m-%dT%H")
    if granularity == "minute":
        return dt_local.strftime("%Y-%m-%dT%H:%M")
    raise ValueError(f"invalid granularity: {granularity}")


def compute_input_hash(canonical_input: Mapping[str, JSONValue]) -> str:
    """
    Hash of an already-canonicalized input. The caller MUST have already:
    - dropped volatile fields (request_id, trace_id, runtime timestamps, temp paths, tokens)
    - normalized dates (canonical_date)
    - sorted order-insensitive collections
    """
    return hashlib.sha256(
        stable_json(dict(canonical_input)).encode("ascii")
    ).hexdigest()


def compute_side_effect_hash(side_effects: Sequence[SideEffect]) -> str | None:
    """
    Stable hash of the set of produced side effects. Used for:
    - cross-run action-level dedup
    - detecting retries that produce different effects than the first attempt
    """
    if not side_effects:
        return None

    canonical = []
    for effect in side_effects:
        canonical.append({
            "type": effect.type,
            "operation": effect.operation,
            "target": effect.target,
            "idempotency_key": effect.idempotency_key,
            "payload_signature": dict(effect.payload_signature),
        })
    canonical.sort(key=lambda item: (
        item["type"],
        item["operation"],
        item["target"],
        item["idempotency_key"] or "",
        stable_json(item["payload_signature"]),
    ))
    return hashlib.sha256(stable_json(canonical).encode("ascii")).hexdigest()

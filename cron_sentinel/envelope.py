"""
ValidationEnvelope: standard output contract for jobs/tools/adapters.

Each tracked job (directly or via an adapter) produces a ValidationEnvelope.
The runner uses status + retryable to decide skip/retry/fail-closed.
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from typing import Any, Literal, Mapping, Sequence

SCHEMA_VERSION = "1"

JSONPrimitive = str | int | float | bool | None
JSONValue = JSONPrimitive | list[Any] | dict[str, Any]

ValidationStatus = Literal["ok", "warn", "fail"]
TriggerType = Literal["cron", "manual", "chain", "retry"]
ErrorSeverity = Literal["warn", "error"]


@dataclass(frozen=True)
class ValidationError:
    code: str
    message: str
    severity: ErrorSeverity
    retryable: bool
    field: str | None = None
    details: Mapping[str, JSONValue] | None = None


@dataclass(frozen=True)
class SideEffect:
    """
    An action with an observable effect (email sent, order created, shipment printed).
    payload_signature must be a small, stable dict (hash-friendly), not the whole
    payload (privacy + size).
    """
    type: str                    # email|order|shipment|payment|report|...
    operation: str               # send|create|cancel|update|...
    target: str                  # recipient|supplier_id|order_id|...
    payload_signature: Mapping[str, JSONValue]
    idempotency_key: str | None = None


@dataclass(frozen=True)
class EntityRef:
    type: str                    # product|supplier|order|customer|invoice|...
    id: str
    source: str                  # any source identifier
    label: str | None = None


@dataclass(frozen=True)
class ValidationEnvelope:
    schema_version: str
    status: ValidationStatus
    data: JSONValue
    errors: list[ValidationError] = field(default_factory=list)
    side_effects: list[SideEffect] = field(default_factory=list)
    entity_refs: list[EntityRef] = field(default_factory=list)
    produced_by: str | None = None

    def is_retryable(self) -> bool:
        """
        A 'fail' envelope is retryable only if EVERY error with severity='error'
        has retryable=True. 'warn' errors don't influence the decision.
        """
        if self.status != "fail":
            return False
        blocking = [e for e in self.errors if e.severity == "error"]
        if not blocking:
            return False
        return all(e.retryable for e in blocking)

    def primary_error_code(self) -> str | None:
        for e in self.errors:
            if e.severity == "error":
                return e.code
        for e in self.errors:
            if e.severity == "warn":
                return e.code
        return None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, default=str)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "ValidationEnvelope":
        errors = [ValidationError(**e) for e in d.get("errors", [])]
        side_effects = [SideEffect(**s) for s in d.get("side_effects", [])]
        entity_refs = [EntityRef(**r) for r in d.get("entity_refs", [])]
        return cls(
            schema_version=d.get("schema_version", SCHEMA_VERSION),
            status=d["status"],
            data=d.get("data"),
            errors=errors,
            side_effects=side_effects,
            entity_refs=entity_refs,
            produced_by=d.get("produced_by"),
        )

    @classmethod
    def from_json(cls, s: str) -> "ValidationEnvelope":
        return cls.from_dict(json.loads(s))


def make_ok(data: JSONValue, *, produced_by: str | None = None,
            entity_refs: Sequence[EntityRef] = (),
            warnings: Sequence[ValidationError] = ()) -> ValidationEnvelope:
    """Helper: ok envelope, optionally degraded to 'warn' if warnings are passed."""
    status: ValidationStatus = "warn" if warnings else "ok"
    return ValidationEnvelope(
        schema_version=SCHEMA_VERSION,
        status=status,
        data=data,
        errors=list(warnings),
        entity_refs=list(entity_refs),
        produced_by=produced_by,
    )


def make_fail(code: str, message: str, *, retryable: bool,
              produced_by: str | None = None,
              field_name: str | None = None,
              details: Mapping[str, JSONValue] | None = None,
              data: JSONValue = None) -> ValidationEnvelope:
    """Helper: fail envelope with a single error."""
    err = ValidationError(
        code=code,
        message=message,
        severity="error",
        retryable=retryable,
        field=field_name,
        details=details,
    )
    return ValidationEnvelope(
        schema_version=SCHEMA_VERSION,
        status="fail",
        data=data,
        errors=[err],
        produced_by=produced_by,
    )

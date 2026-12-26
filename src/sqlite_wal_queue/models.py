"""Public data models and shared input validation."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

State = Literal["pending", "leased", "succeeded", "dlq", "cancelled"]
STATES: tuple[State, ...] = ("pending", "leased", "succeeded", "dlq", "cancelled")
Tags = dict[str, Any] | list[str]


@dataclass(frozen=True, slots=True)
class JobSpec:
    """Per-item options for a batch, independent of the batch defaults."""

    payload: object = field(repr=False)
    queue: str = "default"
    priority: int = 0
    delay_s: float = 0
    run_at: float | datetime | None = None
    max_attempts: int = 3
    idempotency_key: str | None = field(default=None, repr=False)
    tags: Tags | None = field(default=None, repr=False)


@dataclass(frozen=True, slots=True)
class Job:
    """Snapshot of one job. Timestamps are UTC seconds since the Unix epoch."""

    id: int
    queue: str
    state: State
    payload: Any = field(repr=False)
    priority: int
    run_at: float
    attempts: int
    max_attempts: int
    created_at: float
    updated_at: float
    finished_at: float | None
    worker_id: str | None = field(repr=False)
    lease_until: float | None
    lease_token: str | None = field(repr=False)
    idempotency_key: str | None = field(repr=False)
    tags: Tags = field(repr=False)
    result: Any = field(repr=False)
    last_error: str | None = field(repr=False)

    def to_dict(self, *, include_data: bool = True) -> dict[str, Any]:
        """Serialize for inspection. Never expose the lease token."""
        data: dict[str, Any] = {
            "id": self.id,
            "queue": self.queue,
            "state": self.state,
            "priority": self.priority,
            "run_at": self.run_at,
            "attempts": self.attempts,
            "max_attempts": self.max_attempts,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "finished_at": self.finished_at,
            "lease_until": self.lease_until,
        }
        if include_data:
            data.update(
                payload=self.payload,
                tags=self.tags,
                worker_id=self.worker_id,
                idempotency_key=self.idempotency_key,
                result=self.result,
                last_error=self.last_error,
            )
        return data


@dataclass(slots=True)
class WorkerStats:
    """Counts for a worker run, including jobs recovered from other workers."""

    claimed: int = 0
    succeeded: int = 0
    failed: int = 0
    timed_out: int = 0
    lost_leases: int = 0
    reaped: int = 0


def _integer(value: int, name: str, *, minimum: int = 1, maximum: int = 2**63 - 1) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
        raise ValueError(f"{name} must be an integer between {minimum} and {maximum}")
    return value


def _number(value: float, name: str, *, positive: bool = False) -> float:
    try:
        if (
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and math.isfinite(value)
            and (value > 0 or (not positive and value == 0))
        ):
            return float(value)
    except OverflowError:
        pass
    raise ValueError(
        f"{name} must be a finite {'positive' if positive else 'nonnegative'} number"
    )


def _name(value: str, name: str) -> str:
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise ValueError(f"{name} must be a nonempty string without NULs")
    return value


def _encode(value: object) -> str:
    """Reject lossy object keys, non-finite numbers and unserializable values."""

    def validate_keys(item: object) -> None:
        if isinstance(item, dict):
            for key, child in item.items():
                if not isinstance(key, str):
                    raise ValueError("JSON object keys must be strings")
                validate_keys(child)
        elif isinstance(item, (list, tuple)):
            for child in item:
                validate_keys(child)

    try:
        encoded = json.dumps(value, allow_nan=False, separators=(",", ":"))
        validate_keys(value)
    except (TypeError, ValueError, RecursionError, OverflowError) as exc:
        raise ValueError("expected a JSON value with string keys and finite numbers") from exc
    return encoded

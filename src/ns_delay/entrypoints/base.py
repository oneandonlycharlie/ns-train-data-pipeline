"""Unified entrypoint contract: every pipeline entrypoint implements run(config) -> RunResult."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Protocol, runtime_checkable
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, model_validator

from ns_delay.config import AppConfig, EnvironmentName


class RunStatus(StrEnum):
    """Standard lifecycle status values persisted to ops.run_log."""

    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"


class RunResult(BaseModel):
    """Structured return value for every ns_delay pipeline entrypoint."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    run_id: str = Field(default_factory=lambda: uuid4().hex, min_length=1)
    job: str = Field(min_length=1)
    env: EnvironmentName
    status: RunStatus
    started_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    finished_at: datetime | None = None
    params: dict[str, Any] = Field(default_factory=dict)
    rows_processed: int = Field(default=0, ge=0)
    metrics: dict[str, float | int | str] = Field(default_factory=dict)
    error_message: str | None = None

    @model_validator(mode="after")
    def _validate_timestamps(self) -> RunResult:
        if self.finished_at is not None and self.finished_at < self.started_at:
            raise ValueError("finished_at must not be earlier than started_at")
        if self.status is RunStatus.FAILED and not self.error_message:
            raise ValueError("error_message is required when status is 'failed'")
        return self

    @property
    def duration_seconds(self) -> float | None:
        """Elapsed wall-clock duration in seconds, if finished_at is recorded."""
        if self.finished_at is None:
            return None
        return (self.finished_at - self.started_at).total_seconds()

# contract for any function that takes in AppConfig and returns RunResult
EntrypointFn = Callable[[AppConfig], RunResult] 


@runtime_checkable
class EntrypointModule(Protocol):
    """Structural protocol for pipeline entrypoint modules exposing run(config) -> RunResult."""

    def run(self, config: AppConfig) -> RunResult:
        """Execute a pipeline step with validated configuration and return a RunResult."""
        ...

import math
from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, StrictInt, model_validator


class JobStatus(StrEnum):
    IN_QUEUE = "IN_QUEUE"
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    # In Runpod's documented list, but never observed live: a job that exceeds its execution
    # timeout ends FAILED (docs/design.md, "Probed rules"). The emulator never produces it.
    TIMED_OUT = "TIMED_OUT"
    CANCELLED = "CANCELLED"


TERMINAL: frozenset[JobStatus] = frozenset(
    {JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.TIMED_OUT, JobStatus.CANCELLED}
)

StrictNonNegativeInt = Annotated[StrictInt, Field(ge=0)]


def _has_non_finite(value: object) -> bool:
    if isinstance(value, float):
        return not math.isfinite(value)
    if isinstance(value, list):
        return any(_has_non_finite(item) for item in value)
    if isinstance(value, dict):
        return any(_has_non_finite(item) for item in value.values())
    return False


class Behavior(BaseModel):
    """What the scripted worker does for one attempt of a job."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    queueDelayMs: StrictNonNegativeInt = 0
    executionMs: StrictNonNegativeInt = 0
    outcome: Literal["COMPLETED", "FAILED"] = "COMPLETED"
    output: JsonValue = None
    error: str | None = None

    @model_validator(mode="after")
    def _output_is_finite(self) -> "Behavior":
        if _has_non_finite(self.output):
            raise ValueError("output must not contain NaN or infinite numbers")
        return self


@dataclass
class Job:
    id: str
    endpoint_id: str
    body: dict
    sync: bool
    submit_seq: int  # immutable, store-wide
    queue_seq: int  # set on each enqueue; the FIFO key
    status: JobStatus
    submitted_ms: int  # the original submission; a retry does not move it
    started_ms: int | None
    ended_ms: int | None
    behavior: Behavior
    output: object
    error: str | None
    attempt: int  # 1-based
    timeout_ms: int | None  # effective execution timeout, set when the attempt starts
    history: list[tuple[JobStatus, int]]
    removed_ms: int | None
    removed_reason: Literal["ttl", "retention", "purge"] | None


def status_body(job: Job) -> dict:
    """The job's status as the status routes show it.

    A scripted `error` is never included: the probe saw unnamed keys on `FAILED` and the
    design does not invent them. `delayTime` runs from the original submission, also for a
    retried attempt, as observed live.
    """
    body: dict[str, object] = {"id": job.id, "status": job.status.value}
    if job.started_ms is None:
        return body
    if job.status is JobStatus.IN_PROGRESS:
        body["delayTime"] = job.started_ms - job.submitted_ms
        return body
    if job.status in TERMINAL and job.ended_ms is not None:
        body["delayTime"] = job.started_ms - job.submitted_ms
        body["executionTime"] = job.ended_ms - job.started_ms
    if job.status is JobStatus.COMPLETED:
        body["output"] = job.output
    return body

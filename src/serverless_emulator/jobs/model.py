import math
from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, StrictBool, StrictInt, model_validator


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


# What a scripted worker reports and an external worker decides for itself.
_SCRIPTED_FIELDS = (
    "executionMs",
    "outcome",
    "output",
    "error",
    "stream",
    "returnAggregateStream",
)


class Behavior(BaseModel):
    """What the scripted worker does for one attempt of a job.

    With `stream` set the job is a streaming job: its yields, in order, spread evenly over
    `executionMs` with the last due as the attempt ends; a `FAILED` stream fails one
    interval after its last yield instead (n yields, n + 1 intervals). Its final `output`
    is derived from them (`[]`, or every yield with `returnAggregateStream`), so `output`
    must stay unset.

    With `worker` set to `"external"` the attempt goes to the developer's own worker,
    which takes it over the worker routes and decides its duration and result, so the
    fields that script those must keep their defaults; `queueDelayMs` still applies.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    queueDelayMs: StrictNonNegativeInt = 0
    executionMs: StrictNonNegativeInt = 0
    outcome: Literal["COMPLETED", "FAILED"] = "COMPLETED"
    output: JsonValue = None
    error: str | None = None
    stream: list[JsonValue] | None = None
    returnAggregateStream: StrictBool = False
    worker: Literal["scripted", "external"] = "scripted"

    @model_validator(mode="after")
    def _check(self) -> "Behavior":
        if self.worker == "external":
            # Compared against the defaults, not presence, so a behavior read back from the
            # control API stays valid to resubmit.
            scripted = [
                name
                for name in _SCRIPTED_FIELDS
                if getattr(self, name) != type(self).model_fields[name].default
            ]
            if scripted:
                raise ValueError(
                    f"an external worker decides {', '.join(scripted)}; leave them unset"
                )
        if _has_non_finite(self.output):
            raise ValueError("output must not contain NaN or infinite numbers")
        if self.stream is not None:
            if _has_non_finite(self.stream):
                raise ValueError("stream must not contain NaN or infinite numbers")
            if self.output is not None:
                raise ValueError("output is derived from stream; set one or the other")
        return self

    def final_output(self) -> object:
        """The job's `output` when this attempt completes."""
        if self.stream is None:
            return self.output
        return list(self.stream) if self.returnAggregateStream else []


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


# `FAILED` bodies carry a string `error`; the live text was masked, so this is the
# emulator's own for a failure scripted without one and for an execution timeout.
DEFAULT_FAILED_ERROR = "job failed"


def status_body(job: Job) -> dict:
    """The job's status as the status routes show it.

    `FAILED` carries `error`, the scripted one or `DEFAULT_FAILED_ERROR` (docs/design.md,
    "`FAILED` carries `error`"). `delayTime` runs from the original submission, also for a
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
    elif job.status is JobStatus.FAILED:
        body["error"] = job.error if job.error is not None else DEFAULT_FAILED_ERROR
    return body

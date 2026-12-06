from dataclasses import dataclass
from typing import Protocol

from serverless_emulator.jobs.model import Behavior, JobStatus


@dataclass(frozen=True)
class ExecutionInput:
    """What the scheduler hands a worker; `behavior` is a deep copy it owns."""

    job_id: str
    endpoint_id: str
    attempt: int
    behavior: Behavior


@dataclass(frozen=True)
class Execution:
    duration_ms: int
    outcome: JobStatus
    output: object
    error: str | None
    # The attempt's yields, or None for a job that does not stream.
    stream: tuple[object, ...] | None = None


class Worker(Protocol):
    def execute(self, work: ExecutionInput) -> Execution: ...


class ScriptedWorker:
    """Reports exactly what the behavior says. The scheduler applies the execution timeout."""

    def execute(self, work: ExecutionInput) -> Execution:
        behavior = work.behavior
        return Execution(
            duration_ms=behavior.executionMs,
            outcome=JobStatus(behavior.outcome),
            output=behavior.final_output(),
            error=behavior.error,
            stream=None if behavior.stream is None else tuple(behavior.stream),
        )

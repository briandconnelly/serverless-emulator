import re

import pytest
from pydantic import ValidationError

from serverless_emulator.ids import new_job_id
from serverless_emulator.jobs.model import TERMINAL, Behavior, Job, JobStatus, status_body


def _job(status: JobStatus, **overrides: object) -> Job:
    fields: dict = {
        "id": "j1",
        "endpoint_id": "ep",
        "body": {},
        "sync": False,
        "submit_seq": 1,
        "queue_seq": 1,
        "status": status,
        "submitted_ms": 100,
        "started_ms": None,
        "ended_ms": None,
        "behavior": Behavior(),
        "output": None,
        "error": None,
        "attempt": 1,
        "timeout_ms": None,
        "history": [],
        "removed_ms": None,
        "removed_reason": None,
    }
    fields.update(overrides)
    return Job(**fields)


def test_new_job_id_format() -> None:
    first = new_job_id()
    assert re.fullmatch(r"^[0-9a-f-]{36}-u1$", first)
    assert new_job_id() != first


def test_terminal_set() -> None:
    assert TERMINAL == {
        JobStatus.COMPLETED,
        JobStatus.FAILED,
        JobStatus.TIMED_OUT,
        JobStatus.CANCELLED,
    }


@pytest.mark.parametrize(
    "raw",
    [
        {"foo": 1},
        {"executionMs": -1},
        {"queueDelayMs": -1},
        {"executionMs": True},
        {"executionMs": 1.5},
        {"outcome": "TIMED_OUT"},
        {"output": [1, [float("nan")]]},
        {"output": [float("inf")]},
        {"output": {"a": {"b": [float("-inf")]}}},
    ],
)
def test_behavior_rejects_unknown_fields_and_bad_ms(raw: dict) -> None:
    with pytest.raises(ValidationError):
        Behavior(**raw)


def test_behavior_defaults_and_frozen() -> None:
    behavior = Behavior(output={"a": [1, 2.5, None, "x"]})
    assert (behavior.queueDelayMs, behavior.executionMs, behavior.outcome) == (0, 0, "COMPLETED")
    assert behavior.error is None
    with pytest.raises(ValidationError):
        behavior.executionMs = 5  # ty: ignore[invalid-assignment]  # frozen model: asserting it raises


def test_status_body_in_queue() -> None:
    assert status_body(_job(JobStatus.IN_QUEUE)) == {"id": "j1", "status": "IN_QUEUE"}


def test_status_body_in_progress() -> None:
    body = status_body(_job(JobStatus.IN_PROGRESS, started_ms=130))
    assert body == {"id": "j1", "status": "IN_PROGRESS", "delayTime": 30}


def test_status_body_completed() -> None:
    body = status_body(
        _job(JobStatus.COMPLETED, started_ms=130, ended_ms=180, output={"x": 1}),
    )
    assert body == {
        "id": "j1",
        "status": "COMPLETED",
        "delayTime": 30,
        "executionTime": 50,
        "output": {"x": 1},
    }


def test_status_body_completed_null_output() -> None:
    body = status_body(_job(JobStatus.COMPLETED, started_ms=100, ended_ms=100))
    assert body["output"] is None
    assert set(body) == {"id", "status", "delayTime", "executionTime", "output"}


def test_status_body_failed_has_no_error() -> None:
    body = status_body(_job(JobStatus.FAILED, started_ms=130, ended_ms=180, error="boom"))
    assert body == {"id": "j1", "status": "FAILED", "delayTime": 30, "executionTime": 50}


def test_status_body_timed_out() -> None:
    body = status_body(_job(JobStatus.TIMED_OUT, started_ms=130, ended_ms=700))
    assert body == {"id": "j1", "status": "TIMED_OUT", "delayTime": 30, "executionTime": 570}


def test_status_body_cancelled_before_start() -> None:
    body = status_body(_job(JobStatus.CANCELLED, ended_ms=150))
    assert body == {"id": "j1", "status": "CANCELLED"}


def test_status_body_cancelled_after_start() -> None:
    body = status_body(_job(JobStatus.CANCELLED, started_ms=130, ended_ms=160))
    assert body == {"id": "j1", "status": "CANCELLED", "delayTime": 30, "executionTime": 30}

import re

import pytest
from pydantic import ValidationError

from serverless_emulator.ids import new_job_id
from serverless_emulator.jobs.model import (
    DEFAULT_FAILED_ERROR,
    TERMINAL,
    Behavior,
    Job,
    JobStatus,
    status_body,
)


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
        {"stream": [1, float("nan")]},
        {"stream": [1], "output": 1},
        {"stream": {"a": 1}},
        {"returnAggregateStream": "yes"},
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


def test_status_body_failed_carries_error() -> None:
    body = status_body(_job(JobStatus.FAILED, started_ms=130, ended_ms=180, error="boom"))
    assert body == {
        "id": "j1",
        "status": "FAILED",
        "delayTime": 30,
        "executionTime": 50,
        "error": "boom",
    }
    unscripted = status_body(_job(JobStatus.FAILED, started_ms=130, ended_ms=180))
    assert unscripted["error"] == DEFAULT_FAILED_ERROR


def test_status_body_timed_out() -> None:
    body = status_body(_job(JobStatus.TIMED_OUT, started_ms=130, ended_ms=700))
    assert body == {"id": "j1", "status": "TIMED_OUT", "delayTime": 30, "executionTime": 570}


def test_status_body_cancelled_before_start() -> None:
    body = status_body(_job(JobStatus.CANCELLED, ended_ms=150))
    assert body == {"id": "j1", "status": "CANCELLED"}


def test_status_body_cancelled_after_start() -> None:
    body = status_body(_job(JobStatus.CANCELLED, started_ms=130, ended_ms=160))
    assert body == {"id": "j1", "status": "CANCELLED", "delayTime": 30, "executionTime": 30}


def test_stream_behavior_derives_its_final_output() -> None:
    assert Behavior().stream is None
    assert Behavior(output=3).final_output() == 3
    assert Behavior(stream=[1, {"a": 2}]).final_output() == []
    assert Behavior(stream=[1, {"a": 2}], returnAggregateStream=True).final_output() == [
        1,
        {"a": 2},
    ]
    assert Behavior(stream=[]).final_output() == []  # a streaming job with no yields


def test_scripted_worker_reports_the_yields() -> None:
    from serverless_emulator.jobs.worker import ExecutionInput, ScriptedWorker

    def run(behavior: Behavior):
        return ScriptedWorker().execute(ExecutionInput("j", "e", 1, behavior))

    plain = run(Behavior(output="x"))
    assert (plain.stream, plain.output) == (None, "x")
    streaming = run(Behavior(stream=["a", "b"], returnAggregateStream=True, executionMs=4))
    assert (streaming.stream, streaming.output) == (("a", "b"), ["a", "b"])


def test_external_worker_behavior_defaults_to_scripted() -> None:
    assert Behavior().worker == "scripted"
    external = Behavior(worker="external", queueDelayMs=250)
    assert (external.worker, external.queueDelayMs) == ("external", 250)


@pytest.mark.parametrize(
    "scripted",
    [
        {"executionMs": 1},
        {"outcome": "FAILED"},
        {"output": 0},
        {"error": "boom"},
        {"stream": []},
        {"returnAggregateStream": True},
    ],
)
def test_external_worker_rejects_scripted_fields(scripted: dict) -> None:
    with pytest.raises(ValidationError, match="external worker decides"):
        Behavior(worker="external", **scripted)


def test_external_worker_behavior_round_trips_its_dump() -> None:
    # Defaults are compared by value, so what the control API returns is valid to resubmit.
    dumped = Behavior(worker="external", queueDelayMs=5).model_dump(mode="json")
    assert dumped["output"] is None and dumped["executionMs"] == 0
    assert Behavior(**dumped) == Behavior(worker="external", queueDelayMs=5)


def test_behavior_rejects_unknown_worker() -> None:
    with pytest.raises(ValidationError):
        Behavior(worker="container")  # ty: ignore[invalid-argument-type]  # asserting it raises

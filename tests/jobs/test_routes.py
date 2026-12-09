"""The job API on `/v2/{endpoint_id}/...` for queue endpoints, over a manual clock."""

import asyncio
import dataclasses
import signal
import socket
import threading
import time
from collections.abc import Callable
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from serverless_emulator.__main__ import Emulator
from serverless_emulator.app import EmulatorState, create_api_app
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.jobs.behaviors import ScriptedBehaviors
from serverless_emulator.jobs.model import Behavior
from serverless_emulator.jobs.scheduler import Scheduler
from serverless_emulator.kinds import KINDS
from serverless_emulator.spec import Spec

AUTH = {"Authorization": "Bearer test"}
PROBLEM = "application/problem+json"
MIB = 1024 * 1024
ENDPOINT_BODY = {
    "name": "jobs-ep",
    "image": "example/worker:1",
    "type": "QUEUE",
    "cpu": [{"id": "cpu3c", "vcpuCount": 2}],
    "scaling": {"type": "QUEUE_DELAY", "queueDelay": 4},
    "workers": {"max": 1},
}
WALL_S = 10.0
LB_ENDPOINT_BODY = {
    **ENDPOINT_BODY,
    "name": "lb-jobs-ep",
    "type": "LOAD_BALANCER",
    "scaling": {"type": "REQUEST_COUNT", "requestCount": 2},
}


def wait_until(predicate: Callable[[], bool], timeout_s: float = 5.0) -> None:
    """Poll `predicate` until it holds, failing after `timeout_s` of wall time."""
    deadline = time.monotonic() + timeout_s
    pause = threading.Event()
    while not predicate():
        assert time.monotonic() < deadline, "condition not reached in time"
        pause.wait(0.01)


class Background:
    """Run `target` on a thread; `join` re-raises its exception or returns its result."""

    def __init__(self, target: Callable[[], Any]) -> None:
        self._target = target
        self._result: Any = None
        self._error: BaseException | None = None
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        try:
            self._result = self._target()
        except BaseException as exc:  # re-raised in the test by join()
            self._error = exc

    @property
    def done(self) -> bool:
        return not self._thread.is_alive()

    def join(self, timeout_s: float = WALL_S) -> Any:
        self._thread.join(timeout_s)
        assert not self._thread.is_alive(), "background thread did not finish in time"
        if self._error is not None:
            raise self._error
        return self._result


@dataclasses.dataclass
class Jobs:
    state: EmulatorState
    client: TestClient
    other: TestClient  # for requests made while `client` is busy on another thread
    endpoint_id: str

    def url(self, path: str) -> str:
        return f"/v2/{self.endpoint_id}/{path}"

    def run(self, body: object = None, **kwargs: Any) -> httpx.Response:
        if body is None:
            body = {"input": {"n": 1}}
        return self.client.post(self.url("run"), json=body, **kwargs)

    def job_id(self, body: object = None) -> str:
        response = self.run(body)
        assert response.status_code == 200, response.text
        return response.json()["id"]

    def status(self, job_id: str) -> dict:
        response = self.client.get(self.url(f"status/{job_id}"))
        assert response.status_code == 200, response.text
        return response.json()

    def script(self, **behavior: Any) -> None:
        scripted(self.state).set_default(self.endpoint_id, Behavior(**behavior))

    def patch(self, body: dict) -> None:
        response = self.other.patch(f"/v2/serverless/{self.endpoint_id}", json=body)
        assert response.status_code == 200, response.text


def scripted(state: EmulatorState) -> ScriptedBehaviors:
    assert isinstance(state.behaviors, ScriptedBehaviors)
    return state.behaviors


def make_jobs(
    spec: Spec, config: EmulatorConfig | None = None, endpoint: dict | None = None
) -> Jobs:
    config = config or EmulatorConfig(clock="manual")
    state = EmulatorState.create(config, spec)
    app = create_api_app(config, state)
    client = TestClient(app, headers=AUTH)
    created = client.post("/v2/serverless", json=endpoint or ENDPOINT_BODY)
    assert created.status_code == 201, created.text
    return Jobs(state, client, TestClient(app, headers=AUTH), created.json()["id"])


@pytest.fixture
def jobs(spec: Spec) -> Jobs:
    return make_jobs(spec)


@pytest.fixture
def _lb_jobs(spec: Spec) -> Jobs:
    return make_jobs(spec, endpoint=LB_ENDPOINT_BODY)


@pytest.fixture
def client(_lb_jobs: Jobs) -> TestClient:
    return _lb_jobs.client


@pytest.fixture
def lb_endpoint(_lb_jobs: Jobs) -> str:
    return _lb_jobs.endpoint_id


def assert_problem(response: httpx.Response, status: int, title: str) -> dict:
    assert response.status_code == status, response.text
    assert response.headers["content-type"] == PROBLEM
    body = response.json()
    assert body["title"] == title
    assert body["status"] == status
    assert body["detail"]
    return body


def padded_body(size: int) -> bytes:
    """A valid JSON job body of exactly `size` bytes."""
    prefix, suffix = b'{"input": "', b'"}'
    return prefix + b"x" * (size - len(prefix) - len(suffix)) + suffix


# --- shapes, auth --------------------------------------------------------------------


def test_run_status_shapes(jobs: Jobs) -> None:
    response = jobs.run({"input": {"n": 1}})
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    body = response.json()
    assert body == {"id": body["id"], "status": "IN_QUEUE"}
    assert body["id"].endswith("-u1")

    status = jobs.client.get(jobs.url(f"status/{body['id']}"))
    assert status.status_code == 200
    assert status.headers["content-type"] == "application/json"
    assert status.json() == {
        "id": body["id"],
        "status": "COMPLETED",
        "delayTime": 0,
        "executionTime": 0,
        "output": {"n": 1},
    }
    (record,) = jobs.state.scheduler.snapshot(jobs.endpoint_id)
    assert record["statusReads"] == 1


def test_bare_key_and_bearer_accepted_none_401(spec: Spec) -> None:
    config = EmulatorConfig(clock="manual", api_key="k")
    client = TestClient(create_api_app(config, EmulatorState.create(config, spec)))
    created = client.post(
        "/v2/serverless", json=ENDPOINT_BODY, headers={"Authorization": "Bearer k"}
    )
    health = f"/v2/{created.json()['id']}/health"
    assert client.get(health, headers={"Authorization": "Bearer k"}).status_code == 200
    assert client.get(health, headers={"Authorization": "k"}).status_code == 200
    assert_problem(client.get(health), 401, "Unauthorized")
    for bad in ("wrong", "Bearer wrong", "", "Basic k", "Bearer  k", "k k"):
        assert_problem(client.get(health, headers={"Authorization": bad}), 401, "Unauthorized")


def test_management_still_bearer_only(jobs: Jobs) -> None:
    response = jobs.client.get("/v2/templates", headers={"Authorization": "test"})
    assert_problem(response, 401, "Unauthorized")


# --- order of checks on run/runsync -------------------------------------------------


def test_paused_endpoint_409_before_validation(jobs: Jobs) -> None:
    jobs.patch({"workers": {"max": 0}})
    for op in ("run", "runsync"):
        for raw in (padded_body(11 * MIB), b"[]"):
            response = jobs.client.post(jobs.url(op), content=raw)
            body = assert_problem(response, 409, "Conflict")
            assert body["code"] == "ENDPOINT_PAUSED"
    # Reads still work on a paused endpoint.
    assert jobs.client.get(jobs.url("health")).status_code == 200


def test_unknown_endpoint_404(jobs: Jobs) -> None:
    for method, path in (
        ("POST", "run"),
        ("POST", "runsync"),
        ("GET", "status/abc"),
        ("POST", "cancel/abc"),
        ("POST", "retry/abc"),
        ("POST", "purge-queue"),
        ("GET", "health"),
    ):
        response = jobs.client.request(method, f"/v2/nope/{path}", content=b"[]")
        assert_problem(response, 404, "Not Found")


def test_kind_without_operation_501(jobs: Jobs, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(KINDS["QUEUE"], "job_operations", frozenset({"health"}))
    body = assert_problem(jobs.run(), 501, "Not Implemented")
    assert body["code"] == "emulator_unsupported"
    assert jobs.client.get(jobs.url("health")).status_code == 200


@pytest.mark.parametrize(
    "path",
    [
        "/run",
        "/runsync",
        "/status/x",
        "/stream/x",
        "/cancel/x",
        "/retry/x",
        "/purge-queue",
        "/openai/v1/models",
    ],
)
def test_queue_routes_on_lb_endpoint_are_400(
    client: TestClient, lb_endpoint: str, path: str
) -> None:
    method = "GET" if "models" in path or "status" in path or "stream" in path else "POST"
    response = client.request(method, f"/v2/{lb_endpoint}{path}")
    assert response.status_code == 400, response.text
    assert response.headers["content-type"] == "application/problem+json"
    assert response.json()["detail"] == "not allowed for QB API"


def test_health_on_lb_endpoint_is_200(client: TestClient, lb_endpoint: str) -> None:
    response = client.get(f"/v2/{lb_endpoint}/health")
    assert response.status_code == 200, response.text
    assert set(response.json()) == {"jobs", "workers"}


def test_status_sync_on_lb_endpoint_is_400(client: TestClient, lb_endpoint: str) -> None:
    response = client.get(f"/v2/{lb_endpoint}/status-sync/x")
    body = assert_problem(response, 400, "Bad Request")
    assert body["detail"] == "not allowed for QB API"


def test_run_oversized_400(jobs: Jobs) -> None:
    assert_problem(
        jobs.client.post(jobs.url("run"), content=padded_body(10 * MIB + 1)), 400, "Bad Request"
    )
    assert jobs.client.post(jobs.url("run"), content=padded_body(10 * MIB)).status_code == 200


def test_runsync_limit_is_20_mib(jobs: Jobs) -> None:
    ok = jobs.client.post(jobs.url("runsync"), content=padded_body(20 * MIB))
    assert ok.status_code == 200, ok.text
    assert ok.json()["status"] == "COMPLETED"
    too_big = jobs.client.post(jobs.url("runsync"), content=padded_body(20 * MIB + 1))
    assert_problem(too_big, 400, "Bad Request")


def test_run_without_input_accepted(jobs: Jobs) -> None:
    run = jobs.run({})
    assert run.status_code == 200
    assert run.json()["status"] == "IN_QUEUE"
    runsync = jobs.client.post(jobs.url("runsync"), json={})
    assert runsync.status_code == 200
    assert runsync.json()["status"] == "COMPLETED"
    assert runsync.json()["output"] is None
    assert "X-Emulator-Warning" not in run.headers


def test_unknown_top_level_field_warns(jobs: Jobs) -> None:
    response = jobs.run({"input": {}, "extra": 1, "lowPriority": True})
    assert response.status_code == 200
    warning = response.headers["X-Emulator-Warning"]
    assert "extra" in warning
    assert "lowPriority" in warning
    (record,) = jobs.state.scheduler.snapshot(jobs.endpoint_id)
    assert record["request"] == {"input": {}, "extra": 1, "lowPriority": True}


@pytest.mark.parametrize(
    "policy",
    [
        None,
        [],
        {"executionTimeout": 4999},
        {"executionTimeout": True},
        {"executionTimeout": 5000.0},
        {"executionTimeout": "5000"},
        {"executionTimeout": 604_800_001},
        {"ttl": 9999},
        {"ttl": 604_800_001},
    ],
)
def test_policy_validation_400(jobs: Jobs, policy: object) -> None:
    for op in ("run", "runsync"):
        response = jobs.client.post(jobs.url(op), json={"input": {}, "policy": policy})
        assert_problem(response, 400, "Bad Request")
    assert jobs.state.scheduler.snapshot(jobs.endpoint_id) == []


def test_policy_bounds_accepted(jobs: Jobs) -> None:
    for policy in (
        {"executionTimeout": 5000, "ttl": 10_000},
        {"executionTimeout": 604_800_000, "ttl": 604_800_000},
        {},
    ):
        assert jobs.run({"input": {}, "policy": policy}).status_code == 200


@pytest.mark.parametrize(
    ("field", "body"),
    [
        ("webhook", {"input": {}, "webhook": "https://example.com/hook"}),
        ("s3Config", {"input": {}, "s3Config": {"bucketName": "b"}}),
        ("lowPriority", {"input": {}, "policy": {"lowPriority": True}}),
    ],
)
def test_job_field_gates(spec: Spec, field: str, body: dict) -> None:
    strict = make_jobs(spec)
    problem = assert_problem(strict.run(body), 501, "Not Implemented")
    assert problem["code"] == "emulator_unsupported"
    assert field in problem["detail"]
    assert strict.state.scheduler.snapshot(strict.endpoint_id) == []

    lenient = make_jobs(spec, EmulatorConfig(clock="manual", strict=False))
    response = lenient.run(body)
    assert response.status_code == 200
    assert field in response.headers["X-Emulator-Warning"]
    (record,) = lenient.state.scheduler.snapshot(lenient.endpoint_id)
    assert field in str(record["request"])


@pytest.mark.parametrize(
    "raw", [b'{"input": {"a": NaN}}', b'{"input": Infinity}', b'{"input": [1e400]}']
)
def test_non_finite_numbers_rejected(jobs: Jobs, raw: bytes) -> None:
    for op in ("run", "runsync"):
        response = jobs.client.post(jobs.url(op), content=raw)
        body = assert_problem(response, 422, "Unprocessable Entity")
        assert body["detail"] == "Request body is not valid JSON."
    assert jobs.state.scheduler.snapshot(jobs.endpoint_id) == []


def test_non_object_body_422(jobs: Jobs) -> None:
    for raw in (b"[]", b'"x"', b"null", b"", b"{"):
        assert_problem(jobs.client.post(jobs.url("run"), content=raw), 422, "Unprocessable Entity")


# --- runsync -------------------------------------------------------------------------


def test_runsync_completes_within_wait(jobs: Jobs) -> None:
    jobs.script(executionMs=3000, output={"done": True})
    pending = Background(lambda: jobs.client.post(jobs.url("runsync"), json={"input": {}}))
    wait_until(lambda: jobs.state.scheduler.pending_waiters() == 1)
    jobs.state.scheduler.advance(3000)
    response = pending.join()
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    body = response.json()
    assert body == {
        "id": body["id"],
        "status": "COMPLETED",
        "delayTime": 0,
        "executionTime": 3000,
        "output": {"done": True},
    }
    assert jobs.state.scheduler.pending_waiters() == 0


def test_runsync_wait_expiry(jobs: Jobs) -> None:
    jobs.script(executionMs=10_000)
    pending = Background(
        lambda: jobs.client.post(jobs.url("runsync?wait=2000"), json={"input": {}})
    )
    wait_until(lambda: jobs.state.scheduler.pending_waiters() == 1)
    jobs.state.scheduler.advance(2000)
    response = pending.join()
    assert response.status_code == 200
    body = response.json()
    assert body == {"id": body["id"], "status": "IN_PROGRESS", "delayTime": 0}
    jobs.state.scheduler.advance(8000)
    assert jobs.status(body["id"])["status"] == "COMPLETED"


@pytest.mark.parametrize("wait", ["999", "570001", "abc", "1000.0", "-5", "", "9" * 5000])
def test_runsync_wait_out_of_range_400(jobs: Jobs, wait: str) -> None:
    response = jobs.client.post(jobs.url(f"runsync?wait={wait}"), json={"input": {}})
    assert_problem(response, 400, "Bad Request")
    assert jobs.state.scheduler.snapshot(jobs.endpoint_id) == []


def test_runsync_returns_404_when_endpoint_deleted_while_waiting(jobs: Jobs) -> None:
    jobs.script(executionMs=60_000)
    pending = Background(lambda: jobs.client.post(jobs.url("runsync"), json={"input": {}}))
    wait_until(lambda: jobs.state.scheduler.pending_waiters() == 1)
    deleted = jobs.other.delete(f"/v2/serverless/{jobs.endpoint_id}")
    assert deleted.status_code == 204
    assert_problem(pending.join(), 404, "Not Found")
    assert jobs.state.scheduler.pending_waiters() == 0


# --- other operations ----------------------------------------------------------------


def test_unknown_job_400_gone_404(spec: Spec) -> None:
    jobs = make_jobs(spec)
    assert_problem(jobs.client.get(jobs.url("status/never-issued")), 400, "Bad Request")
    assert_problem(jobs.client.post(jobs.url("cancel/never-issued")), 400, "Bad Request")
    assert_problem(jobs.client.post(jobs.url("retry/never-issued")), 400, "Bad Request")

    # Issued on another endpoint: unknown here.
    other = jobs.other.post("/v2/serverless", json={**ENDPOINT_BODY, "name": "other-ep"})
    foreign = jobs.client.post(f"/v2/{other.json()['id']}/run", json={"input": {}})
    assert_problem(jobs.client.get(jobs.url(f"status/{foreign.json()['id']}")), 400, "Bad Request")

    # Issued here, then purged: gone.
    jobs.script(executionMs=60_000)
    jobs.job_id()  # occupies the only worker
    queued = jobs.job_id()
    assert jobs.client.post(jobs.url("purge-queue")).json()["removed"] == 1
    for method, path in (("GET", "status"), ("POST", "cancel"), ("POST", "retry")):
        response = jobs.client.request(method, jobs.url(f"{path}/{queued}"))
        assert_problem(response, 404, "Not Found")


def test_cancel_and_retry_routes(jobs: Jobs) -> None:
    jobs.script(executionMs=30_000)
    running = jobs.job_id()
    jobs.state.scheduler.advance(1000)
    cancelled = jobs.client.post(jobs.url(f"cancel/{running}"))
    assert cancelled.status_code == 200
    assert cancelled.headers["content-type"] == "application/json"
    assert cancelled.json() == {
        "id": running,
        "status": "CANCELLED",
        "delayTime": 0,
        "executionTime": 1000,
    }
    again = jobs.client.post(jobs.url(f"cancel/{running}"))
    assert again.status_code == 200
    assert again.json() == {"status": "CANCELLED"}

    jobs.script(outcome="FAILED", error="boom")
    failed = jobs.job_id()
    assert jobs.status(failed) == {
        "id": failed,
        "status": "FAILED",
        "delayTime": 0,
        "executionTime": 0,
        "error": "boom",
    }
    jobs.script(output="second")
    retried = jobs.client.post(jobs.url(f"retry/{failed}"))
    assert retried.status_code == 200
    assert retried.json() == {"id": failed, "status": "IN_QUEUE"}
    assert jobs.status(failed)["output"] == "second"
    assert_problem(jobs.client.post(jobs.url(f"retry/{failed}")), 400, "Bad Request")
    assert jobs.status(failed)["status"] == "COMPLETED"


def test_purge_queue_body(jobs: Jobs) -> None:
    jobs.script(executionMs=60_000)
    occupier = jobs.job_id()
    queued = [jobs.job_id() for _ in range(3)]
    response = jobs.client.post(jobs.url("purge-queue"))
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json() == {"removed": 3, "status": "completed"}
    assert jobs.status(occupier)["status"] == "IN_PROGRESS"
    assert_problem(jobs.client.get(jobs.url(f"status/{queued[0]}")), 404, "Not Found")
    assert jobs.client.post(jobs.url("purge-queue")).json() == {"removed": 0, "status": "completed"}


def test_health_body(spec: Spec) -> None:
    jobs = make_jobs(spec, endpoint={**ENDPOINT_BODY, "workers": {"min": 2, "max": 1}})
    jobs.script(outcome="FAILED")
    failed = jobs.job_id()
    jobs.script(executionMs=0)
    jobs.job_id()  # completes at once
    jobs.client.post(jobs.url(f"retry/{failed}"))
    jobs.script(executionMs=60_000)
    jobs.job_id()  # running
    jobs.job_id()  # queued
    response = jobs.client.get(jobs.url("health"))
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json() == {
        "jobs": {"completed": 2, "failed": 1, "inProgress": 1, "inQueue": 1, "retried": 1},
        "workers": {"idle": 1, "running": 1},
    }


def test_lowering_and_raising_workers_max(spec: Spec) -> None:
    jobs = make_jobs(spec, endpoint={**ENDPOINT_BODY, "workers": {"max": 2}})
    jobs.script(executionMs=1000)
    ids = [jobs.job_id() for _ in range(6)]

    def statuses() -> list[str]:
        return [jobs.status(job_id)["status"] for job_id in ids]

    assert statuses() == ["IN_PROGRESS"] * 2 + ["IN_QUEUE"] * 4
    # Lowering: running jobs finish; nothing is claimed until below the new max.
    jobs.patch({"workers": {"max": 1}})
    assert statuses() == ["IN_PROGRESS"] * 2 + ["IN_QUEUE"] * 4
    jobs.state.scheduler.advance(1000)
    assert statuses() == ["COMPLETED"] * 2 + ["IN_PROGRESS"] + ["IN_QUEUE"] * 3
    # Raising: queued jobs are claimed at once.
    jobs.patch({"workers": {"max": 3}})
    assert statuses() == ["COMPLETED"] * 2 + ["IN_PROGRESS"] * 3 + ["IN_QUEUE"]
    # Pausing: new submissions 409; the queued job stays queued.
    jobs.patch({"workers": {"max": 0}})
    assert assert_problem(jobs.run(), 409, "Conflict")["code"] == "ENDPOINT_PAUSED"
    jobs.state.scheduler.advance(1000)
    assert statuses() == ["COMPLETED"] * 5 + ["IN_QUEUE"]


def test_endpoint_update_affects_next_job(jobs: Jobs) -> None:
    jobs.script(executionMs=10_000)
    before = jobs.job_id()
    jobs.state.scheduler.advance(10_000)
    assert jobs.status(before)["status"] == "COMPLETED"
    jobs.patch({"timeout": 5000})
    after = jobs.job_id()
    jobs.state.scheduler.advance(5000)
    assert jobs.status(after) == {
        "id": after,
        "status": "FAILED",  # a timeout ends FAILED, as observed live
        "delayTime": 0,
        "executionTime": 5000,
        "error": "job failed",
    }


def test_status_sync_still_501(spec: Spec) -> None:
    for config in (EmulatorConfig(clock="manual"), EmulatorConfig(clock="manual", strict=False)):
        jobs = make_jobs(spec, config)
        job_id = jobs.job_id()
        response = jobs.client.get(jobs.url(f"status-sync/{job_id}"))
        body = assert_problem(response, 501, "Not Implemented")
        assert body["code"] == "emulator_unsupported"


# --- stream --------------------------------------------------------------------------


def test_stream_returns_unread_chunks_then_the_rest(jobs: Jobs) -> None:
    jobs.script(executionMs=3000, stream=["a", {"b": 1}, "c"])
    job_id = jobs.job_id()
    jobs.state.scheduler.advance(2000)
    response = jobs.client.get(jobs.url(f"stream/{job_id}"))
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json() == {
        "status": "IN_PROGRESS",
        "stream": [{"output": "a"}, {"output": {"b": 1}}],
    }
    jobs.state.scheduler.advance(1000)
    stream = jobs.client.get(jobs.url(f"stream/{job_id}")).json()
    assert stream == {"status": "COMPLETED", "stream": [{"output": "c"}]}
    # Finished and fully read: an empty stream, at once.
    stream = jobs.client.get(jobs.url(f"stream/{job_id}")).json()
    assert stream == {"status": "COMPLETED", "stream": []}
    assert jobs.status(job_id)["output"] == []  # no aggregation


def test_stream_waits_for_the_next_chunk(jobs: Jobs) -> None:
    jobs.script(executionMs=2000, stream=["a", "b"])
    job_id = jobs.job_id()
    pending = Background(lambda: jobs.client.get(jobs.url(f"stream/{job_id}")))
    wait_until(lambda: jobs.state.scheduler.pending_waiters("stream") == 1)
    assert jobs.state.scheduler.pending_waiters("runsync") == 0
    jobs.state.scheduler.advance(1000)
    response = pending.join()
    assert response.json() == {"status": "IN_PROGRESS", "stream": [{"output": "a"}]}
    assert jobs.state.scheduler.pending_waiters() == 0


def test_stream_read_expires_empty_after_10_s(jobs: Jobs) -> None:
    jobs.script(executionMs=60_000, stream=["late"])
    job_id = jobs.job_id()
    pending = Background(lambda: jobs.client.get(jobs.url(f"stream/{job_id}")))
    wait_until(lambda: jobs.state.scheduler.pending_waiters("stream") == 1)
    jobs.state.scheduler.advance(9999)
    assert not pending.done
    jobs.state.scheduler.advance(1)
    assert pending.join().json() == {"status": "IN_PROGRESS", "stream": []}


def test_stream_of_a_plain_job_is_empty(jobs: Jobs) -> None:
    jobs.script(executionMs=1000, output={"x": 1})
    job_id = jobs.job_id()
    jobs.state.scheduler.advance(1000)
    stream = jobs.client.get(jobs.url(f"stream/{job_id}")).json()
    assert stream == {"status": "COMPLETED", "stream": []}


def test_stream_unknown_400_foreign_404(jobs: Jobs) -> None:
    assert_problem(jobs.client.get(jobs.url("stream/never-issued")), 400, "Bad Request")
    other = jobs.other.post("/v2/serverless", json={**ENDPOINT_BODY, "name": "other-ep"})
    foreign = jobs.client.post(f"/v2/{other.json()['id']}/run", json={"input": {}})
    response = jobs.client.get(jobs.url(f"stream/{foreign.json()['id']}"))
    assert_problem(response, 404, "Not Found")


def test_stream_returns_404_when_endpoint_deleted_while_waiting(jobs: Jobs) -> None:
    jobs.script(executionMs=60_000, stream=["a"])
    job_id = jobs.job_id()
    pending = Background(lambda: jobs.client.get(jobs.url(f"stream/{job_id}")))
    wait_until(lambda: jobs.state.scheduler.pending_waiters("stream") == 1)
    deleted = jobs.other.delete(f"/v2/serverless/{jobs.endpoint_id}")
    assert deleted.status_code == 204
    assert_problem(pending.join(), 404, "Not Found")
    assert jobs.state.scheduler.pending_waiters() == 0


# --- real servers --------------------------------------------------------------------


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Served:
    """An `Emulator` serving on free loopback ports in a thread."""

    def __init__(self, spec: Spec, config: EmulatorConfig) -> None:
        self.emulator = Emulator(
            config, spec, host="127.0.0.1", api_port=_free_port(), control_port=_free_port()
        )
        self.base = f"http://127.0.0.1:{self.emulator.api_server.config.port}"
        self.thread = Background(lambda: asyncio.run(self.emulator.serve()))
        servers = (self.emulator.api_server, self.emulator.control_server)
        wait_until(lambda: all(server.started for server in servers))

    @property
    def scheduler(self) -> Scheduler:
        return self.emulator.state.scheduler

    def create_endpoint(self, **behavior: Any) -> str:
        response = httpx.post(f"{self.base}/v2/serverless", json=ENDPOINT_BODY, headers=AUTH)
        assert response.status_code == 201, response.text
        endpoint_id = response.json()["id"]
        scripted(self.emulator.state).set_default(endpoint_id, Behavior(**behavior))
        return endpoint_id

    def stop(self) -> None:
        if not self.thread.done:
            self.emulator.api_server.handle_exit(signal.SIGTERM, None)
        self.thread.join(WALL_S)


def test_runsync_client_disconnect_drops_waiter(spec: Spec) -> None:
    served = Served(spec, EmulatorConfig(clock="manual"))
    try:
        endpoint_id = served.create_endpoint(executionMs=5000)
        url = f"{served.base}/v2/{endpoint_id}"
        with httpx.Client(timeout=0.5, headers=AUTH) as client:
            with pytest.raises(httpx.ReadTimeout):
                client.post(f"{url}/runsync", json={"input": {}})
        (record,) = served.scheduler.snapshot(endpoint_id)
        assert record["sync"] is True
        wait_until(lambda: served.scheduler.pending_waiters() == 0, timeout_s=2.0)
        assert served.scheduler.snapshot(endpoint_id)[0]["status"] == "IN_PROGRESS"
        served.scheduler.advance(5000)
        status = httpx.get(f"{url}/status/{record['id']}", headers=AUTH)
        assert status.json()["status"] == "COMPLETED"
    finally:
        served.stop()


def test_stream_client_disconnect_drops_waiter(spec: Spec) -> None:
    served = Served(spec, EmulatorConfig(clock="manual"))
    try:
        endpoint_id = served.create_endpoint(executionMs=60_000, stream=["a", "b"])
        url = f"{served.base}/v2/{endpoint_id}"
        job_id = httpx.post(f"{url}/run", json={"input": {}}, headers=AUTH).json()["id"]
        with httpx.Client(timeout=0.5, headers=AUTH) as client:
            with pytest.raises(httpx.ReadTimeout):
                client.get(f"{url}/stream/{job_id}")
        wait_until(lambda: served.scheduler.pending_waiters() == 0, timeout_s=2.0)
        served.scheduler.advance(30_000)  # chunk "a" is due with no reader waiting
        stream = httpx.get(f"{url}/stream/{job_id}", headers=AUTH).json()
        assert stream == {"status": "IN_PROGRESS", "stream": [{"output": "a"}]}
    finally:
        served.stop()


def test_shutdown_answers_pending_runsync_503(spec: Spec) -> None:
    served = Served(spec, EmulatorConfig(clock="manual"))
    try:
        endpoint_id = served.create_endpoint(executionMs=60_000)
        pending = Background(
            lambda: httpx.post(
                f"{served.base}/v2/{endpoint_id}/runsync",
                json={"input": {}},
                headers=AUTH,
                timeout=WALL_S,
            )
        )
        wait_until(lambda: served.scheduler.pending_waiters() == 1)
        served.emulator.api_server.handle_exit(signal.SIGTERM, None)
        response = pending.join()
        body = assert_problem(response, 503, "Service Unavailable")
        assert body["detail"] == "The emulator is shutting down."
        served.thread.join(WALL_S)  # both servers exited
        assert served.emulator.api_server.should_exit
        assert served.emulator.control_server.should_exit
    finally:
        served.stop()

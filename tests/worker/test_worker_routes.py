"""The worker routes on `/_worker/v1/{endpoint_id}/...` over HTTP (Plan 5, Task 3)."""

import asyncio
import json
import signal

import httpx
import pytest
from fastapi.testclient import TestClient

from serverless_emulator.app import EmulatorState, create_api_app
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.jobs.model import Behavior
from serverless_emulator.spec import Spec
from serverless_emulator.worker import routes as worker_routes
from tests.jobs.test_routes import (
    AUTH,
    ENDPOINT_BODY,
    LB_ENDPOINT_BODY,
    MIB,
    Background,
    Jobs,
    Served,
    assert_problem,
    make_jobs,
    scripted,
    wait_until,
)

FORM = {"Content-Type": "application/x-www-form-urlencoded"}


@pytest.fixture(autouse=True)
def short_polls(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(worker_routes, "POLL_WAIT_S", 0.2)


@pytest.fixture
def jobs(spec: Spec) -> Jobs:
    jobs = make_jobs(spec)
    scripted(jobs.state).set_default(jobs.endpoint_id, Behavior(worker="external"))
    return jobs


def worker_url(jobs: Jobs, path: str) -> str:
    return f"/_worker/v1/{jobs.endpoint_id}/{path}"


def take(jobs: Jobs, worker: str = "w1", **params: str) -> httpx.Response:
    return jobs.client.get(worker_url(jobs, f"job-take/{worker}"), params=params)


def post(jobs: Jobs, route: str, job_id: str, body: object, worker: str = "w1") -> httpx.Response:
    # The SDK posts JSON text under a form content type (`rp_http.py: _transmit`).
    url = worker_url(jobs, f"{route}/{worker}/{job_id}")
    return jobs.client.post(
        url, content=json.dumps(body), headers=FORM, params={"isStream": "false"}
    )


def test_single_take_shape_and_result(jobs: Jobs) -> None:
    job_id = jobs.job_id({"input": {"prompt": "hi"}})
    response = take(jobs, w="1", job_in_progress="0")
    assert response.status_code == 200, response.text
    assert response.headers["content-type"] == "application/json"
    assert response.json() == {"id": job_id, "input": {"prompt": "hi"}}
    assert jobs.status(job_id)["status"] == "IN_PROGRESS"
    assert post(jobs, "job-done", job_id, {"output": {"answer": 42}}).status_code == 200
    assert jobs.status(job_id)["output"] == {"answer": 42}


def test_batch_take_shape_and_bounds(spec: Spec) -> None:
    jobs = make_jobs(spec, endpoint={**ENDPOINT_BODY, "workers": {"max": 3}})
    scripted(jobs.state).set_default(jobs.endpoint_id, Behavior(worker="external"))
    ids = [jobs.job_id() for _ in range(2)]
    url = worker_url(jobs, "job-take-batch/w1")
    response = jobs.client.get(url, params={"batch_size": "5", "job_in_progress": "0"})
    assert response.status_code == 200, response.text
    assert [job["id"] for job in response.json()] == ids
    # Above the endpoint's free slots is fine: a take returns what it can.
    assert jobs.client.get(url, params={"batch_size": "128"}).status_code == 204
    for bad in ("0", "-1", "x", "", "1.5", "1234567"):
        assert_problem(jobs.client.get(url, params={"batch_size": bad}), 400, "Bad Request")
    assert_problem(jobs.client.get(url), 400, "Bad Request")


def test_an_empty_take_answers_204_after_the_wait(jobs: Jobs) -> None:
    response = take(jobs)
    assert response.status_code == 204
    assert response.content == b""


def test_a_waiting_take_answers_when_a_job_arrives(
    jobs: Jobs, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(worker_routes, "POLL_WAIT_S", 5.0)
    pending = Background(lambda: take(jobs))
    wait_until(lambda: jobs.state.scheduler.pending_polls() == 1)
    job_id = jobs.job_id()
    response = pending.join()
    assert response.status_code == 200
    assert response.json()["id"] == job_id


def test_unknown_endpoint_polls_answer_204(jobs: Jobs) -> None:
    for path in ("job-take/w1", "job-stop/w1", "job-take-batch/w1?batch_size=2"):
        response = jobs.client.get(f"/_worker/v1/nope/{path}")
        assert response.status_code == 204


def test_worker_take_on_lb_endpoint_answers_204(spec: Spec) -> None:
    jobs = make_jobs(spec, endpoint=LB_ENDPOINT_BODY)
    assert take(jobs).status_code == 204


def test_worker_stop_poll_on_lb_endpoint_answers_204(spec: Spec) -> None:
    jobs = make_jobs(spec, endpoint=LB_ENDPOINT_BODY)
    assert jobs.client.get(worker_url(jobs, "job-stop/w1")).status_code == 204


def test_result_posts_answer_200_for_unknown_and_stale_jobs(jobs: Jobs) -> None:
    job_id = jobs.job_id()
    take(jobs)
    jobs.client.post(jobs.url(f"cancel/{job_id}"))
    assert post(jobs, "job-done", job_id, {"output": 1}).status_code == 200
    assert post(jobs, "job-stream", job_id, {"output": 1}).status_code == 200
    assert post(jobs, "job-done", "unknown-u1", {"output": 1}).status_code == 200
    response = jobs.client.post("/_worker/v1/nope/job-done/w1/x", content=b"not json")
    assert response.status_code == 200
    assert jobs.status(job_id)["status"] == "CANCELLED"


def test_stream_chunks_and_the_stop_poll(jobs: Jobs) -> None:
    job_id = jobs.job_id()
    take(jobs)
    assert post(jobs, "job-stream", job_id, {"output": "a"}).status_code == 200
    stream = jobs.client.get(jobs.url(f"stream/{job_id}")).json()
    assert stream == {"status": "IN_PROGRESS", "stream": [{"output": "a"}]}
    assert jobs.client.get(worker_url(jobs, "job-stop/w1")).status_code == 204
    jobs.client.post(jobs.url(f"cancel/{job_id}"))
    stop = jobs.client.get(worker_url(jobs, "job-stop/w1"))
    assert stop.status_code == 200
    assert stop.headers["content-type"] == "application/json"
    assert stop.json() == {"jobsToStop": [job_id]}


def test_worker_routes_take_job_auth(spec: Spec) -> None:
    config = EmulatorConfig(clock="manual", api_key="secret")
    state = EmulatorState.create(config, spec)
    client = TestClient(create_api_app(config, state))
    bearer = {"Authorization": "Bearer secret"}
    created = client.post("/v2/serverless", json=ENDPOINT_BODY, headers=bearer)
    endpoint_id = created.json()["id"]
    scripted(state).set_default(endpoint_id, Behavior(worker="external"))
    client.post(f"/v2/{endpoint_id}/run", json={"input": 1}, headers=bearer)
    url = f"/_worker/v1/{endpoint_id}/job-take/w1"
    for headers in ({"Authorization": "wrong"}, {"Authorization": "Bearer wrong"}, {}):
        assert_problem(client.get(url, headers=headers), 401, "Unauthorized")
    # The SDK sends the bare key.
    assert client.get(url, headers={"Authorization": "secret"}).status_code == 200


def test_results_up_to_32_mib_are_accepted(jobs: Jobs) -> None:
    job_id = jobs.job_id()
    take(jobs)
    big = "x" * (20 * MIB)
    assert post(jobs, "job-done", job_id, {"output": big}).status_code == 200
    assert jobs.status(job_id)["output"] == big


def test_a_result_over_32_mib_answers_413_and_fails_the_job(jobs: Jobs) -> None:
    job_id = jobs.job_id()
    take(jobs)
    response = post(jobs, "job-done", job_id, {"output": "x" * (32 * MIB)})
    assert_problem(response, 413, "Content Too Large")
    status = jobs.status(job_id)
    assert status["status"] == "FAILED"
    assert "32 MiB" in status["error"]


def test_a_take_whose_client_left_claims_nothing(
    spec: Spec, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(worker_routes, "POLL_WAIT_S", 5.0)
    served = Served(spec, EmulatorConfig(clock="manual"))
    try:
        endpoint_id = served.create_endpoint(worker="external")
        url = f"{served.base}/_worker/v1/{endpoint_id}/job-take/w1"
        with httpx.Client(timeout=0.3, headers=AUTH) as client:
            with pytest.raises(httpx.ReadTimeout):
                client.get(url)  # held past the client's timeout
        wait_until(lambda: served.scheduler.pending_polls() == 0, timeout_s=2.0)
        run = httpx.post(f"{served.base}/v2/{endpoint_id}/run", json={"input": 1}, headers=AUTH)
        job_id = run.json()["id"]
        (record,) = served.scheduler.snapshot(endpoint_id)
        assert record["status"] == "IN_QUEUE"
        taken = httpx.get(url, headers=AUTH, timeout=5.0)
        assert taken.json() == {"id": job_id, "input": 1}
    finally:
        served.stop()


def test_an_abandoned_result_upload_changes_nothing(jobs: Jobs) -> None:
    job_id = jobs.job_id()
    take(jobs)
    # Half a body, then the worker's connection drops.
    messages = [
        {"type": "http.request", "body": b'{"output": ', "more_body": True},
        {"type": "http.disconnect"},
    ]
    sent: list[dict] = []

    async def receive() -> dict:
        return messages.pop(0)

    async def send(message: dict) -> None:
        sent.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": worker_url(jobs, f"job-done/w1/{job_id}"),
        "raw_path": b"",
        "query_string": b"",
        "root_path": "",
        "headers": [(b"authorization", AUTH["Authorization"].encode())],
        "client": ("127.0.0.1", 1),
        "server": ("127.0.0.1", 80),
    }
    asyncio.run(jobs.client.app(scope, receive, send))
    assert sent[0]["status"] == 499  # not the unexpected-error 500
    assert jobs.status(job_id)["status"] == "IN_PROGRESS"
    assert post(jobs, "job-done", job_id, {"output": 2}).status_code == 200
    assert jobs.status(job_id)["output"] == 2


def test_shutdown_ends_a_waiting_take_with_204(spec: Spec) -> None:
    served = Served(spec, EmulatorConfig(clock="manual"))
    try:
        endpoint_id = served.create_endpoint(worker="external")
        url = f"{served.base}/_worker/v1/{endpoint_id}/job-take/w1"
        pending = Background(lambda: httpx.get(url, headers=AUTH, timeout=10.0))
        wait_until(lambda: served.scheduler.pending_polls() == 1)
        served.emulator.api_server.handle_exit(signal.SIGTERM, None)
        assert pending.join().status_code == 204
    finally:
        served.stop()

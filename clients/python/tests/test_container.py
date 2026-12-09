"""The Testcontainers module against a real emulator container.

Runs only with `SERVERLESS_EMULATOR_IMAGE` set to a built image (for example
`serverless-emulator:dev`) and a reachable Docker daemon.
"""

import os
import time
from collections.abc import Iterator

import httpx
import pytest


def _docker_reachable() -> bool:
    try:
        import docker

        docker.from_env().ping()
    except Exception:
        return False
    return True


if not os.environ.get("SERVERLESS_EMULATOR_IMAGE"):
    pytest.skip("SERVERLESS_EMULATOR_IMAGE is not set", allow_module_level=True)
if not _docker_reachable():
    pytest.skip("Docker is not reachable", allow_module_level=True)

from testcontainers_runpod_serverless import (  # noqa: E402  (after the skip guards)
    EmulatorControlError,
    RunpodServerlessEmulator,
)

ENDPOINT_BODY = {
    "name": "tc-ep",
    "image": "example/worker:1",
    "type": "QUEUE",
    "cpu": [{"id": "cpu3c", "vcpuCount": 2}],
    "scaling": {"type": "QUEUE_DELAY", "queueDelay": 4},
    "workers": {"max": 1},
}


LB_ENDPOINT_BODY = {
    **ENDPOINT_BODY,
    "name": "tc-lb",
    "type": "LOAD_BALANCER",
    "scaling": {"type": "REQUEST_COUNT", "requestCount": 2},
}


@pytest.fixture(autouse=True)
def restore_globals() -> Iterator[None]:
    """Undo what `configure_sdk()` changes: `os.environ` and the `runpod` module globals."""
    saved_env = dict(os.environ)
    import runpod

    saved_globals = (runpod.api_key, runpod.endpoint_url_base)
    yield
    os.environ.clear()
    os.environ.update(saved_env)
    runpod.api_key, runpod.endpoint_url_base = saved_globals


@pytest.fixture(scope="module")
def emulator() -> Iterator[RunpodServerlessEmulator]:
    with RunpodServerlessEmulator() as container:
        yield container


@pytest.fixture(autouse=True)
def clean_state(request: pytest.FixtureRequest) -> Iterator[None]:
    yield
    if "emulator" in request.fixturenames:
        request.getfixturevalue("emulator").control.reset()


def create_endpoint(emulator: RunpodServerlessEmulator, body: dict | None = None) -> str:
    response = httpx.post(
        f"{emulator.management_url}/v2/serverless",
        json=ENDPOINT_BODY if body is None else body,
        headers={"Authorization": f"Bearer {emulator.api_key}"},
        timeout=10.0,
    )
    assert response.status_code == 201, response.text
    return response.json()["id"]


def test_starts_and_reports_urls(emulator: RunpodServerlessEmulator) -> None:
    assert emulator.api_key == "test-key"
    assert emulator.jobs_url == emulator.management_url + "/v2"
    assert emulator.control_url != emulator.management_url
    assert emulator.control.now() >= 0


def test_control_port_bound_to_loopback(emulator: RunpodServerlessEmulator) -> None:
    import docker

    wrapped = emulator.get_wrapped_container()
    assert wrapped is not None
    ports = docker.from_env().api.inspect_container(wrapped.id)["NetworkSettings"]["Ports"]
    bindings = ports["8001/tcp"]
    assert bindings
    assert {binding["HostIp"] for binding in bindings} == {"127.0.0.1"}


def test_configure_sdk_after_import(emulator: RunpodServerlessEmulator) -> None:
    import runpod

    endpoint_id = create_endpoint(emulator)
    emulator.configure_sdk()
    health = runpod.Endpoint(endpoint_id).health()
    assert "jobs" in health
    assert "workers" in health


def test_control_round_trip(emulator: RunpodServerlessEmulator) -> None:
    endpoint_id = create_endpoint(emulator)
    emulator.control.queue_behaviors(endpoint_id, [{"outcome": "FAILED"}])
    headers = {"Authorization": f"Bearer {emulator.api_key}"}
    response = httpx.post(
        f"{emulator.jobs_url}/{endpoint_id}/runsync",
        json={"input": {"n": 1}},
        headers=headers,
        timeout=15.0,
    )
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "FAILED"
    jobs = emulator.control.jobs(endpoint_id)
    assert len(jobs) == 1
    emulator.control.reset()
    # The endpoint is gone with the reset, so there is nothing left to list.
    with pytest.raises(EmulatorControlError) as raised:
        emulator.control.jobs(endpoint_id)
    assert raised.value.status == 404


def test_control_requires_token(emulator: RunpodServerlessEmulator) -> None:
    response = httpx.get(f"{emulator.control_url}/_emulator/v1/clock", timeout=10.0)
    assert response.status_code == 401


def test_empty_control_token_rejected() -> None:
    with pytest.raises(ValueError, match="control_token"):
        RunpodServerlessEmulator(control_token="")


def test_control_error_raises(emulator: RunpodServerlessEmulator) -> None:
    started = time.monotonic()
    with pytest.raises(EmulatorControlError) as raised:
        emulator.control.set_default_behavior("no-such-endpoint", {"outcome": "FAILED"})
    assert raised.value.status == 404
    assert raised.value.problem["title"] == "Not Found"
    assert time.monotonic() - started < 10


def test_lb_url_reaches_scripted_behavior(emulator: RunpodServerlessEmulator) -> None:
    endpoint_id = create_endpoint(emulator, LB_ENDPOINT_BODY)
    assert emulator.lb_url(endpoint_id) == f"{emulator.management_url}/_lb/v1/{endpoint_id}"
    emulator.control.queue_lb_behaviors(endpoint_id, [{"status": 200, "body": {"ok": True}}])
    response = httpx.get(
        emulator.lb_url(endpoint_id) + "/x",
        headers={"Authorization": f"Bearer {emulator.api_key}"},
        timeout=15.0,
    )
    assert response.status_code == 200, response.text
    assert response.json() == {"ok": True}
    requests = emulator.control.lb_requests(endpoint_id)
    assert len(requests) == 1
    assert requests[0]["path"] == "/x"
    assert emulator.control.pending_lb() == 0


def test_lb_worker_round_trip(emulator: RunpodServerlessEmulator) -> None:
    endpoint_id = create_endpoint(emulator, LB_ENDPOINT_BODY)
    control = emulator.control
    worker_id = control.register_lb_worker(endpoint_id, "http://127.0.0.1:9")
    assert worker_id.startswith("worker-")
    assert control.check_lb_worker(endpoint_id, worker_id)["health"] == "unhealthy"
    assert [w["workerId"] for w in control.lb_workers(endpoint_id)] == [worker_id]
    control.remove_lb_worker(endpoint_id, worker_id)
    assert control.lb_workers(endpoint_id) == []


def test_wait_lb_worker_ready_times_out(emulator: RunpodServerlessEmulator) -> None:
    endpoint_id = create_endpoint(emulator, LB_ENDPOINT_BODY)
    worker_id = emulator.control.register_lb_worker(
        endpoint_id, "http://127.0.0.1:9", worker_id="never-ready"
    )
    started = time.monotonic()
    with pytest.raises(TimeoutError, match="unhealthy"):
        emulator.control.wait_lb_worker_ready(endpoint_id, worker_id, timeout=0.5)
    assert time.monotonic() - started < 2.0

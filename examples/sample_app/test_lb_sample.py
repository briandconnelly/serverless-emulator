"""Load-balanced endpoint example: a real worker container beside the emulator container.

Runs only with `SERVERLESS_EMULATOR_IMAGE` set to a built image (for example
`serverless-emulator:dev`) and a reachable Docker daemon. The emulator (manual clock) and a
worker built from `lb_worker/` share one Docker network; the emulator reaches the worker by
its alias, the test process reaches the emulator through the endpoint's `requestUrls.base`.
"""

import os
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

WAIT_S = 10.0
WORKER_ALIAS = "lb-worker"
WORKER_DIR = Path(__file__).parent / "lb_worker"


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

import httpx  # noqa: E402  (after the skip guards)
from testcontainers.core.container import DockerContainer  # noqa: E402
from testcontainers.core.image import DockerImage  # noqa: E402
from testcontainers.core.network import Network  # noqa: E402
from testcontainers_runpod_serverless import RunpodServerlessEmulator  # noqa: E402
from websockets.sync.client import connect  # noqa: E402


@pytest.fixture(scope="session")
def emulator() -> Iterator[RunpodServerlessEmulator]:
    with Network() as network:
        with DockerImage(path=str(WORKER_DIR), tag="lb-sample-worker:test") as image:
            worker = (
                DockerContainer(str(image)).with_network(network).with_network_aliases(WORKER_ALIAS)
            )
            with worker, RunpodServerlessEmulator().with_network(network) as container:
                try:
                    yield container
                finally:
                    container.control.reset()


def auth(emulator: RunpodServerlessEmulator) -> dict[str, str]:
    return {"Authorization": f"Bearer {emulator.api_key}"}


def create_lb_endpoint(emulator: RunpodServerlessEmulator, name: str) -> dict[str, Any]:
    """Create a load-balanced endpoint through the management API, as on Runpod."""
    response = httpx.post(
        f"{emulator.management_url}/v2/serverless",
        headers=auth(emulator),
        json={
            "name": name,
            "image": "example/lb-worker:1",
            "type": "LOAD_BALANCER",
            "cpu": [{"id": "cpu3c", "vcpuCount": 2}],
            "scaling": {"type": "REQUEST_COUNT", "requestCount": 2},
            "workers": {"max": 1},
        },
        timeout=WAIT_S,
    )
    assert response.status_code == 201, response.text
    return response.json()


@pytest.fixture
def lb_endpoint(emulator: RunpodServerlessEmulator, request: pytest.FixtureRequest) -> str:
    """A fresh endpoint per test; the session reset removes them."""
    return create_lb_endpoint(emulator, request.node.name.replace("_", "-"))["id"]


@pytest.fixture
def worker_endpoint(emulator: RunpodServerlessEmulator, lb_endpoint: str) -> str:
    """The endpoint with the worker container registered and answering its health check."""
    worker_id = emulator.control.register_lb_worker(lb_endpoint, f"http://{WORKER_ALIAS}:8000")
    emulator.control.wait_lb_worker_ready(lb_endpoint, worker_id, timeout=30.0)
    return lb_endpoint


def wait_until(predicate: Callable[[], bool], what: str, timeout_s: float = WAIT_S) -> None:
    """Poll `predicate` until it holds, for at most `timeout_s` of wall-clock time."""
    deadline = time.monotonic() + timeout_s
    pause = threading.Event()
    while not predicate():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"timed out waiting for {what}")
        pause.wait(0.02)


def test_lb_request_reaches_worker(emulator: RunpodServerlessEmulator) -> None:
    created = create_lb_endpoint(emulator, "lb-request-reaches-worker")
    endpoint_id = created["id"]
    worker_id = emulator.control.register_lb_worker(endpoint_id, f"http://{WORKER_ALIAS}:8000")
    emulator.control.wait_lb_worker_ready(endpoint_id, worker_id, timeout=30.0)

    # The path is relative to requestUrls.base, which is <api origin>/_lb/v1/<id>.
    assert created["requestUrls"]["base"] == emulator.lb_url(endpoint_id)
    response = httpx.get(
        created["requestUrls"]["base"] + "/hello", headers=auth(emulator), timeout=WAIT_S
    )
    assert response.status_code == 200
    assert response.json() == {"message": "hello from the worker"}
    assert "x-runpod-worker-id" in response.headers


def test_lb_no_worker_waits_on_manual_clock(
    emulator: RunpodServerlessEmulator, lb_endpoint: str
) -> None:
    outcome: list[object] = []

    def call() -> None:
        try:
            outcome.append(
                httpx.get(
                    emulator.lb_url(lb_endpoint) + "/hello", headers=auth(emulator), timeout=3.0
                )
            )
        except httpx.TimeoutException as exc:
            outcome.append(exc)

    caller = threading.Thread(target=call, daemon=True)
    caller.start()
    wait_until(lambda: emulator.control.pending_lb() == 1, "the request to wait for a worker")

    # With no worker the request keeps waiting however far the manual clock moves.
    emulator.control.advance(600_000)
    assert emulator.control.pending_lb() == 1

    caller.join(WAIT_S)
    assert not caller.is_alive()
    assert len(outcome) == 1
    assert isinstance(outcome[0], httpx.TimeoutException)
    wait_until(lambda: emulator.control.pending_lb() == 0, "the abandoned request to be dropped")


def test_lb_sse_passes_through(emulator: RunpodServerlessEmulator, worker_endpoint: str) -> None:
    # Incremental delivery is covered by the loopback tests; this checks the content.
    with httpx.stream(
        "GET",
        emulator.lb_url(worker_endpoint) + "/sse",
        params={"n": 3},
        headers=auth(emulator),
        timeout=WAIT_S,
    ) as response:
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/event-stream")
        data_lines = [line for line in response.iter_lines() if line.startswith("data:")]
    assert data_lines == ["data: event 0", "data: event 1", "data: event 2"]


def test_lb_websocket_echo(emulator: RunpodServerlessEmulator, worker_endpoint: str) -> None:
    url = emulator.lb_url(worker_endpoint).replace("http://", "ws://", 1) + "/ws"
    with connect(
        url, additional_headers=auth(emulator), open_timeout=WAIT_S, close_timeout=WAIT_S
    ) as websocket:
        websocket.send("ping through the load balancer")
        assert websocket.recv(timeout=WAIT_S) == "ping through the load balancer"

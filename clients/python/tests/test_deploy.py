"""`deploy_endpoint` end to end: real worker fleets behind a real emulator container.

Runs only with `SERVERLESS_EMULATOR_IMAGE` set to an image built from this repository (for
example `serverless-emulator:dev`) and a reachable Docker daemon. Builds the example
workers under `examples/sample_app/` once per session.
"""

import os
import re
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from uuid import uuid4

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

import docker  # noqa: E402  (after the skip guards)
import httpx  # noqa: E402
from docker.errors import NotFound  # noqa: E402
from testcontainers.core.image import DockerImage  # noqa: E402
from testcontainers_runpod_serverless import (  # noqa: E402
    LABEL_ENDPOINT,
    Deployment,
    RunpodServerlessEmulator,
)

SAMPLE_APP = Path(__file__).resolve().parents[3] / "examples" / "sample_app"
WAIT_S = 60.0

QUEUE_BODY = {
    "type": "QUEUE",
    "cpu": [{"id": "cpu3c", "vcpuCount": 2}],
    "scaling": {"type": "QUEUE_DELAY", "queueDelay": 4},
}
LB_BODY = {
    "type": "LOAD_BALANCER",
    "cpu": [{"id": "cpu3c", "vcpuCount": 2}],
    "scaling": {"type": "REQUEST_COUNT", "requestCount": 2},
}


@pytest.fixture(scope="session")
def qb_image() -> Iterator[str]:
    with DockerImage(path=str(SAMPLE_APP / "qb_worker"), tag="tc-qb-worker:test") as image:
        yield str(image)


@pytest.fixture(scope="session")
def lb_image() -> Iterator[str]:
    with DockerImage(path=str(SAMPLE_APP / "lb_worker"), tag="tc-lb-worker:test") as image:
        yield str(image)


@pytest.fixture(scope="module")
def emulator() -> Iterator[RunpodServerlessEmulator]:
    with RunpodServerlessEmulator() as container:
        yield container


@pytest.fixture
def deployments() -> Iterator[list[Deployment]]:
    made: list[Deployment] = []
    yield made
    for deployment in made:
        deployment.delete()


def body(base: dict, image: str, **extra: Any) -> dict:
    return {**base, "name": f"tc-{uuid4().hex[:8]}", "image": image, **extra}


def deploy(
    emulator: RunpodServerlessEmulator, made: list[Deployment], spec: dict, **kwargs: Any
) -> Deployment:
    deployment = emulator.deploy_endpoint(spec, **kwargs)
    made.append(deployment)
    return deployment


def auth(emulator: RunpodServerlessEmulator) -> dict[str, str]:
    return {"Authorization": f"Bearer {emulator.api_key}"}


def wait_for(condition: Callable[[], Any], timeout: float = WAIT_S) -> Any:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := condition():
            return result
        time.sleep(0.2)
    raise AssertionError(f"condition not met within {timeout:g} s")


def labelled(endpoint_id: str) -> list:
    return docker.from_env().containers.list(
        all=True, filters={"label": f"{LABEL_ENDPOINT}={endpoint_id}"}
    )


def status(emulator: RunpodServerlessEmulator, deployment: Deployment, job_id: str) -> dict:
    response = httpx.get(f"{deployment.url}/status/{job_id}", headers=auth(emulator), timeout=10.0)
    assert response.status_code == 200, response.text
    return response.json()


def submit(emulator: RunpodServerlessEmulator, deployment: Deployment, job_input: dict) -> str:
    response = httpx.post(
        f"{deployment.url}/run", json={"input": job_input}, headers=auth(emulator), timeout=10.0
    )
    assert response.status_code == 200, response.text
    return response.json()["id"]


def test_queue_fleet_spreads_jobs(
    emulator: RunpodServerlessEmulator, qb_image: str, deployments: list[Deployment]
) -> None:
    deployment = deploy(emulator, deployments, body(QUEUE_BODY, qb_image))
    assert len(deployment.worker_ids) == 3
    job_ids = [submit(emulator, deployment, {"sleep_s": 5}) for _ in range(3)]

    def all_in_progress() -> bool:
        return all(
            status(emulator, deployment, job_id)["status"] == "IN_PROGRESS" for job_id in job_ids
        )

    wait_for(all_in_progress)
    jobs = emulator.control.jobs(deployment.id)
    assert {job["workerId"] for job in jobs} == set(deployment.worker_ids)
    by_id = {job["id"]: job["workerId"] for job in jobs}
    for job_id in job_ids:
        done = wait_for(
            lambda job_id=job_id: (
                result
                if (result := status(emulator, deployment, job_id))["status"] == "COMPLETED"
                else None
            )
        )
        assert done["output"]["worker"] == by_id[job_id]


def test_lb_fleet_spreads_concurrent_requests(
    emulator: RunpodServerlessEmulator, lb_image: str, deployments: list[Deployment]
) -> None:
    deployment = deploy(emulator, deployments, body(LB_BODY, lb_image))
    assert len(deployment.worker_ids) == 3
    responses: list[httpx.Response] = []

    def send() -> None:
        responses.append(
            httpx.get(
                f"{deployment.url}/sleep", params={"s": 5}, headers=auth(emulator), timeout=WAIT_S
            )
        )

    threads = [threading.Thread(target=send) for _ in range(3)]
    for thread in threads:
        thread.start()
    wait_for(lambda: all(w["inFlight"] == 1 for w in emulator.control.lb_workers(deployment.id)))
    for thread in threads:
        thread.join(WAIT_S)
        assert not thread.is_alive()
    assert all(response.status_code == 200 for response in responses)
    served = {response.headers["X-Runpod-Worker-Id"] for response in responses}
    assert served == set(deployment.worker_ids)
    for response in responses:
        assert response.json()["worker"] == response.headers["X-Runpod-Worker-Id"]


def test_lb_strict_affinity_reaches_named_worker(
    emulator: RunpodServerlessEmulator, lb_image: str, deployments: list[Deployment]
) -> None:
    deployment = deploy(emulator, deployments, body(LB_BODY, lb_image))
    target = deployment.worker_ids[2]
    response = httpx.get(
        f"{deployment.url}/hello",
        headers={**auth(emulator), "X-Runpod-Worker-Id": f"strict {target}"},
        timeout=WAIT_S,
    )
    assert response.status_code == 200, response.text
    assert response.headers["X-Runpod-Worker-Id"] == target


def test_queue_cold_start_with_wait_false(
    emulator: RunpodServerlessEmulator, qb_image: str, deployments: list[Deployment]
) -> None:
    spec = body(QUEUE_BODY, qb_image, env={"INIT_SECONDS": "10"})
    deployment = deploy(emulator, deployments, spec, wait=False)
    job_id = submit(emulator, deployment, {"n": 1})
    assert emulator.control.workers(deployment.id) == []
    assert status(emulator, deployment, job_id)["status"] == "IN_QUEUE"
    wait_for(lambda: status(emulator, deployment, job_id)["status"] == "COMPLETED", timeout=90)
    deployment.wait_ready()


def test_lb_cold_start_held_until_ready_manual_clock(
    emulator: RunpodServerlessEmulator, lb_image: str, deployments: list[Deployment]
) -> None:
    spec = body(LB_BODY, lb_image, workers={"max": 1}, env={"INIT_SECONDS": "3"})
    deployment = deploy(emulator, deployments, spec, wait=False)
    responses: list[httpx.Response] = []
    thread = threading.Thread(
        target=lambda: responses.append(
            httpx.get(f"{deployment.url}/hello", headers=auth(emulator), timeout=WAIT_S)
        )
    )
    thread.start()
    wait_for(lambda: emulator.control.pending_lb() == 1)
    [worker] = emulator.control.lb_workers(deployment.id)
    assert worker["health"] != "ready"
    assert thread.is_alive()
    deployment.wait_ready()
    thread.join(WAIT_S)
    assert not thread.is_alive()
    [response] = responses
    assert response.status_code == 200, response.text
    assert response.headers["X-Runpod-Worker-Id"] == deployment.worker_ids[0]


def test_workers_max_zero_starts_nothing(
    emulator: RunpodServerlessEmulator, qb_image: str, deployments: list[Deployment]
) -> None:
    deployment = deploy(emulator, deployments, body(QUEUE_BODY, qb_image, workers={"max": 0}))
    assert deployment.worker_ids == []
    started = time.monotonic()
    deployment.wait_ready()
    assert time.monotonic() - started < 1
    assert labelled(deployment.id) == []


def test_delete_stops_workers_and_endpoint(
    emulator: RunpodServerlessEmulator, qb_image: str
) -> None:
    deployment = emulator.deploy_endpoint(body(QUEUE_BODY, qb_image))
    container_ids = [container.id for container in labelled(deployment.id)]
    assert len(container_ids) == 3
    deployment.delete()
    response = httpx.get(
        f"{emulator.management_url}/v2/serverless/{deployment.id}",
        headers=auth(emulator),
        timeout=10.0,
    )
    assert response.status_code == 404
    client = docker.from_env()
    for container_id in container_ids:
        with pytest.raises(NotFound):
            client.containers.get(container_id)
    deployment.delete()


def test_failed_deploy_cleans_up(emulator: RunpodServerlessEmulator, qb_image: str) -> None:
    # The queue worker serves no HTTP, so a load-balanced fleet of it never becomes ready.
    spec = body(LB_BODY, qb_image)
    with pytest.raises(TimeoutError) as raised:
        emulator.deploy_endpoint(spec, ready_timeout=5)
    message = str(raised.value)
    match = re.match(r"Endpoint (\S+):", message)
    assert match is not None, message
    endpoint_id = match.group(1)
    for index in range(3):
        assert f"{endpoint_id}-w{index}" in message
    assert labelled(endpoint_id) == []
    response = httpx.get(
        f"{emulator.management_url}/v2/serverless/{endpoint_id}",
        headers=auth(emulator),
        timeout=10.0,
    )
    assert response.status_code == 404


def test_template_endpoint_deploys(
    emulator: RunpodServerlessEmulator, qb_image: str, deployments: list[Deployment]
) -> None:
    template = httpx.post(
        f"{emulator.management_url}/v2/templates",
        json={
            "name": f"tc-{uuid4().hex[:8]}",
            "image": qb_image,
            "env": {"FROM_TEMPLATE": "yes"},
            "serverless": True,
        },
        headers=auth(emulator),
        timeout=10.0,
    )
    assert template.status_code == 201, template.text
    spec = {
        **QUEUE_BODY,
        "name": f"tc-{uuid4().hex[:8]}",
        "templateId": template.json()["id"],
        "workers": {"max": 1},
    }
    deployment = deploy(emulator, deployments, spec)
    job_id = submit(emulator, deployment, {"n": 1})
    done = wait_for(
        lambda: (
            result
            if (result := status(emulator, deployment, job_id))["status"] == "COMPLETED"
            else None
        )
    )
    assert done["output"]["worker"] == deployment.worker_ids[0]
    [container] = labelled(deployment.id)
    assert "FROM_TEMPLATE=yes" in container.attrs["Config"]["Env"]


def test_emulator_stop_removes_fleets_and_network(qb_image: str) -> None:
    container = RunpodServerlessEmulator().start()
    try:
        deployment = container.deploy_endpoint(body(QUEUE_BODY, qb_image, workers={"max": 1}))
        network_id = container.network.id
    finally:
        container.stop()
    assert labelled(deployment.id) == []
    with pytest.raises(NotFound):
        docker.from_env().networks.get(network_id)

"""Real workers of the pinned `runpod` SDK run jobs from the emulator (Plan 5, Task 5).

Each worker is `worker_script.py` in a fresh isolated interpreter, configured by
`worker_env`, with `HOME` set to an empty directory, the SDK's startup checks off and the
smoke test's network guard, so it can reach only the emulator. Handlers sleep in wall-clock
time, so these tests use the real clock with short durations, and the manual clock only
for the execution timeout. This test is the evidence for the worker routes: the final
check asserts that every one of them was exercised.
"""

import asyncio
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, Literal

import httpx
import pytest
from fastapi import FastAPI
from testcontainers_runpod_serverless.container import worker_env

from serverless_emulator.__main__ import Emulator
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.jobs.behaviors import ScriptedBehaviors
from serverless_emulator.jobs.model import Behavior
from serverless_emulator.spec import Spec

SCRIPT = Path(__file__).with_name("worker_script.py")
API_KEY = "worker-test-key"
AUTH = {"Authorization": f"Bearer {API_KEY}"}
WALL_S = 30.0  # generous: a worker's import and first poll take a few seconds
WORKER_ROUTES = frozenset({"job-take", "job-take-batch", "job-stop", "job-stream", "job-done"})
ENDPOINT_BODY = {
    "name": "worker-ep",
    "image": "example/worker:1",
    "type": "QUEUE",
    "cpu": [{"id": "cpu3c", "vcpuCount": 2}],
    "scaling": {"type": "QUEUE_DELAY", "queueDelay": 4},
    "workers": {"max": 2},
}
# Every worker-route response in this module, as (endpoint id, route, status), for the
# batch check and the final coverage check.
ROUTE_LOG: list[tuple[str, str, int]] = []


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_until(predicate: Callable[[], bool], what: str, timeout_s: float = WALL_S) -> None:
    deadline = time.monotonic() + timeout_s
    pause = threading.Event()  # never set: `wait` is a bounded pause
    while not predicate():
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        pause.wait(0.05)


class Served:
    """An `Emulator` on free loopback ports in a thread, recording worker-route hits."""

    def __init__(self, spec: Spec, clock: Literal["real", "manual"]) -> None:
        config = EmulatorConfig(clock=clock, api_key=API_KEY)
        self.emulator = Emulator(
            config, spec, host="127.0.0.1", api_port=_free_port(), control_port=_free_port()
        )
        app = self.emulator.api_server.config.app
        assert isinstance(app, FastAPI)

        @app.middleware("http")
        async def record(request: Any, call_next: Any) -> Any:
            response = await call_next(request)
            parts = request.url.path.split("/")
            if parts[1:3] == ["_worker", "v1"] and len(parts) > 4:
                ROUTE_LOG.append((parts[3], parts[4], response.status_code))
            return response

        self.api_url = f"http://127.0.0.1:{self.emulator.api_server.config.port}"
        control_url = f"http://127.0.0.1:{self.emulator.control_server.config.port}"
        self._thread = threading.Thread(target=lambda: asyncio.run(self.emulator.serve()))
        self._thread.start()
        servers = (self.emulator.api_server, self.emulator.control_server)
        wait_until(lambda: all(server.started for server in servers), "the emulator")
        self.http = httpx.Client(base_url=self.api_url, headers=AUTH, timeout=WALL_S)
        self.control = httpx.Client(base_url=control_url, timeout=WALL_S)

    def endpoint(self, *, workers_max: int = 2) -> str:
        body = {**ENDPOINT_BODY, "workers": {"max": workers_max}}
        response = self.http.post("/v2/serverless", json=body)
        assert response.status_code == 201, response.text
        endpoint_id = response.json()["id"]
        self.behaviors.set_default(endpoint_id, Behavior(worker="external"))
        return endpoint_id

    @property
    def behaviors(self) -> ScriptedBehaviors:
        behaviors = self.emulator.state.behaviors
        assert isinstance(behaviors, ScriptedBehaviors)
        return behaviors

    def run(self, endpoint_id: str, job_input: object, **body: object) -> str:
        response = self.http.post(f"/v2/{endpoint_id}/run", json={"input": job_input, **body})
        assert response.status_code == 200, response.text
        return response.json()["id"]

    def status(self, endpoint_id: str, job_id: str) -> dict:
        response = self.http.get(f"/v2/{endpoint_id}/status/{job_id}")
        assert response.status_code == 200, response.text
        return response.json()

    def wait_for(self, endpoint_id: str, job_id: str, *statuses: str) -> dict:
        body: dict = {}

        def reached() -> bool:
            nonlocal body
            body = self.status(endpoint_id, job_id)
            return body["status"] in statuses

        wait_until(reached, f"job {job_id} to reach {statuses}")
        return body

    def record(self, endpoint_id: str, job_id: str) -> dict:
        """The job's record from the control API."""
        response = self.control.get(f"/_emulator/v1/endpoints/{endpoint_id}/jobs")
        assert response.status_code == 200, response.text
        return next(record for record in response.json()["jobs"] if record["id"] == job_id)

    def taken_by(self, endpoint_id: str, job_id: str) -> str:
        return self.record(endpoint_id, job_id)["workerId"]

    def stop(self) -> None:
        self.http.close()
        self.control.close()
        if self._thread.is_alive():
            self.emulator.api_server.handle_exit(signal.SIGTERM, None)
        self._thread.join(WALL_S)
        assert not self._thread.is_alive(), "emulator did not stop in time"


class Worker:
    """`worker_script.py` with one profile, serving one endpoint."""

    def __init__(self, served: Served, endpoint_id: str, profile: str, home: Path) -> None:
        env = worker_env(served.api_url, endpoint_id, API_KEY)
        self.worker_id = env["RUNPOD_POD_ID"]
        env.update(
            PATH=os.environ.get("PATH", ""),
            HOME=str(home),
            WORKER_PROFILE=profile,
            RUNPOD_SKIP_AUTO_SYSTEM_CHECKS="1",
            RUNPOD_SKIP_GPU_CHECK="1",
            # Read only by the network guard, which allows this host and port.
            RUNPOD_ENDPOINT_BASE_URL=f"{served.api_url}/v2",
        )
        self._log = (home / f"worker-{profile}.log").open("w+")
        self.process = subprocess.Popen(
            [sys.executable, "-I", str(SCRIPT)],
            env=env,
            cwd=home,
            stdout=self._log,
            stderr=subprocess.STDOUT,
        )

    def output(self) -> str:
        self._log.flush()
        self._log.seek(0)
        return self._log.read()

    def stop(self) -> str:
        """Stop the worker; returns its output, which must show no refused connection."""
        if self.process.poll() is None:
            # Killed, not stopped: a graceful SDK shutdown waits out its open polls.
            self.process.kill()
            self.process.wait(WALL_S)
        output = self.output()
        self._log.close()
        assert "GUARD RECORD" not in output, output
        return output


@pytest.fixture(scope="module")
def served(spec: Spec) -> Iterator[Served]:
    server = Served(spec, "real")
    try:
        yield server
    finally:
        server.stop()


@pytest.fixture
def workers(tmp_path: Path) -> Iterator[Callable[..., Worker]]:
    started: list[Worker] = []

    def start(served: Served, endpoint_id: str, profile: str) -> Worker:
        home = tmp_path / f"home-{len(started)}"
        home.mkdir()
        worker = Worker(served, endpoint_id, profile, home)
        started.append(worker)
        return worker

    yield start
    for worker in started:
        worker.stop()


def test_plain_results_through_run_and_runsync(served: Served, workers: Callable) -> None:
    endpoint_id = served.endpoint()
    worker = workers(served, endpoint_id, "plain")
    job_id = served.run(endpoint_id, {"prompt": "hi"})
    body = served.wait_for(endpoint_id, job_id, "COMPLETED", "FAILED")
    assert body["output"] == {"echo": {"prompt": "hi"}}, worker.output()
    assert served.record(endpoint_id, job_id)["workerId"] == worker.worker_id

    response = served.http.post(f"/v2/{endpoint_id}/runsync", json={"input": "sync"})
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "COMPLETED"
    assert response.json()["output"] == {"echo": "sync"}


def test_returned_and_raised_errors_fail_the_job(served: Served, workers: Callable) -> None:
    endpoint_id = served.endpoint()
    worker = workers(served, endpoint_id, "plain")
    returned = served.run(endpoint_id, {"error": "bad input"})
    raised = served.run(endpoint_id, {"raise": "handler blew up"})
    assert served.wait_for(endpoint_id, returned, "COMPLETED", "FAILED") == {
        **served.status(endpoint_id, returned),
        "status": "FAILED",
        "error": "bad input",
    }
    body = served.wait_for(endpoint_id, raised, "COMPLETED", "FAILED")
    assert body["status"] == "FAILED"
    assert {served.taken_by(endpoint_id, job) for job in (returned, raised)} == {worker.worker_id}
    # The SDK sends a handler exception as a JSON-encoded object, shown as sent.
    assert "handler blew up" in body["error"]


def read_stream(served: Served, endpoint_id: str, job_id: str) -> tuple[str, list[object]]:
    """Read `/stream` until the job ends; the final status and every chunk."""
    collected: list[object] = []
    deadline = time.monotonic() + WALL_S
    while time.monotonic() < deadline:
        response = served.http.get(f"/v2/{endpoint_id}/stream/{job_id}")
        assert response.status_code == 200, response.text
        body = response.json()
        collected.extend(item["output"] for item in body["stream"])
        if body["status"] in ("COMPLETED", "FAILED", "CANCELLED"):
            return body["status"], collected
    raise AssertionError(f"stream of {job_id} did not end")


@pytest.mark.parametrize("aggregate", [False, True])
def test_a_generator_streams_its_chunks(served: Served, workers: Callable, aggregate: bool) -> None:
    endpoint_id = served.endpoint()
    worker = workers(served, endpoint_id, "stream-aggregate" if aggregate else "stream")
    chunks = ["a", {"b": 1}, 3]
    job_id = served.run(endpoint_id, {"chunks": chunks})
    assert read_stream(served, endpoint_id, job_id) == ("COMPLETED", chunks)
    assert served.taken_by(endpoint_id, job_id) == worker.worker_id
    assert served.status(endpoint_id, job_id)["output"] == (chunks if aggregate else [])


def test_a_generator_that_fails_keeps_its_chunks(served: Served, workers: Callable) -> None:
    endpoint_id = served.endpoint()
    worker = workers(served, endpoint_id, "stream")
    job_id = served.run(endpoint_id, {"chunks": ["a", "b", "c"], "failAfter": 1})
    assert read_stream(served, endpoint_id, job_id) == ("FAILED", ["a"])
    assert served.taken_by(endpoint_id, job_id) == worker.worker_id
    assert "stream failure" in served.status(endpoint_id, job_id)["error"]


def test_the_openai_route_relays_the_worker(served: Served, workers: Callable) -> None:
    endpoint_id = served.endpoint()
    workers(served, endpoint_id, "stream")
    response = served.http.post(
        f"/v2/{endpoint_id}/openai/v1/chat/completions",
        json={"model": "m", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["object"] == "chat.completion"
    assert body["choices"][0]["message"]["content"] == "hello from the worker"


def test_cancel_stops_one_job_of_a_batch(served: Served, workers: Callable, tmp_path: Path) -> None:
    endpoint_id = served.endpoint(workers_max=2)
    started, stopped = tmp_path / "started", tmp_path / "stopped"
    # Both queued before the worker starts, so its first take is a batch carrying both.
    sleeping = served.run(
        endpoint_id, {"sleep": True, "started": str(started), "marker": str(stopped)}
    )
    finishing = served.run(endpoint_id, {"delay": 1})
    worker = workers(served, endpoint_id, "sleeper")

    def batches() -> list[int]:
        return [
            status
            for ep, route, status in ROUTE_LOG
            if (ep, route) == (endpoint_id, "job-take-batch")
        ]

    wait_until(lambda: 200 in batches(), "a batch take")
    assert batches() == [200], "one take carried both jobs"
    for job_id in (sleeping, finishing):
        assert served.status(endpoint_id, job_id)["status"] == "IN_PROGRESS"
        assert served.taken_by(endpoint_id, job_id) == worker.worker_id
    # Stop only once the handler runs: the SDK drops a stop for a task it has not started.
    wait_until(started.exists, "the handler to start")
    cancelled = served.http.post(f"/v2/{endpoint_id}/cancel/{sleeping}")
    assert cancelled.json()["status"] == "CANCELLED"
    wait_until(stopped.exists, "the stop to reach the handler")
    assert stopped.read_text() == sleeping
    body = served.wait_for(endpoint_id, finishing, "COMPLETED", "FAILED")
    assert body["output"] == {"done": {"delay": 1}}, worker.output()


def test_a_failing_prestart_hook_fails_the_queued_job(served: Served, workers: Callable) -> None:
    endpoint_id = served.endpoint()
    job_id = served.run(endpoint_id, {"prompt": "never runs"})
    worker = workers(served, endpoint_id, "prestart")
    body = served.wait_for(endpoint_id, job_id, "COMPLETED", "FAILED")
    assert body["status"] == "FAILED"
    assert "model download failed" in body["error"], worker.output()
    assert worker.process.wait(WALL_S) is not None  # the worker exits


def test_the_worker_completes_a_retry_after_a_scripted_failure(
    served: Served, workers: Callable
) -> None:
    endpoint_id = served.endpoint()
    served.behaviors.queue(endpoint_id, [Behavior(outcome="FAILED", error="scripted")])
    job_id = served.run(endpoint_id, "again")
    assert served.wait_for(endpoint_id, job_id, "FAILED")["error"] == "scripted"
    worker = workers(served, endpoint_id, "plain")
    retried = served.http.post(f"/v2/{endpoint_id}/retry/{job_id}")
    assert retried.status_code == 200, retried.text
    body = served.wait_for(endpoint_id, job_id, "COMPLETED", "FAILED")
    assert body["output"] == {"echo": "again"}
    record = served.record(endpoint_id, job_id)
    assert (record["attempt"], record["workerId"]) == (2, worker.worker_id)


def test_an_execution_timeout_stops_the_handler(
    spec: Spec, workers: Callable, tmp_path: Path
) -> None:
    served = Served(spec, "manual")
    try:
        endpoint_id = served.endpoint()
        started, stopped = tmp_path / "started", tmp_path / "stopped"
        job_id = served.run(
            endpoint_id,
            {"sleep": True, "started": str(started), "marker": str(stopped)},
            policy={"executionTimeout": 5000},
        )
        workers(served, endpoint_id, "sleeper")
        wait_until(started.exists, "the handler to start")
        response = served.control.post("/_emulator/v1/clock/advance", json={"ms": 5000})
        assert response.status_code == 200, response.text
        assert served.status(endpoint_id, job_id)["status"] == "FAILED"
        wait_until(stopped.exists, "the stop to reach the handler")
    finally:
        served.stop()


def test_every_worker_route_was_exercised() -> None:
    # Runs last in this module (pytest keeps definition order); it needs the others.
    if not ROUTE_LOG:
        pytest.skip("run with the rest of the module")
    answered = {route for _, route, status in ROUTE_LOG if status < 400}
    assert answered >= WORKER_ROUTES, sorted(WORKER_ROUTES - answered)

"""Tests for the sample app: the Runpod SDK against the emulator in Docker.

Runs only with `SERVERLESS_EMULATOR_IMAGE` set to a built image (for example
`serverless-emulator:dev`) and a reachable Docker daemon. One container serves the whole
session on the manual clock: time moves only when a test advances it, so nothing here sleeps
and no test depends on how long a job "really" takes.
"""

import os
import threading
import time
from collections.abc import Callable, Iterator
from typing import Any

import pytest

WAIT_S = 10  # seconds; an int because the SDK's `Job.output(timeout=...)` is typed int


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

import runpod  # noqa: E402  (after the skip guards)
from runpod.endpoint import Job  # noqa: E402
from runpod.error import JobError  # noqa: E402
from sample_app import deploy, set_timeout, submit, summarize  # noqa: E402
from testcontainers_runpod_serverless import RunpodServerlessEmulator  # noqa: E402


@pytest.fixture(scope="session")
def emulator() -> Iterator[RunpodServerlessEmulator]:
    saved_env = dict(os.environ)
    saved_globals = (runpod.api_key, runpod.endpoint_url_base)
    with RunpodServerlessEmulator() as container:
        # Before any Endpoint is built: a client keeps the URL it was created with.
        container.configure_sdk()
        try:
            yield container
        finally:
            container.control.reset()
            os.environ.clear()
            os.environ.update(saved_env)
            runpod.api_key, runpod.endpoint_url_base = saved_globals


@pytest.fixture
def endpoint_id(request: pytest.FixtureRequest, emulator: RunpodServerlessEmulator) -> str:
    """A fresh endpoint per test, named after the test; the session reset removes them."""
    return deploy(request.node.name.replace("_", "-"))


def wait_until(predicate: Callable[[], bool], what: str, timeout_s: float = WAIT_S) -> None:
    """Poll `predicate` until it holds, for at most `timeout_s` of wall-clock time.

    `Event().wait(...)` is a bounded pause, not a sleep for an outcome: the loop ends when the
    condition holds, and a timeout is a test failure.
    """
    deadline = time.monotonic() + timeout_s
    pause = threading.Event()
    while not predicate():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"timed out waiting for {what}")
        pause.wait(0.02)


class Background:
    """Run `target` on a thread; `join` is bounded and re-raises the thread's exception."""

    def __init__(self, target: Callable[[], Any]) -> None:
        self._result: Any = None
        self._error: BaseException | None = None
        self._target = target
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        try:
            self._result = self._target()
        except BaseException as exc:  # re-raised by join()
            self._error = exc

    def join(self, timeout_s: float = WAIT_S) -> Any:
        self._thread.join(timeout_s)
        if self._thread.is_alive():
            raise TimeoutError(f"background call did not finish within {timeout_s} s")
        if self._error is not None:
            raise self._error
        return self._result


def test_fail_then_succeed_retry(emulator: RunpodServerlessEmulator, endpoint_id: str) -> None:
    emulator.control.queue_behaviors(
        endpoint_id,
        [
            {"outcome": "FAILED"},
            {"outcome": "COMPLETED", "output": {"summary": "second try"}},
        ],
    )
    job = submit(endpoint_id, "hello")
    with pytest.raises(JobError) as raised:
        job.output(timeout=WAIT_S)
    assert raised.value.status == "FAILED"

    # The SDK has no retry call, so use its client. The old Job caches FAILED: build a new one.
    retried = job.rp_client.post(f"{endpoint_id}/retry/{job.job_id}", data={})
    assert retried == {"id": job.job_id, "status": "IN_QUEUE"}
    fresh = Job(endpoint_id, job.job_id, job.rp_client)
    assert fresh.output(timeout=WAIT_S) == {"summary": "second try"}

    (snapshot,) = emulator.control.jobs(endpoint_id)
    assert snapshot["status"] == "COMPLETED"
    assert snapshot["attempt"] == 2


def test_timeout(emulator: RunpodServerlessEmulator, endpoint_id: str) -> None:
    emulator.control.queue_behaviors(
        endpoint_id, [{"executionMs": 10_000, "outcome": "COMPLETED", "output": {"late": True}}]
    )
    set_timeout(endpoint_id, 5_000)
    job = submit(endpoint_id, "slow")
    emulator.control.advance(5_000)
    with pytest.raises(JobError) as raised:
        job.output(timeout=WAIT_S)
    # Runpod ends a timed-out job FAILED, not TIMED_OUT, and the emulator does the same.
    assert raised.value.status == "FAILED"
    status = job.rp_client.get(f"{endpoint_id}/status/{job.job_id}")
    assert status["executionTime"] == 5_000  # cut exactly at the limit


def test_cancel_in_progress(emulator: RunpodServerlessEmulator, endpoint_id: str) -> None:
    emulator.control.queue_behaviors(
        endpoint_id, [{"executionMs": 60_000, "outcome": "COMPLETED", "output": {}}]
    )
    job = submit(endpoint_id, "cancel me")
    assert job.status() == "IN_PROGRESS"

    assert job.cancel()["status"] == "CANCELLED"
    # The job is not running any more: moving the clock past its end changes nothing.
    emulator.control.advance(60_000)
    with pytest.raises(JobError) as raised:
        job.output(timeout=WAIT_S)
    assert raised.value.status == "CANCELLED"
    assert runpod.Endpoint(endpoint_id).health()["jobs"]["inProgress"] == 0


def test_management_update_affects_later_job(
    emulator: RunpodServerlessEmulator, endpoint_id: str
) -> None:
    emulator.control.set_default_behavior(
        endpoint_id, {"executionMs": 10_000, "outcome": "COMPLETED", "output": {"ok": True}}
    )
    set_timeout(endpoint_id, 5_000)
    first = submit(endpoint_id, "first")
    emulator.control.advance(5_000)
    with pytest.raises(JobError) as raised:
        first.output(timeout=WAIT_S)
    assert raised.value.status == "FAILED"  # the timeout

    # The new limit applies to jobs submitted after the PATCH, not to the one that timed out.
    # The second job starts once the first one's handler ends (at 10 000), then runs 10 s.
    set_timeout(endpoint_id, 20_000)
    second = submit(endpoint_id, "second")
    emulator.control.advance(15_000)
    assert second.output(timeout=WAIT_S) == {"ok": True}


def test_runsync_with_manual_clock(emulator: RunpodServerlessEmulator, endpoint_id: str) -> None:
    emulator.control.set_default_behavior(
        endpoint_id, {"executionMs": 30_000, "outcome": "COMPLETED", "output": {"summary": "s"}}
    )
    # run_sync blocks on the emulator's clock, so it runs on a bounded thread; the clock moves
    # only once the emulator reports the request is waiting.
    call = Background(lambda: summarize(endpoint_id, "a long text", timeout_s=30))
    wait_until(lambda: emulator.control.pending_runsync() == 1, "the pending /runsync")
    emulator.control.advance(30_000)
    assert call.join() == {"summary": "s"}

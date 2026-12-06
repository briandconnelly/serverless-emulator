"""Run the pinned `runpod` SDK against the emulator behind a network guard.

Self-contained: run as `python -I smoke_script.py <mode>` with only the variables in the
environment that the test passes. Modes:

- `smoke`: the SDK's template, endpoint, run, run_sync, failure, stream and 404 paths.
- `leak-jobs`: no `RUNPOD_ENDPOINT_BASE_URL`, so `Endpoint.health()` aims at production.
- `leak-management`: no `RUNPOD_API_BASE_URL`, so `create_template` aims at production.

The guard is installed before `import runpod`. It refuses every destination except the
emulator's host and ports (taken from the environment), records each refusal, and the exit
status is non-zero whenever the record is not empty. The leak modes prove it can fail.
"""

import json
import os
import socket
import sys
import threading
import time
import traceback
import urllib.request
from collections.abc import Callable
from typing import Any
from urllib.parse import urlsplit

URL_VARIABLES = ("RUNPOD_API_BASE_URL", "RUNPOD_ENDPOINT_BASE_URL", "CONTROL_URL")
LOOPBACK = ("127.0.0.1", "localhost", "::1")
SMOKE_BUDGET_S = 50.0
LEAK_BUDGET_S = 10.0
WAIT_S = 5.0

RECORD: list[str] = []


# --- guard -------------------------------------------------------------------------------


def _allowed_destinations() -> set[tuple[str, int]]:
    allowed: set[tuple[str, int]] = set()
    for name in URL_VARIABLES:
        url = os.environ.get(name)
        if not url:
            continue
        parts = urlsplit(url)
        assert parts.hostname is not None and parts.port is not None, f"{name} needs host:port"
        hosts = LOOPBACK if parts.hostname in LOOPBACK else (parts.hostname,)
        allowed.update((host, parts.port) for host in hosts)
    return allowed


def install_guard() -> None:
    allowed = _allowed_destinations()
    real_connect = socket.socket.connect
    real_connect_ex = socket.socket.connect_ex

    def check(host: object, port: object) -> None:
        if isinstance(host, bytes):
            host = host.decode(errors="replace")
        try:
            number = int(port)  # ty: ignore[invalid-argument-type]  # any non-int is refused below
        except (TypeError, ValueError):
            number = None
        if (host, number) in allowed:
            return
        destination = f"{host}:{port}"
        RECORD.append(destination)
        raise ConnectionRefusedError(f"guard: refused {destination}")

    def check_address(address: object) -> None:
        if isinstance(address, tuple) and len(address) >= 2:
            check(address[0], address[1])
        else:
            check(address, None)

    def getaddrinfo(host: Any, port: Any, *args: Any, **kwargs: Any) -> Any:
        check(host, port)
        return real_getaddrinfo(host, port, *args, **kwargs)

    def connect(self: socket.socket, address: Any) -> Any:
        check_address(address)
        return real_connect(self, address)

    def connect_ex(self: socket.socket, address: Any) -> Any:
        check_address(address)
        return real_connect_ex(self, address)

    real_getaddrinfo = socket.getaddrinfo
    socket.getaddrinfo = getaddrinfo  # ty: ignore[invalid-assignment]  # the guard wraps it
    socket.socket.connect = connect  # ty: ignore[invalid-assignment]  # the guard wraps connect
    socket.socket.connect_ex = connect_ex  # ty: ignore[invalid-assignment]  # same


# --- helpers -----------------------------------------------------------------------------


class Background:
    """Run `target` on a daemon thread; `join` is bounded and re-raises its exception."""

    def __init__(self, target: Callable[[], Any]) -> None:
        self._target = target
        self._result: Any = None
        self._error: BaseException | None = None
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        try:
            self._result = self._target()
        except BaseException as exc:  # re-raised by join()
            self._error = exc

    @property
    def alive(self) -> bool:
        return self._thread.is_alive()

    def join(self, timeout_s: float) -> Any:
        self._thread.join(timeout_s)
        if self._thread.is_alive():
            raise TimeoutError(f"background call did not finish within {timeout_s} s")
        if self._error is not None:
            raise self._error
        return self._result


def wait_until(predicate: Callable[[], bool], what: str, timeout_s: float = WAIT_S) -> None:
    deadline = time.monotonic() + timeout_s
    while not predicate():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"timed out waiting for {what}")
        time.sleep(0.02)


def control(method: str, path: str, body: object = None) -> Any:
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(
        os.environ["CONTROL_URL"] + path,
        data=data,
        method=method,
        headers={
            "Content-Type": "application/json",
            "X-Emulator-Control-Token": os.environ["CONTROL_TOKEN"],
        },
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.load(response)


def queue_behavior(endpoint_id: str, **behavior: Any) -> None:
    control("POST", f"/_emulator/v1/endpoints/{endpoint_id}/behaviors", [behavior])


def advance(ms: int) -> None:
    control("POST", "/_emulator/v1/clock/advance", {"ms": ms})


def jobs(endpoint_id: str) -> list[dict]:
    return control("GET", f"/_emulator/v1/endpoints/{endpoint_id}/jobs")["jobs"]


def status_reads(endpoint_id: str) -> int:
    """`statusReads` of the endpoint's only job (each scenario uses a fresh endpoint)."""
    (job,) = jobs(endpoint_id)
    return job["statusReads"]


def pending_runsync() -> int:
    return control("GET", "/_emulator/v1/clock")["pendingRunsync"]


# --- the SDK scenarios -------------------------------------------------------------------


def smoke() -> None:
    import runpod
    from runpod.api.rest import run_rest_request
    from runpod.error import JobError, QueryError

    template = runpod.create_template(
        name="smoke-template", image_name="example/image:1", is_serverless=True
    )

    def new_endpoint(name: str) -> str:
        endpoint = runpod.create_endpoint(
            name=name, template_id=template["id"], gpu_ids="AMPERE_16", workers_max=1
        )
        return endpoint["id"]

    # 1. /run, then Job.output polls /status until the scripted execution ends.
    run_id = new_endpoint("smoke-run")
    queue_behavior(run_id, executionMs=3000, outcome="COMPLETED", output={"answer": 42})
    job = runpod.Endpoint(run_id).run({"input": {"n": 1}})
    poll = Background(lambda: job.output(timeout=10))
    wait_until(lambda: status_reads(run_id) >= 1, "the SDK's first status read")
    advance(3000)
    assert poll.join(WAIT_S) == {"answer": 42}

    # 2. run_sync: /runsync answers IN_PROGRESS after the default wait, the SDK then polls.
    sync_id = new_endpoint("smoke-runsync")
    queue_behavior(sync_id, executionMs=120_000, outcome="COMPLETED", output={"sync": True})
    sync = Background(lambda: runpod.Endpoint(sync_id).run_sync({"input": {"n": 2}}, timeout=30))
    wait_until(lambda: pending_runsync() == 1, "the pending /runsync")
    advance(90_000)
    wait_until(lambda: status_reads(sync_id) >= 1, "the SDK's status poll after /runsync")
    advance(30_000)
    assert sync.join(WAIT_S) == {"sync": True}

    # 3. A scripted FAILED outcome and an execution timeout both raise JobError.
    fail_id = new_endpoint("smoke-failures")
    queue_behavior(fail_id, executionMs=1000, outcome="FAILED", error="scripted failure")
    failed = runpod.Endpoint(fail_id).run({"input": {"n": 3}})
    advance(1000)
    try:
        failed.output(timeout=10)
    except JobError as exc:
        assert exc.status == "FAILED", exc.status
    else:
        raise AssertionError("a FAILED job did not raise JobError")

    queue_behavior(fail_id, executionMs=10_000, outcome="COMPLETED", output={"late": True})
    timed = runpod.Endpoint(fail_id).run({"input": {"n": 4}, "policy": {"executionTimeout": 5000}})
    advance(5000)
    try:
        timed.output(timeout=10)
    except JobError as exc:
        # A timed-out job ends FAILED, as observed live, never TIMED_OUT.
        assert exc.status == "FAILED", exc.status
    else:
        raise AssertionError("a timed-out job did not raise JobError")
    history = next(j for j in jobs(fail_id) if j["id"] == timed.job_id)["history"]
    started, ended = history[-2:]
    assert (started["status"], ended["status"]) == ("IN_PROGRESS", "FAILED"), history
    assert ended["atMs"] - started["atMs"] == 5000, history  # ended exactly at the limit

    # 4. Job.stream polls /stream and yields each chunk's output in order. The shared
    # cursor keeps unread chunks, so the outcome does not depend on when the SDK reads.
    stream_id = new_endpoint("smoke-stream")
    queue_behavior(stream_id, executionMs=3000, stream=["a", {"b": 2}, "c"])
    streamed = runpod.Endpoint(stream_id).run({"input": {"n": 5}})
    advance(1000)
    chunks = Background(lambda: list(streamed.stream()))
    advance(2000)
    assert chunks.join(WAIT_S) == ["a", {"b": 2}, "c"]

    # 5. A REST 404 surfaces as QueryError carrying the status code.
    try:
        run_rest_request("GET", "/v2/serverless/doesnotexist")
    except QueryError as exc:
        assert exc.status_code == 404, exc.status_code
    else:
        raise AssertionError("an unknown endpoint did not raise QueryError")


def leak_jobs() -> None:
    import runpod

    runpod.Endpoint("x").health()


def leak_management() -> None:
    import runpod

    runpod.create_template(name="leak", image_name="example/image:1", is_serverless=True)


MODES: dict[str, tuple[Callable[[], None], float]] = {
    "smoke": (smoke, SMOKE_BUDGET_S),
    "leak-jobs": (leak_jobs, LEAK_BUDGET_S),
    "leak-management": (leak_management, LEAK_BUDGET_S),
}


def finish(code: int) -> None:
    """Exit now; daemon threads (the SDK may still be retrying a refused call) are dropped."""
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)


def main() -> None:
    mode = sys.argv[1] if len(sys.argv) == 2 else ""
    if mode not in MODES:
        print(f"usage: smoke_script.py {{{'|'.join(MODES)}}}", file=sys.stderr)
        finish(64)
    install_guard()
    target, budget = MODES[mode]
    worker = Background(target)
    # A refused SDK call may be retried with backoff, so a leak mode stops at the first record.
    deadline = time.monotonic() + budget
    while worker.alive and not RECORD and time.monotonic() < deadline:
        time.sleep(0.02)

    code = 0
    if RECORD:
        print(f"GUARD RECORD: {json.dumps(RECORD)}")
        code = 1
    elif worker.alive:
        print(f"timed out after {budget} s", file=sys.stderr)
        code = 3
    else:
        try:
            worker.join(0)
        except BaseException:
            traceback.print_exc()
            code = 2
    if mode == "smoke" and code == 0:
        print("smoke ok")
    finish(code)


if __name__ == "__main__":
    main()

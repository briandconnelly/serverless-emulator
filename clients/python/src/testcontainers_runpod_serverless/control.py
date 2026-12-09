"""A small client for the emulator's control API (`/_emulator/v1`)."""

import time
from typing import Any
from uuid import uuid4

import httpx

TOKEN_HEADER = "X-Emulator-Control-Token"
V1 = "/_emulator/v1"


class EmulatorControlError(Exception):
    """The control API answered with a non-2xx status; `problem` is its JSON body."""

    def __init__(self, status: int, problem: dict[str, Any]) -> None:
        super().__init__(f"control API returned {status}: {problem.get('detail', problem)}")
        self.status = status
        self.problem = problem


class EmulatorControl:
    """Script behaviors, read jobs, drive the manual clock and reset the emulator."""

    def __init__(self, base_url: str, token: str) -> None:
        self._client = httpx.Client(
            base_url=base_url.rstrip("/"), headers={TOKEN_HEADER: token}, timeout=10.0
        )

    def _call(
        self, method: str, path: str, body: object = None, timeout: float | None = None
    ) -> httpx.Response:
        if timeout is None:
            response = self._client.request(method, f"{V1}{path}", json=body)
        else:
            response = self._client.request(method, f"{V1}{path}", json=body, timeout=timeout)
        if response.is_success:
            return response
        try:
            problem = response.json()
        except ValueError:
            problem = {"detail": response.text}
        if not isinstance(problem, dict):
            problem = {"detail": response.text}
        raise EmulatorControlError(response.status_code, problem)

    def set_default_behavior(self, endpoint_id: str, behavior: dict) -> None:
        self._call("PUT", f"/endpoints/{endpoint_id}/default-behavior", behavior)

    def queue_behaviors(self, endpoint_id: str, behaviors: list[dict]) -> None:
        self._call("POST", f"/endpoints/{endpoint_id}/behaviors", behaviors)

    def set_retry_behavior(self, job_id: str, behavior: dict) -> None:
        self._call("POST", f"/jobs/{job_id}/retry-behavior", behavior)

    def advance(self, ms: int) -> int:
        """Move the manual clock forward by `ms`; returns the new time in ms."""
        return self._call("POST", "/clock/advance", {"ms": ms}).json()["nowMs"]

    def now(self) -> int:
        return self._call("GET", "/clock").json()["nowMs"]

    def pending_runsync(self) -> int:
        """Open `/runsync` requests; wait for this before advancing the clock."""
        return self._call("GET", "/clock").json()["pendingRunsync"]

    def pending_lb(self) -> int:
        """Load-balanced requests waiting for a worker or a scripted delay."""
        return self._call("GET", "/clock").json()["pendingLb"]

    def jobs(self, endpoint_id: str) -> list[dict]:
        return self._call("GET", f"/endpoints/{endpoint_id}/jobs").json()["jobs"]

    def workers(self, endpoint_id: str, timeout: float | None = None) -> list[dict]:
        """Workers that have begun polling a queue-based endpoint, in first-poll order."""
        path = f"/endpoints/{endpoint_id}/workers"
        return self._call("GET", path, timeout=timeout).json()["workers"]

    def register_lb_worker(
        self,
        endpoint_id: str,
        url: str,
        worker_id: str | None = None,
        health_url: str | None = None,
        max_concurrency: int | None = None,
    ) -> str:
        """Register a worker origin on a load-balanced endpoint; returns its id."""
        worker_id = worker_id or f"worker-{uuid4().hex[:8]}"
        body: dict[str, Any] = {"url": url}
        if health_url is not None:
            body["healthUrl"] = health_url
        if max_concurrency is not None:
            body["maxConcurrency"] = max_concurrency
        self._call("PUT", f"/endpoints/{endpoint_id}/lb/workers/{worker_id}", body)
        return worker_id

    def remove_lb_worker(self, endpoint_id: str, worker_id: str) -> None:
        self._call("DELETE", f"/endpoints/{endpoint_id}/lb/workers/{worker_id}")

    def check_lb_worker(self, endpoint_id: str, worker_id: str, timeout: float = 10.0) -> dict:
        """Probe the worker's health now; returns its body (`health` is `ready` or not)."""
        path = f"/endpoints/{endpoint_id}/lb/workers/{worker_id}/check"
        return self._call("POST", path, timeout=timeout).json()

    def lb_workers(self, endpoint_id: str) -> list[dict]:
        return self._call("GET", f"/endpoints/{endpoint_id}/lb/workers").json()["workers"]

    def wait_lb_worker_ready(self, endpoint_id: str, worker_id: str, timeout: float = 30.0) -> dict:
        """Check the worker until it is `ready`; raises `TimeoutError` after `timeout` s."""
        deadline = time.monotonic() + timeout
        health = "not checked"
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                worker = self.check_lb_worker(endpoint_id, worker_id, timeout=remaining)
            except httpx.TimeoutException:
                break  # the check was given the remaining budget and used it up
            health = worker["health"]
            if health == "ready":
                return worker
            time.sleep(min(0.2, max(0.0, deadline - time.monotonic())))
        raise TimeoutError(
            f"Worker {worker_id} was not ready after {timeout:g} s (last health: {health})."
        )

    def set_lb_default_behavior(self, endpoint_id: str, behavior: dict) -> None:
        self._call("PUT", f"/endpoints/{endpoint_id}/lb/default-behavior", behavior)

    def clear_lb_default_behavior(self, endpoint_id: str) -> None:
        self._call("DELETE", f"/endpoints/{endpoint_id}/lb/default-behavior")

    def queue_lb_behaviors(self, endpoint_id: str, behaviors: list[dict]) -> None:
        self._call("POST", f"/endpoints/{endpoint_id}/lb/behaviors", behaviors)

    def lb_requests(self, endpoint_id: str) -> list[dict]:
        return self._call("GET", f"/endpoints/{endpoint_id}/lb/requests").json()["requests"]

    def reset(self) -> None:
        self._call("POST", "/reset")

    def close(self) -> None:
        self._client.close()

"""A small client for the emulator's control API (`/_emulator/v1`)."""

from typing import Any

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

    def _call(self, method: str, path: str, body: object = None) -> httpx.Response:
        response = self._client.request(method, f"{V1}{path}", json=body)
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

    def jobs(self, endpoint_id: str) -> list[dict]:
        return self._call("GET", f"/endpoints/{endpoint_id}/jobs").json()["jobs"]

    def reset(self) -> None:
        self._call("POST", "/reset")

    def close(self) -> None:
        self._client.close()

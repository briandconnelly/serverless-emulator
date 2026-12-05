"""Job scenarios against a scripted job API (management goes to the emulator).

Not conformance evidence: it only proves the scenarios run end to end without harness
errors, clean up, and produce fixtures that pass `redact_check`, before the live probe.
"""

from dataclasses import dataclass
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from fastapi.testclient import TestClient

from conformance.normalize import redact_check, spec_allowlist
from conformance.run import run_scenario
from conformance.scenarios import SCENARIOS
from conformance.targets import API_KEY, OMIT, Api, EmulatorTarget
from serverless_emulator.app import EmulatorState, create_api_app
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.spec import Spec

JOBS = sorted(name for name, s in SCENARIOS.items() if s.surface == "jobs")


@dataclass
class _Job:
    endpoint_id: str
    job_input: dict
    timeout_ms: int
    queued_only: bool
    polls: int = 0
    status: str = "IN_QUEUE"


class ScriptedJobs:
    """Each status poll advances a job: IN_QUEUE, IN_PROGRESS, then its outcome."""

    name = "scripted"

    def __init__(self, management: EmulatorTarget) -> None:
        self._management = management
        self._jobs: dict[str, _Job] = {}

    def request(
        self,
        api: Api,
        method: str,
        path: str,
        *,
        json: object | None = None,
        headers: dict[str, str] | None = None,
        raw_body: bytes | None = None,
    ) -> httpx.Response:
        if api == "management":
            return self._management.request(
                api, method, path, json=json, headers=headers, raw_body=raw_body
            )
        if (headers or {}).get("Authorization") in (API_KEY, OMIT):
            return httpx.Response(401, json={"error": "unauthorized"})
        url = urlsplit(path)
        _, _, endpoint_id, op, *rest = url.path.split("/")
        if raw_body is not None:
            return httpx.Response(413, text="request entity too large")
        if op in ("run", "runsync"):
            return self._submit(endpoint_id, op, json, parse_qs(url.query))
        if op == "health":
            counts = dict.fromkeys(("completed", "failed", "inProgress", "inQueue", "retried"), 0)
            return httpx.Response(200, json={"jobs": counts, "workers": {"idle": 0, "running": 0}})
        if op == "purge-queue":
            queued = [i for i, j in self._jobs.items() if j.status == "IN_QUEUE"]
            for job_id in queued:
                del self._jobs[job_id]
            return httpx.Response(200, json={"removed": len(queued), "status": "completed"})
        job = self._jobs.get(rest[0]) if rest else None
        if job is None:
            return httpx.Response(404, json={"error": "job not found"})
        if op == "cancel":
            job.status, job.polls = "CANCELLED", 99
        elif op == "retry":
            job.status, job.polls = "IN_QUEUE", 0
        elif op == "status":
            self._advance(job)
        return httpx.Response(200, json={"id": rest[0], "status": job.status})

    def _submit(
        self, endpoint_id: str, op: str, body: object, query: dict[str, list[str]]
    ) -> httpx.Response:
        if not isinstance(body, dict) or "input" not in body:
            return httpx.Response(400, json={"error": "input is required"})
        endpoint = self._management.request("management", "GET", f"/v2/serverless/{endpoint_id}")
        resource = endpoint.json()
        policy = body.get("policy") or {}
        job = _Job(
            endpoint_id,
            body["input"],
            policy.get("executionTimeout", resource["timeout"]),
            queued_only=resource["workers"]["max"] == 0,
        )
        job_id = f"job-{len(self._jobs) + 1}"
        self._jobs[job_id] = job
        if op == "run":
            return httpx.Response(200, json={"id": job_id, "status": "IN_QUEUE"})
        wait_ms = int(query.get("wait", ["90000"])[0])
        if wait_ms < 1000 * job.job_input.get("seconds", 0):
            job.status, job.polls = "IN_PROGRESS", 2
        else:
            job.polls = 2
            self._advance(job)
        return httpx.Response(
            200, json={"id": job_id, "status": job.status, "delayTime": 1, "executionTime": 2}
        )

    def _advance(self, job: _Job) -> None:
        if job.queued_only or job.status in ("CANCELLED",):
            return
        job.polls += 1
        if job.polls == 2:
            job.status = "IN_PROGRESS"
        elif job.polls >= 3:
            seconds = job.job_input.get("seconds", 0)
            if job.job_input.get("mode") == "fail":
                job.status = "FAILED"
            elif job.timeout_ms < seconds * 1000:
                job.status = "TIMED_OUT"
            else:
                job.status = "COMPLETED"


@pytest.mark.parametrize("name", JOBS)
def test_job_scenarios_run_against_scripted_jobs(
    name: str, spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    allowed_keys, literals = spec_allowlist(spec.document)
    target = ScriptedJobs(EmulatorTarget(TestClient(create_api_app(config, state))))
    result = run_scenario(
        target,
        SCENARIOS[name],
        handler_image="conformance-handler:dev",
        allowed_keys=allowed_keys,
        literals=literals,
        source="serverless-emulator",
        sleep=lambda seconds: None,
    )
    assert result.error is None
    assert all(ok for _, ok in result.checkpoints)
    assert result.cleanup_failures == []
    assert state.store.endpoints == {}
    assert state.store.templates == {}
    assert result.fixture is not None
    redact_check(result.fixture)

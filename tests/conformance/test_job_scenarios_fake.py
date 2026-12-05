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
        endpoint = self._management.request("management", "GET", f"/v2/serverless/{endpoint_id}")
        resource = endpoint.json()
        if resource["workers"]["max"] == 0:  # refused before validation, as the live API does
            return httpx.Response(
                409,
                json={
                    "title": "Conflict",
                    "status": 409,
                    "detail": "endpoint is paused",
                    "code": "ENDPOINT_PAUSED",
                },
                headers={"content-type": "application/problem+json"},
            )
        if not isinstance(body, dict) or "input" not in body:
            return httpx.Response(400, json={"error": "input is required"})
        policy = body.get("policy") or {}
        job = _Job(
            endpoint_id,
            body["input"],
            # An endpoint timeout of 0 (the live default) sets none: the documented
            # 600000 ms executionTimeout default applies.
            policy.get("executionTimeout", resource["timeout"] or 600000),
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

    def _occupied(self, job: _Job) -> bool:
        """Whether another job holds the endpoint's single worker (an unfinished long sleep
        job)."""
        return any(
            other is not job
            and other.endpoint_id == job.endpoint_id
            and other.job_input.get("mode") == "sleep"
            and other.job_input.get("seconds", 0) >= 60
            and other.status in ("IN_QUEUE", "IN_PROGRESS")
            for other in self._jobs.values()
        )

    def _advance(self, job: _Job) -> None:
        if self._occupied(job) or job.status in ("CANCELLED",):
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


def _scripted_result(name: str, spec: Spec, config: EmulatorConfig, state: EmulatorState):
    allowed_keys, literals = spec_allowlist(spec.document)
    target = ScriptedJobs(EmulatorTarget(TestClient(create_api_app(config, state))))
    return run_scenario(
        target,
        SCENARIOS[name],
        handler_image="conformance-handler:dev",
        allowed_keys=allowed_keys,
        literals=literals,
        source="serverless-emulator",
        sleep=lambda seconds: None,
    )


def _endpoint_workers_max(result) -> int:
    (create,) = (s for s in result.raw_steps if s.label == "create endpoint")
    assert isinstance(create.body, dict)
    return create.body["workers"]["max"]


@pytest.mark.parametrize("name", ["run_without_input", "run_oversized"])
def test_validation_scenarios_observe_validation_not_the_pause(
    name: str, spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    result = _scripted_result(name, spec, config, state)
    assert result.error is None
    assert _endpoint_workers_max(result) == 1
    submitted = [s for s in result.raw_steps if s.method == "POST" and "/run" in s.path]
    assert submitted
    assert all(s.status != 409 for s in submitted)
    assert any("not the ENDPOINT_PAUSED pause" in d for d, _ in result.checkpoints)


@pytest.mark.parametrize("name", ["ttl_expiry_in_queue", "purge_queue"])
def test_queue_scenarios_occupy_the_worker_and_release_it(
    name: str, spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    result = _scripted_result(name, spec, config, state)
    assert result.error is None
    assert _endpoint_workers_max(result) == 1
    labels = [s.label for s in result.raw_steps]
    assert labels.index("run occupying sleep") < labels.index("cancel occupying job")
    assert labels[-1] == "cancel occupying job"
    occupier = next(s for s in result.raw_steps if s.label == "run occupying sleep")
    assert occupier.status == 200


def test_health_shape_records_the_paused_refusal(
    spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    result = _scripted_result("health_shape", spec, config, state)
    assert result.error is None
    assert _endpoint_workers_max(result) == 0
    step = next(s for s in result.raw_steps if s.label == "run on a paused endpoint")
    assert step.status == 409
    assert isinstance(step.body, dict)
    assert step.body["code"] == "ENDPOINT_PAUSED"
    assert result.unlisted_literals == set()
    assert result.fixture is not None
    recorded = next(s for s in result.fixture["steps"] if s["label"] == "run on a paused endpoint")
    assert recorded["body"]["code"] == "ENDPOINT_PAUSED"


class _VirtualClock:
    """Scenario time that moves only when the scenario sleeps."""

    def __init__(self) -> None:
        self.now = 0.0

    def sleep(self, seconds: float) -> None:
        self.now += seconds

    def clock(self) -> float:
        return self.now


class _NoTimeouts(ScriptedJobs):
    """No execution timeout is enforced (as the first live probe saw) and, as live, a retry
    of a COMPLETED job is refused."""

    def _advance(self, job: _Job) -> None:
        super()._advance(job)
        if job.status == "TIMED_OUT":
            job.status = "COMPLETED"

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
        if api == "jobs":
            _, _, _, op, *rest = urlsplit(path).path.split("/")
            if op == "retry" and self._jobs[rest[0]].status == "COMPLETED":
                return httpx.Response(400, json={"title": "Bad Request", "status": 400})
        return super().request(api, method, path, json=json, headers=headers, raw_body=raw_body)


class _StaleAfterRetry(ScriptedJobs):
    """After a retry, the first `stale_polls` status polls still show `TIMED_OUT`."""

    def __init__(self, management: EmulatorTarget, stale_polls: int) -> None:
        super().__init__(management)
        self._stale_polls = stale_polls
        self._stale: dict[str, int] = {}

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
        if api == "jobs":
            _, _, _, op, *rest = urlsplit(path).path.split("/")
            if op == "retry":
                self._stale[rest[0]] = self._stale_polls
            elif op == "status" and self._stale.get(rest[0], 0) > 0:
                self._stale[rest[0]] -= 1
                return httpx.Response(200, json={"id": rest[0], "status": "TIMED_OUT"})
        return super().request(api, method, path, json=json, headers=headers, raw_body=raw_body)


class _PolicyIgnored(ScriptedJobs):
    """Only the endpoint `timeout` is enforced; `policy.executionTimeout` is ignored."""

    def _submit(
        self, endpoint_id: str, op: str, body: object, query: dict[str, list[str]]
    ) -> httpx.Response:
        response = super()._submit(endpoint_id, op, body, query)
        if isinstance(body, dict) and body.get("policy") and _ok_json_id(response):
            self._jobs[response.json()["id"]].timeout_ms = 600000
        return response


class _WorkerAlwaysRunning(ScriptedJobs):
    """`/health` always shows one running worker (and, if `idle`, also one idle one)."""

    def __init__(self, management: EmulatorTarget, idle: int = 0) -> None:
        super().__init__(management)
        self._idle = idle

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
        response = super().request(api, method, path, json=json, headers=headers, raw_body=raw_body)
        if api == "jobs" and path.endswith("/health"):
            body = response.json()
            body["workers"]["running"] = 1
            body["workers"]["idle"] = self._idle
            return httpx.Response(200, json=body)
        return response


def _ok_json_id(response: httpx.Response) -> bool:
    return response.status_code == 200 and "id" in response.json()


class _SleepNeverStarts(ScriptedJobs):
    """Sleep jobs stay IN_QUEUE (e.g. a worker that never picks them up)."""

    def _advance(self, job: _Job) -> None:
        if job.job_input.get("mode") != "sleep":
            super()._advance(job)


def _run_on(target: ScriptedJobs, name: str, spec: Spec):
    allowed_keys, literals = spec_allowlist(spec.document)
    time = _VirtualClock()
    return run_scenario(
        target,
        SCENARIOS[name],
        handler_image="conformance-handler:dev",
        allowed_keys=allowed_keys,
        literals=literals,
        source="serverless-emulator",
        sleep=time.sleep,
        clock=time.clock,
    )


def test_timeout_probe_records_no_timeout_without_failing(
    spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    target = _NoTimeouts(EmulatorTarget(TestClient(create_api_app(config, state))))
    result = _run_on(target, "execution_timeout_then_retry", spec)
    assert result.error is None
    assert result.fixture is not None
    observed = result.fixture["observations"]
    enforcement = observed["execution timeout enforcement"]
    assert not enforcement["policyOnlyTimedOut"] and not enforcement["endpointOnlyTimedOut"]
    retry = observed["retry after timeout"]
    assert not retry["timedOutJobFound"]
    assert retry["retriedPolicyOnlyTrial"]
    assert retry["retryHttpStatus"] == 400
    assert not retry["nonTerminalSeenAfterRetry"]
    assert retry["retryAttempt"] is None and retry["statusesAfterRetry"] == []
    labels = [s.label for s in result.raw_steps]
    assert labels[-1] == "retry"
    assert not any("health after wait" in label for label in labels)  # nothing timed out
    # The endpoint-only trial uses the timeout sent at create; only policy-only follows a PATCH.
    assert labels.index("endpoint 10000 no policy run") < labels.index("patch endpoint timeout 0")
    assert observed["endpoint timeout settings"] == {
        "createdTimeout": 10000,
        "patch0ResponseTimeout": 0,
        "patch0GetTimeout": 0,
    }


def _retry_observation(target: ScriptedJobs, spec: Spec) -> tuple[dict, list[str]]:
    result = _run_on(target, "execution_timeout_then_retry", spec)
    assert result.error is None
    assert all(ok for _, ok in result.checkpoints)
    assert result.fixture is not None
    labels = [s.label for s in result.raw_steps]
    return result.fixture["observations"]["retry after timeout"], labels


def test_retry_waits_out_a_stale_terminal_status(
    spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    target = _StaleAfterRetry(EmulatorTarget(TestClient(create_api_app(config, state))), 2)
    retry, labels = _retry_observation(target, spec)
    assert retry["nonTerminalSeenAfterRetry"]
    assert retry["statusesAfterRetry"] == [
        {"status": "TIMED_OUT"},
        {"status": "IN_QUEUE"},
        {"status": "IN_PROGRESS"},
        {"status": "TIMED_OUT"},
    ]
    assert labels[labels.index("retry") + 1 :][:2] == [
        "after retry status 1 TIMED_OUT",
        "after retry status 2 IN_QUEUE",
    ]
    assert labels[-2:] == ["retry attempt status 1 IN_PROGRESS", "retry attempt status 2 TIMED_OUT"]


def test_retry_records_a_requeue_that_never_shows(
    spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    target = _StaleAfterRetry(EmulatorTarget(TestClient(create_api_app(config, state))), 10_000)
    retry, labels = _retry_observation(target, spec)
    assert not retry["nonTerminalSeenAfterRetry"]
    assert retry["statusesAfterRetry"] == [{"status": "TIMED_OUT"}]
    assert labels[-1] == "after retry status 1 TIMED_OUT"


def test_worker_wait_is_bounded_and_recorded(
    spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    target = _WorkerAlwaysRunning(EmulatorTarget(TestClient(create_api_app(config, state))))
    result = _run_on(target, "execution_timeout_then_retry", spec)
    assert result.error is None
    assert result.fixture is not None
    wait = result.fixture["observations"]["worker wait"]
    # The fake's TIMED_OUT bodies carry no executionTime: the bound is the full sleep + 5 s.
    assert wait["afterEndpointOnlyIdle"] is False
    assert wait["afterEndpointOnlyBoundSeconds"] == 65
    assert wait["afterEndpointOnlySeconds"] >= 65


def test_an_idle_worker_counts_as_free_even_if_running(
    spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    target = _WorkerAlwaysRunning(EmulatorTarget(TestClient(create_api_app(config, state))), 1)
    result = _run_on(target, "execution_timeout_then_retry", spec)
    assert result.error is None
    assert result.fixture is not None
    wait = result.fixture["observations"]["worker wait"]
    assert wait["afterEndpointOnlyIdle"] is True
    assert wait["afterEndpointOnlySeconds"] == 0


@pytest.mark.parametrize("name", ["execution_timeout_then_retry", "endpoint_timeout_precedence"])
def test_timeout_probes_keep_the_worker_past_the_longest_wait(
    name: str, spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    result = _scripted_result(name, spec, config, state)
    assert result.error is None
    (create,) = (s for s in result.raw_steps if s.label == "create endpoint")
    assert isinstance(create.body, dict)
    # Longer than a worker-free wait (rest of a 60 s sleep + 5 s), so no scale-down.
    assert create.body["workers"]["idleTimeout"] > 65
    assert create.body["timeout"] == 10000


def test_retry_of_the_endpoint_only_job_restores_the_endpoint_timeout(
    spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    target = _PolicyIgnored(EmulatorTarget(TestClient(create_api_app(config, state))))
    retry, labels = _retry_observation(target, spec)
    assert retry["timedOutJobFound"] and not retry["retriedPolicyOnlyTrial"]
    assert labels.index("patch endpoint timeout 10000") < labels.index("retry")
    assert retry["statusesAfterRetry"][-1] == {"status": "TIMED_OUT"}
    # Only the endpoint-only trial timed out, so only it waits for a free worker.
    assert "endpoint 10000 no policy health after wait" in labels
    assert "policy 10000 endpoint 0 health after wait" not in labels


def test_started_ttl_probe_is_inconclusive_when_the_job_never_starts(
    spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    target = _SleepNeverStarts(EmulatorTarget(TestClient(create_api_app(config, state))))
    result = _run_on(target, "ttl_started_job", spec)
    assert result.error is None
    assert all(ok for _, ok in result.checkpoints)
    assert result.fixture is not None
    ttl = result.fixture["observations"]["ttl on a started job"]
    assert ttl["inconclusive"] and not ttl["inProgressBeforeTtl"]
    assert ttl["secondsToInProgress"] is None
    assert ttl["atRead"] == {"status": "IN_QUEUE"}
    assert ttl["secondsAtRead"] == 30.0
    labels = [s.label for s in result.raw_steps]
    assert labels[-2:] == ["status at 30 s", "cancel job"]

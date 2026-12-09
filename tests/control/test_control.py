"""The control API on `/_emulator/v1`, driving a manual-clock emulator."""

import dataclasses

import httpx
import pytest
from fastapi.testclient import TestClient

from serverless_emulator.app import EmulatorState, create_api_app, create_control_app
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.jobs.behaviors import ScriptedBehaviors
from serverless_emulator.spec import Spec
from serverless_emulator.worker import routes as worker_routes
from tests.jobs.test_routes import ENDPOINT_BODY, LB_ENDPOINT_BODY, Background, wait_until

AUTH = {"Authorization": "Bearer test"}
V1 = "/_emulator/v1"
PROBLEM = "application/problem+json"
UNKNOWN_JOB = "00000000-0000-0000-0000-000000000000-u1"


@dataclasses.dataclass
class Rig:
    state: EmulatorState
    api: TestClient
    api_other: TestClient  # for requests made while `api` is busy on another thread
    control: TestClient
    endpoint_id: str

    def run(self, body: object = None) -> str:
        response = self.api.post(
            f"/v2/{self.endpoint_id}/run", json={"input": {"n": 1}} if body is None else body
        )
        assert response.status_code == 200, response.text
        return response.json()["id"]

    def status(self, job_id: str) -> dict:
        response = self.api.get(f"/v2/{self.endpoint_id}/status/{job_id}")
        assert response.status_code == 200, response.text
        return response.json()

    def put_default(self, body: object) -> httpx.Response:
        return self.control.put(f"{V1}/endpoints/{self.endpoint_id}/default-behavior", json=body)


def make_rig(spec: Spec, config: EmulatorConfig | None = None, endpoint: dict | None = None) -> Rig:
    config = config or EmulatorConfig(clock="manual")
    state = EmulatorState.create(config, spec)
    api_app = create_api_app(config, state)
    api = TestClient(api_app, headers=AUTH)
    created = api.post("/v2/serverless", json=endpoint or ENDPOINT_BODY)
    assert created.status_code == 201, created.text
    control = TestClient(create_control_app(config, state))
    return Rig(state, api, TestClient(api_app, headers=AUTH), control, created.json()["id"])


@pytest.fixture
def rig(spec: Spec) -> Rig:
    return make_rig(spec)


def assert_problem(response: httpx.Response, status: int, title: str) -> dict:
    assert response.status_code == status, response.text
    assert response.headers["content-type"] == PROBLEM
    body = response.json()
    assert body["title"] == title
    assert body["status"] == status
    assert body["detail"]
    return body


def scripted(rig: Rig) -> ScriptedBehaviors:
    assert isinstance(rig.state.behaviors, ScriptedBehaviors)
    return rig.state.behaviors


# --- behaviors -----------------------------------------------------------------------


def test_default_behavior_applies_to_new_jobs(rig: Rig) -> None:
    behavior = {"executionMs": 500, "output": {"scripted": True}}
    response = rig.put_default(behavior)
    assert response.status_code == 200, response.text
    assert response.json() == {
        "queueDelayMs": 0,
        "executionMs": 500,
        "outcome": "COMPLETED",
        "output": {"scripted": True},
        "error": None,
        "stream": None,
        "returnAggregateStream": False,
        "worker": "scripted",
    }
    job_id = rig.run()
    assert rig.status(job_id) == {"id": job_id, "status": "IN_PROGRESS", "delayTime": 0}
    rig.control.post(f"{V1}/clock/advance", json={"ms": 500})
    assert rig.status(job_id)["output"] == {"scripted": True}


def test_queued_behaviors_bind_in_submission_order(rig: Rig) -> None:
    rig.put_default({"output": "default"})
    response = rig.control.post(
        f"{V1}/endpoints/{rig.endpoint_id}/behaviors",
        json=[{"output": "first"}, {"output": "second"}],
    )
    assert response.status_code == 200, response.text
    assert response.json() == {"queued": 2}
    ids = [rig.run() for _ in range(3)]
    assert [rig.status(job_id)["output"] for job_id in ids] == ["first", "second", "default"]


def test_stream_behavior_round_trips(rig: Rig) -> None:
    behavior = {"executionMs": 300, "stream": ["a", {"b": 1}], "returnAggregateStream": True}
    response = rig.put_default(behavior)
    assert response.status_code == 200, response.text
    assert response.json() == {
        "queueDelayMs": 0,
        "executionMs": 300,
        "outcome": "COMPLETED",
        "output": None,
        "error": None,
        "stream": ["a", {"b": 1}],
        "returnAggregateStream": True,
        "worker": "scripted",
    }
    job_id = rig.run()
    rig.control.post(f"{V1}/clock/advance", json={"ms": 300})
    assert rig.status(job_id)["output"] == ["a", {"b": 1}]


def test_external_worker_behavior_round_trips(rig: Rig) -> None:
    response = rig.put_default({"worker": "external", "queueDelayMs": 10})
    assert response.status_code == 200, response.text
    returned = response.json()
    assert returned["worker"] == "external"
    # What the control API returns is valid to send back, as default, queued or retry.
    assert rig.put_default(returned).json() == returned
    queued = rig.control.post(f"{V1}/endpoints/{rig.endpoint_id}/behaviors", json=[returned])
    assert queued.status_code == 200, queued.text
    job_id = rig.run()
    assert rig.status(job_id)["status"] == "IN_QUEUE"
    retry = rig.control.post(f"{V1}/jobs/{job_id}/retry-behavior", json=returned)
    assert retry.status_code == 200, retry.text
    assert retry.json() == returned


def test_external_worker_behavior_rejects_scripted_fields(rig: Rig) -> None:
    for field, value in (
        ("executionMs", 5),
        ("outcome", "FAILED"),
        ("output", 1),
        ("error", "e"),
        ("stream", ["a"]),
        ("returnAggregateStream", True),
    ):
        response = rig.put_default({"worker": "external", field: value})
        assert_problem(response, 422, "Unprocessable Entity")


def test_queued_behaviors_must_be_a_non_empty_list(rig: Rig) -> None:
    url = f"{V1}/endpoints/{rig.endpoint_id}/behaviors"
    for body in ([], {"output": 1}, [{"nope": 1}], [1]):
        assert_problem(rig.control.post(url, json=body), 422, "Unprocessable Entity")


def test_invalid_behavior_422_stores_nothing(rig: Rig) -> None:
    for body in (
        {"outcome": "NOPE"},
        {"executionMs": -1},
        {"executionMs": 1.5},
        {"extra": 1},
        [],
        {"stream": [1], "output": 1},
    ):
        assert_problem(rig.put_default(body), 422, "Unprocessable Entity")
    job_id = rig.run({"input": "echo"})
    assert rig.status(job_id)["output"] == "echo"


def test_retry_behavior_for_specific_job(rig: Rig) -> None:
    rig.put_default({"outcome": "FAILED", "error": "boom"})
    job_id = rig.run()
    assert rig.status(job_id)["status"] == "FAILED"
    response = rig.control.post(
        f"{V1}/jobs/{job_id}/retry-behavior", json={"output": {"second": "try"}}
    )
    assert response.status_code == 200, response.text
    assert response.json()["output"] == {"second": "try"}
    retried = rig.api.post(f"/v2/{rig.endpoint_id}/retry/{job_id}")
    assert retried.status_code == 200, retried.text
    assert rig.status(job_id) == {
        "id": job_id,
        "status": "COMPLETED",
        "delayTime": 0,
        "executionTime": 0,
        "output": {"second": "try"},
    }


def test_qb_behavior_setters_on_lb_endpoint_are_409(spec: Spec) -> None:
    rig = make_rig(
        spec,
        endpoint={
            **ENDPOINT_BODY,
            "type": "LOAD_BALANCER",
            "scaling": {"type": "REQUEST_COUNT", "requestCount": 2},
        },
    )
    assert_problem(rig.put_default({"output": 1}), 409, "Conflict")
    response = rig.control.post(f"{V1}/endpoints/{rig.endpoint_id}/behaviors", json=[{"output": 1}])
    assert_problem(response, 409, "Conflict")


def test_behavior_routes_409_without_scripted_behaviors(spec: Spec) -> None:
    class Plain:
        def for_submission(self, endpoint_id: str, body: dict):  # noqa: ANN202
            raise AssertionError("not used")

        def for_retry(self, endpoint_id: str, job_id: str, body: dict):  # noqa: ANN202
            raise AssertionError("not used")

        def reset(self) -> None: ...

        def forget_endpoint(self, endpoint_id: str) -> None: ...

    config = EmulatorConfig(clock="manual")
    state = EmulatorState.create(config, spec, behaviors=Plain())
    api = TestClient(create_api_app(config, state), headers=AUTH)
    endpoint_id = api.post("/v2/serverless", json=ENDPOINT_BODY).json()["id"]
    control = TestClient(create_control_app(config, state))
    assert_problem(
        control.put(f"{V1}/endpoints/{endpoint_id}/default-behavior", json={}), 409, "Conflict"
    )
    assert_problem(
        control.post(f"{V1}/endpoints/{endpoint_id}/behaviors", json=[{}]), 409, "Conflict"
    )


def test_behavior_routes_reject_non_finite(rig: Rig) -> None:
    rig.put_default({"outcome": "FAILED"})
    failed_job = rig.run()
    endpoint = f"{V1}/endpoints/{rig.endpoint_id}"
    routes = (
        ("PUT", f"{endpoint}/default-behavior", "{}"),
        ("POST", f"{endpoint}/behaviors", "[{}]"),
        ("POST", f"{V1}/jobs/{failed_job}/retry-behavior", "{}"),
    )
    for literal in ("NaN", "Infinity", "-Infinity", "1e400"):
        behavior = '{"output": {"x": [%s]}}' % literal  # noqa: UP031
        for method, url, template in routes:
            response = rig.control.request(
                method,
                url,
                content=template.replace("{}", behavior).encode(),
                headers={"content-type": "application/json"},
            )
            assert_problem(response, 422, "Unprocessable Entity")
    # Nothing was stored: the default is still the failing one, nothing is queued, and the
    # failed job has no retry override, so its retry follows the default and fails again.
    assert scripted(rig).for_submission(rig.endpoint_id, {}).outcome == "FAILED"
    retried = rig.api.post(f"/v2/{rig.endpoint_id}/retry/{failed_job}")
    assert retried.status_code == 200, retried.text
    assert rig.status(failed_job)["status"] == "FAILED"


# --- jobs ----------------------------------------------------------------------------


def test_jobs_listing(spec: Spec) -> None:
    rig = make_rig(spec, EmulatorConfig(clock="manual", strict=False))
    rig.put_default({"outcome": "FAILED", "error": "boom", "executionMs": 100})
    job_id = rig.run({"input": {"a": 1}, "s3Config": {"accessId": "x", "accessSecret": "y"}})
    rig.control.post(f"{V1}/clock/advance", json={"ms": 100})
    response = rig.control.get(f"{V1}/endpoints/{rig.endpoint_id}/jobs")
    assert response.status_code == 200, response.text
    (job,) = response.json()["jobs"]
    assert job["id"] == job_id
    assert job["endpointId"] == rig.endpoint_id
    assert job["status"] == "FAILED"
    assert job["attempt"] == 1
    assert job["error"] == "boom"
    assert job["request"] == {"input": {"a": 1}, "s3Config": "<redacted>"}
    assert [entry["status"] for entry in job["history"]] == ["IN_QUEUE", "IN_PROGRESS", "FAILED"]
    assert job["removed"] is None
    # Retention removes the job 30 minutes after it ends; the listing keeps the record.
    rig.control.post(f"{V1}/clock/advance", json={"ms": 30 * 60 * 1000})
    (job,) = rig.control.get(f"{V1}/endpoints/{rig.endpoint_id}/jobs").json()["jobs"]
    assert job["removed"] == {"atMs": 100 + 30 * 60 * 1000, "reason": "retention"}


# --- workers -------------------------------------------------------------------------


@pytest.fixture
def short_polls(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(worker_routes, "POLL_WAIT_S", 0.01)


def test_workers_lists_take_pollers_in_first_poll_order(rig: Rig, short_polls: None) -> None:
    worker_url = f"/_worker/v1/{rig.endpoint_id}"
    assert rig.api.get(f"{worker_url}/job-take/w2").status_code == 204
    rig.control.post(f"{V1}/clock/advance", json={"ms": 10})
    assert rig.api.get(f"{worker_url}/job-take-batch/w1?batch_size=2").status_code == 204
    rig.control.post(f"{V1}/clock/advance", json={"ms": 10})
    for path in ("job-take/w1", "job-take/w2", "job-stop/w2", "job-stop/stop-only"):
        assert rig.api.get(f"{worker_url}/{path}").status_code == 204

    response = rig.control.get(f"{V1}/endpoints/{rig.endpoint_id}/workers")
    assert response.status_code == 200, response.text
    assert response.json() == {
        "workers": [{"workerId": "w2", "firstPollAt": 0}, {"workerId": "w1", "firstPollAt": 10}]
    }


def test_workers_empty_before_any_poll(rig: Rig) -> None:
    response = rig.control.get(f"{V1}/endpoints/{rig.endpoint_id}/workers")
    assert response.status_code == 200, response.text
    assert response.json() == {"workers": []}


def test_workers_cleared_by_reset_and_endpoint_delete(rig: Rig, short_polls: None) -> None:
    endpoint_id = rig.endpoint_id
    assert rig.api.get(f"/_worker/v1/{endpoint_id}/job-take/w1").status_code == 204
    assert rig.control.get(f"{V1}/endpoints/{endpoint_id}/workers").json()["workers"]
    assert rig.control.post(f"{V1}/reset").status_code == 204
    assert rig.state.scheduler.workers(endpoint_id) == []

    created = rig.api.post("/v2/serverless", json=ENDPOINT_BODY)
    assert created.status_code == 201, created.text
    endpoint_id = created.json()["id"]
    url = f"{V1}/endpoints/{endpoint_id}/workers"
    assert rig.control.get(url).json() == {"workers": []}
    assert rig.api.get(f"/_worker/v1/{endpoint_id}/job-take/w1").status_code == 204
    assert rig.control.get(url).json()["workers"]

    assert rig.api.delete(f"/v2/serverless/{endpoint_id}").status_code == 204
    assert_problem(rig.control.get(url), 404, "Not Found")
    assert rig.state.scheduler.workers(endpoint_id) == []
    assert rig.api.get(f"/_worker/v1/{endpoint_id}/job-take/late").status_code == 204
    assert rig.state.scheduler.workers(endpoint_id) == []


def test_workers_unknown_endpoint_404(rig: Rig, short_polls: None) -> None:
    assert rig.api.get("/_worker/v1/nope/job-take/w1").status_code == 204
    response = rig.control.get(f"{V1}/endpoints/nope/workers")
    assert assert_problem(response, 404, "Not Found")["detail"] == "Endpoint not found."
    assert rig.state.scheduler.workers("nope") == []


def test_workers_lb_endpoint_409(spec: Spec) -> None:
    rig = make_rig(spec, endpoint=LB_ENDPOINT_BODY)
    response = rig.control.get(f"{V1}/endpoints/{rig.endpoint_id}/workers")
    assert assert_problem(response, 409, "Conflict")["detail"] == "not allowed for QB API"


# --- clock ---------------------------------------------------------------------------


def test_clock_get_and_advance(rig: Rig) -> None:
    assert rig.control.get(f"{V1}/clock").json() == {
        "mode": "manual",
        "nowMs": 0,
        "pendingRunsync": 0,
        "pendingLb": 0,
    }
    advanced = rig.control.post(f"{V1}/clock/advance", json={"ms": 250})
    assert advanced.status_code == 200
    assert advanced.json() == {"nowMs": 250}
    assert rig.control.get(f"{V1}/clock").json()["nowMs"] == 250

    rig.put_default({"executionMs": 1000, "output": "done"})
    url = f"/v2/{rig.endpoint_id}/runsync"
    pending = Background(lambda: rig.api.post(url, json={"input": 1}))
    wait_until(lambda: rig.control.get(f"{V1}/clock").json()["pendingRunsync"] == 1)
    assert rig.control.post(f"{V1}/clock/advance", json={"ms": 1000}).json() == {"nowMs": 1250}
    response = pending.join()
    assert response.status_code == 200, response.text
    assert response.json()["output"] == "done"
    assert rig.control.get(f"{V1}/clock").json()["pendingRunsync"] == 0


@pytest.mark.parametrize("body", [{"ms": -1}, {"ms": 1.5}, {"ms": True}, {"ms": "10"}, {}, []])
def test_clock_advance_rejects_bad_ms(rig: Rig, body: object) -> None:
    assert_problem(rig.control.post(f"{V1}/clock/advance", json=body), 422, "Unprocessable Entity")
    assert rig.control.get(f"{V1}/clock").json()["nowMs"] == 0


def test_advance_on_real_clock_409(spec: Spec) -> None:
    rig = make_rig(spec, EmulatorConfig(clock="real"))
    body = assert_problem(rig.control.post(f"{V1}/clock/advance", json={"ms": 1}), 409, "Conflict")
    assert "manual" in body["detail"]
    clock = rig.control.get(f"{V1}/clock").json()
    assert clock["mode"] == "real"
    assert isinstance(clock["nowMs"], int)


# --- reset ---------------------------------------------------------------------------


def test_reset_clears_everything(rig: Rig) -> None:
    rig.put_default({"output": "scripted"})
    rig.control.post(f"{V1}/endpoints/{rig.endpoint_id}/behaviors", json=[{"output": "q"}])
    rig.run()
    response = rig.control.post(f"{V1}/reset")
    assert response.status_code == 204
    assert response.content == b""
    assert rig.api.get("/v2/serverless").json()["endpoints"] == []
    assert rig.api.get("/v2/templates").json()["templates"] == []
    assert rig.state.store.endpoints == {}
    assert rig.state.scheduler.snapshot(rig.endpoint_id) == []
    # A fresh endpoint sees no leftover scripting.
    created = rig.api.post("/v2/serverless", json={**ENDPOINT_BODY, "name": "after-reset"})
    assert created.status_code == 201, created.text
    new_id = created.json()["id"]
    job = rig.api.post(f"/v2/{new_id}/run", json={"input": "echo"}).json()["id"]
    assert rig.api.get(f"/v2/{new_id}/status/{job}").json()["output"] == "echo"


# --- errors, auth, ports -------------------------------------------------------------


def test_unknown_ids_404(rig: Rig) -> None:
    ghost = f"{V1}/endpoints/nope"
    assert_problem(rig.control.put(f"{ghost}/default-behavior", json={}), 404, "Not Found")
    assert_problem(rig.control.post(f"{ghost}/behaviors", json=[{}]), 404, "Not Found")
    assert_problem(rig.control.get(f"{ghost}/jobs"), 404, "Not Found")
    assert_problem(
        rig.control.post(f"{V1}/jobs/{UNKNOWN_JOB}/retry-behavior", json={}), 404, "Not Found"
    )
    # A removed job is 404 too.
    job_id = rig.run()
    rig.control.post(f"{V1}/clock/advance", json={"ms": 30 * 60 * 1000})
    assert rig.api.get(f"/v2/{rig.endpoint_id}/status/{job_id}").status_code == 404
    assert_problem(
        rig.control.post(f"{V1}/jobs/{job_id}/retry-behavior", json={}), 404, "Not Found"
    )


def test_control_token_required_when_set(spec: Spec) -> None:
    rig = make_rig(spec, EmulatorConfig(clock="manual", control_token="secret"))
    calls = [
        ("GET", f"{V1}/clock", None),
        ("POST", f"{V1}/clock/advance", {"ms": 1}),
        ("GET", f"{V1}/endpoints/{rig.endpoint_id}/jobs", None),
        ("PUT", f"{V1}/endpoints/{rig.endpoint_id}/default-behavior", {}),
        ("POST", f"{V1}/reset", None),  # last: it removes the endpoint
    ]
    for method, url, body in calls:
        assert rig.control.request(method, url, json=body).status_code == 401
        wrong = rig.control.request(
            method, url, json=body, headers={"X-Emulator-Control-Token": "nope"}
        )
        assert wrong.status_code == 401
        right = rig.control.request(
            method, url, json=body, headers={"X-Emulator-Control-Token": "secret"}
        )
        assert right.status_code in (200, 204), (url, right.text)


def test_control_routes_not_on_api_port(rig: Rig) -> None:
    for method, path in (
        ("GET", f"{V1}/clock"),
        ("POST", f"{V1}/reset"),
        ("GET", f"{V1}/endpoints/{rig.endpoint_id}/jobs"),
    ):
        assert_problem(rig.api.request(method, path), 404, "Not Found")
    assert rig.api.get("/v2/serverless").json()["endpoints"] != []

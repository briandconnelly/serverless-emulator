"""Load-balanced worker registration and validation on the control API."""

import dataclasses
from collections.abc import Callable

import httpx
import pytest
from fastapi.testclient import TestClient

from serverless_emulator.app import EmulatorState, create_api_app, create_control_app
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.errors import ProblemError
from serverless_emulator.lb.workers import (
    default_health_url,
    validate_health_url,
    validate_origin,
)
from serverless_emulator.spec import Spec
from tests.jobs.test_routes import ENDPOINT_BODY, LB_ENDPOINT_BODY

AUTH = {"Authorization": "Bearer test"}
CONTROL_HEADER = "X-Emulator-Control-Token"
TOKEN = "secret"
V1 = "/_emulator/v1"


@dataclasses.dataclass
class Rig:
    state: EmulatorState
    api: TestClient
    control: TestClient
    endpoint_id: str

    def worker_url(self, worker_id: str = "worker-1", endpoint_id: str | None = None) -> str:
        endpoint = self.endpoint_id if endpoint_id is None else endpoint_id
        return f"{V1}/endpoints/{endpoint}/lb/workers/{worker_id}"


def make_rig(spec: Spec, *, token: str | None = TOKEN) -> Rig:
    config = EmulatorConfig(clock="manual", control_token=token)
    state = EmulatorState.create(config, spec)
    state.lb.client_factory = lambda: httpx.Client(
        transport=httpx.MockTransport(lambda request: httpx.Response(200))
    )
    api = TestClient(create_api_app(config, state), headers=AUTH)
    created = api.post("/v2/serverless", json=LB_ENDPOINT_BODY)
    assert created.status_code == 201, created.text
    headers = {CONTROL_HEADER: token} if token is not None else {}
    control = TestClient(create_control_app(config, state), headers=headers)
    return Rig(state, api, control, created.json()["id"])


@pytest.fixture
def rig(spec: Spec) -> Rig:
    return make_rig(spec)


def assert_problem(response: httpx.Response, status: int) -> dict:
    assert response.status_code == status, response.text
    assert response.headers["content-type"] == "application/problem+json"
    assert response.json()["status"] == status
    return response.json()


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("http://localhost:8000", "http://localhost:8000"),
        ("https://example.com:8443/", "https://example.com:8443"),
        ("http://worker", "http://worker"),
    ],
)
def test_validate_origin_accepts_and_normalizes(url: str, expected: str) -> None:
    assert validate_origin(url) == expected
    assert default_health_url(expected) == expected + "/ping"


@pytest.mark.parametrize(
    "url",
    [
        "http://worker/path",
        "http://user@worker",
        "http://user:pw@worker",
        "https://x.runpod.ai",
        "https://runpod.ai",
        "https://x.runpod.io",
        "https://deep.x.runpod.net",
        "ftp://worker",
        "http://worker?x=1",
        "http://worker#fragment",
        "http:///missing-host",
    ],
)
def test_validate_origin_rejects(url: str) -> None:
    with pytest.raises(ProblemError) as caught:
        validate_origin(url)
    assert caught.value.status == 422


# The host is checked as the HTTP client will send it: Unicode dots and case fold away.
@pytest.mark.parametrize(
    "host",
    [
        "api.runpod\u3002io",  # ideographic full stop
        "api.runpod\uff0eio",  # fullwidth full stop
        "api.runpod\uff61io",  # halfwidth ideographic full stop
        "API.RUNPOD.IO",
        "RunPod\u3002AI",
        "x.runpod.net\u3002",
    ],
)
@pytest.mark.parametrize("validate", [validate_origin, validate_health_url])
def test_runpod_hosts_are_rejected_after_normalization(
    host: str, validate: Callable[[str], str]
) -> None:
    with pytest.raises(ProblemError) as caught:
        validate(f"https://{host}")
    assert caught.value.status == 422
    assert "Runpod" in caught.value.detail


@pytest.mark.parametrize("host", ["xn--zz.example", "worker\u200b", "\uff41\uff50\uff49.example"])
@pytest.mark.parametrize("validate", [validate_origin, validate_health_url])
def test_hosts_that_fail_to_normalize_are_rejected(
    host: str, validate: Callable[[str], str]
) -> None:
    with pytest.raises(ProblemError) as caught:
        validate(f"https://{host}")
    assert caught.value.status == 422


def test_unicode_runpod_health_url_is_rejected_on_register(rig: Rig) -> None:
    response = rig.control.put(
        rig.worker_url(),
        json={"url": "http://worker", "healthUrl": "https://api.runpod\uff0eio/ping"},
    )
    assert_problem(response, 422)


# Whitespace that `urlsplit` strips (or keeps in the host) must not hide a Runpod host, and
# a percent-encoded host can never be valid.
@pytest.mark.parametrize(
    "url",
    [
        " https://api.runpod.io",
        "\thttps://api.runpod.io",
        "https://api.runpod.io ",
        "https://api%2Erunpod.io",
        "https://worker%2Eexample",
    ],
)
def test_whitespace_and_percent_hosts_are_rejected(url: str) -> None:
    for validate in (validate_origin, validate_health_url):
        with pytest.raises(ProblemError) as caught:
            validate(url)
        assert caught.value.status == 422


@pytest.mark.parametrize(
    "url", [" https://api.runpod.io", "\thttps://api.runpod.io", "https://api.runpod.io "]
)
def test_whitespace_runpod_url_is_rejected_on_register(rig: Rig, url: str) -> None:
    assert_problem(rig.control.put(rig.worker_url(), json={"url": url}), 422)
    response = rig.control.put(rig.worker_url(), json={"url": "http://worker", "healthUrl": url})
    assert_problem(response, 422)
    assert rig.state.lb.get(rig.endpoint_id, "worker-1") is None


def test_control_token_must_be_configured(spec: Spec) -> None:
    rig = make_rig(spec, token=None)
    body = assert_problem(rig.control.put(rig.worker_url(), json={"url": "http://worker"}), 403)
    assert "EMULATOR_CONTROL_TOKEN" in body["detail"]


def test_control_token_is_checked(rig: Rig) -> None:
    response = rig.control.put(
        rig.worker_url(), json={"url": "http://worker"}, headers={CONTROL_HEADER: "wrong"}
    )
    assert_problem(response, 401)
    response = rig.control.put(rig.worker_url(), json={"url": "http://worker"})
    assert response.status_code == 200, response.text


def test_put_then_get_listing(rig: Rig) -> None:
    response = rig.control.put(
        rig.worker_url(), json={"url": "http://worker/", "maxConcurrency": 2}
    )
    assert response.status_code == 200, response.text
    expected = {
        "workerId": "worker-1",
        "url": "http://worker",
        "healthUrl": "http://worker/ping",
        "health": "ready",
        "inFlight": 0,
        "maxConcurrency": 2,
    }
    assert response.json() == expected
    listed = rig.control.get(f"{V1}/endpoints/{rig.endpoint_id}/lb/workers")
    assert listed.status_code == 200, listed.text
    assert listed.json() == {"workers": [expected]}


def test_re_put_bumps_generation_and_keeps_order_and_resets_in_flight(rig: Rig) -> None:
    first = rig.control.put(rig.worker_url(), json={"url": "http://old"})
    assert first.status_code == 200, first.text
    old = rig.state.lb.get(rig.endpoint_id, "worker-1")
    assert old is not None
    with rig.state.scheduler.lock:
        rig.state.lb.workers[rig.endpoint_id]["worker-1"].in_flight = 3
    rig.state.lb.client_factory = lambda: httpx.Client(
        transport=httpx.MockTransport(lambda request: httpx.Response(503))
    )
    second = rig.control.put(rig.worker_url(), json={"url": "http://new"})
    assert second.status_code == 200, second.text
    current = rig.state.lb.get(rig.endpoint_id, "worker-1")
    assert current is not None
    assert current.generation == old.generation + 1 == 2
    assert current.order == old.order
    assert current.in_flight == 0
    assert current.ever_ready is False
    assert second.json()["url"] == "http://new"
    assert second.json()["inFlight"] == 0


def test_explicit_health_url_and_check(rig: Rig) -> None:
    response = rig.control.put(
        rig.worker_url(),
        json={"url": "http://worker", "healthUrl": "https://health.example/ready?full=1"},
    )
    assert response.status_code == 200, response.text
    assert response.json()["healthUrl"] == "https://health.example/ready?full=1"
    checked = rig.control.post(rig.worker_url() + "/check")
    assert checked.status_code == 200, checked.text
    assert checked.json()["health"] == "ready"


def test_qb_endpoint_is_409_on_every_worker_route(rig: Rig) -> None:
    created = rig.api.post("/v2/serverless", json={**ENDPOINT_BODY, "name": "queue-for-lb"})
    assert created.status_code == 201, created.text
    endpoint_id = created.json()["id"]
    calls: list[Callable[[], httpx.Response]] = [
        lambda: rig.control.get(f"{V1}/endpoints/{endpoint_id}/lb/workers"),
        lambda: rig.control.put(
            rig.worker_url(endpoint_id=endpoint_id), json={"url": "http://worker"}
        ),
        lambda: rig.control.post(rig.worker_url(endpoint_id=endpoint_id) + "/check"),
        lambda: rig.control.delete(rig.worker_url(endpoint_id=endpoint_id)),
    ]
    for call in calls:
        assert_problem(call(), 409)


def test_unknown_endpoint_is_404(rig: Rig) -> None:
    response = rig.control.put(rig.worker_url(endpoint_id="missing"), json={"url": "http://worker"})
    assert_problem(response, 404)


def test_delete_then_unknown_worker_is_404(rig: Rig) -> None:
    assert rig.control.put(rig.worker_url(), json={"url": "http://worker"}).status_code == 200
    deleted = rig.control.delete(rig.worker_url())
    assert deleted.status_code == 204
    assert deleted.content == b""
    assert_problem(rig.control.delete(rig.worker_url()), 404)
    assert_problem(rig.control.post(rig.worker_url() + "/check"), 404)


@pytest.mark.parametrize("worker_id", ["bad id", "bad$id", "x" * 65])
def test_bad_worker_id_is_422(rig: Rig, worker_id: str) -> None:
    assert_problem(rig.control.delete(rig.worker_url(worker_id)), 422)


@pytest.mark.parametrize("value", [True, 0, -1, 1.5, "2"])
def test_max_concurrency_is_a_strict_positive_int(rig: Rig, value: object) -> None:
    response = rig.control.put(
        rig.worker_url(), json={"url": "http://worker", "maxConcurrency": value}
    )
    assert_problem(response, 422)


def test_registration_rejects_extra_body_keys(rig: Rig) -> None:
    response = rig.control.put(rig.worker_url(), json={"url": "http://worker", "unexpected": True})
    assert_problem(response, 422)

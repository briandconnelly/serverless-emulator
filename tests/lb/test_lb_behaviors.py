"""Validation and control routes for load-balanced scripted behaviors."""

import httpx
import pytest
from pydantic import ValidationError

from serverless_emulator.lb.behaviors import LbBehavior
from serverless_emulator.spec import Spec
from tests.jobs.test_routes import ENDPOINT_BODY
from tests.lb.test_workers import Rig, assert_problem, make_rig

V1 = "/_emulator/v1"


@pytest.fixture
def rig(spec: Spec) -> Rig:
    return make_rig(spec)


def behavior_url(rig: Rig, endpoint_id: str | None = None) -> str:
    endpoint = rig.endpoint_id if endpoint_id is None else endpoint_id
    return f"{V1}/endpoints/{endpoint}/lb/default-behavior"


def queue_url(rig: Rig, endpoint_id: str | None = None) -> str:
    endpoint = rig.endpoint_id if endpoint_id is None else endpoint_id
    return f"{V1}/endpoints/{endpoint}/lb/behaviors"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("delayMs", 1),
        ("status", 201),
        ("headers", {"x-test": "yes"}),
        ("body", {"ok": True}),
        ("workerId", "other"),
    ],
)
def test_external_behavior_rejects_scripted_fields(rig: Rig, field: str, value: object) -> None:
    with pytest.raises(ValidationError):
        LbBehavior.model_validate({"worker": "external", field: value})
    response = rig.control.put(behavior_url(rig), json={"worker": "external", field: value})
    assert_problem(response, 422)


@pytest.mark.parametrize("status", [99, 100, 101, 199, 600, True, 200.0])
def test_status_range_and_type(rig: Rig, status: object) -> None:
    assert_problem(rig.control.put(behavior_url(rig), json={"status": status}), 422)


@pytest.mark.parametrize("status", [200, 599])
def test_status_bounds_are_accepted(rig: Rig, status: int) -> None:
    response = rig.control.put(behavior_url(rig), json={"status": status})
    assert response.status_code == 200, response.text
    assert response.json()["status"] == status


def test_extra_fields_are_422(rig: Rig) -> None:
    assert_problem(rig.control.put(behavior_url(rig), json={"extra": 1}), 422)
    assert_problem(rig.control.post(queue_url(rig), json=[{"extra": 1}]), 422)


def test_put_delete_default_and_queue_behaviors(rig: Rig) -> None:
    behavior = {
        "delayMs": 10,
        "status": 201,
        "headers": {"content-type": "application/json"},
        "body": {"ok": True},
        "workerId": "script-1",
    }
    response = rig.control.put(behavior_url(rig), json=behavior)
    assert response.status_code == 200, response.text
    assert response.json() == {"worker": "scripted", **behavior}
    # The returned external behavior is valid to submit again.
    external = rig.control.put(behavior_url(rig), json={"worker": "external"})
    assert external.status_code == 200, external.text
    assert rig.control.put(behavior_url(rig), json=external.json()).json() == external.json()

    queued = rig.control.post(queue_url(rig), json=[{}, {"status": 204}])
    assert queued.status_code == 200, queued.text
    assert queued.json() == {"queued": 2}
    for body in ([], {}, [1]):
        assert_problem(rig.control.post(queue_url(rig), json=body), 422)

    deleted = rig.control.delete(behavior_url(rig))
    assert deleted.status_code == 204
    assert deleted.content == b""
    # Deleting an absent default is idempotent.
    assert rig.control.delete(behavior_url(rig)).status_code == 204


def test_behavior_endpoint_checks(rig: Rig) -> None:
    for response in (
        rig.control.put(behavior_url(rig, "missing"), json={}),
        rig.control.delete(behavior_url(rig, "missing")),
        rig.control.post(queue_url(rig, "missing"), json=[{}]),
    ):
        assert_problem(response, 404)
        assert response.json()["detail"] == "Endpoint not found."

    created = rig.api.post("/v2/serverless", json={**ENDPOINT_BODY, "name": "queue"})
    assert created.status_code == 201, created.text
    endpoint_id = created.json()["id"]
    for response in (
        rig.control.put(behavior_url(rig, endpoint_id), json={}),
        rig.control.delete(behavior_url(rig, endpoint_id)),
        rig.control.post(queue_url(rig, endpoint_id), json=[{}]),
    ):
        assert_problem(response, 409)


def test_clock_has_pending_lb(rig: Rig) -> None:
    response: httpx.Response = rig.control.get(f"{V1}/clock")
    assert response.status_code == 200, response.text
    assert response.json()["pendingLb"] == 0

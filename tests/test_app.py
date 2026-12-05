from fastapi.testclient import TestClient

from serverless_emulator.app import EmulatorState
from serverless_emulator.clock import ManualClock, RealClock
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.jobs.behaviors import ScriptedBehaviors
from serverless_emulator.spec import Spec


def test_state_defaults_build_a_manual_scheduler() -> None:
    state = EmulatorState()
    assert isinstance(state.clock, ManualClock)
    assert isinstance(state.behaviors, ScriptedBehaviors)
    assert state.scheduler.is_manual


def test_state_create_uses_config_clock_and_behaviors(spec: Spec) -> None:
    behaviors = ScriptedBehaviors()
    real = EmulatorState.create(EmulatorConfig(), spec, behaviors=behaviors)
    assert real.spec is spec
    assert isinstance(real.clock, RealClock)
    assert real.behaviors is behaviors
    assert not real.scheduler.is_manual
    manual = EmulatorState.create(EmulatorConfig(clock="manual"), None)
    assert manual.scheduler.is_manual
    assert isinstance(manual.behaviors, ScriptedBehaviors)


def test_control_health(control_client: TestClient) -> None:
    response = control_client.get("/_emulator/v1/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_api_unknown_route_is_problem_json(api_client: TestClient) -> None:
    response = api_client.get("/nope")
    assert response.status_code == 404
    assert response.headers["content-type"].startswith("application/problem+json")
    body = response.json()
    assert body["title"] == "Not Found"
    assert body["status"] == 404

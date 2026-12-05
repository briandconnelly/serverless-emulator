import pytest
from fastapi.testclient import TestClient

from serverless_emulator.app import EmulatorState, create_api_app, create_control_app
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.spec import Spec, load_spec


@pytest.fixture
def config() -> EmulatorConfig:
    return EmulatorConfig()


@pytest.fixture(scope="session")
def spec() -> Spec:
    return load_spec()


@pytest.fixture
def state(spec: Spec) -> EmulatorState:
    return EmulatorState(spec=spec)


@pytest.fixture
def api_client(config: EmulatorConfig, state: EmulatorState) -> TestClient:
    return TestClient(create_api_app(config, state))


@pytest.fixture
def control_client(config: EmulatorConfig, state: EmulatorState) -> TestClient:
    return TestClient(create_control_app(config, state))

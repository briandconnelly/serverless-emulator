import pytest
from fastapi.testclient import TestClient

from serverless_emulator.app import EmulatorState, create_api_app, create_control_app
from serverless_emulator.config import EmulatorConfig


@pytest.fixture
def config() -> EmulatorConfig:
    return EmulatorConfig()


@pytest.fixture
def state() -> EmulatorState:
    return EmulatorState()


@pytest.fixture
def api_client(config: EmulatorConfig, state: EmulatorState) -> TestClient:
    return TestClient(create_api_app(config, state))


@pytest.fixture
def control_client(config: EmulatorConfig, state: EmulatorState) -> TestClient:
    return TestClient(create_control_app(config, state))

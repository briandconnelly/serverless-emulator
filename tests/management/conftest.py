import pytest
from fastapi.testclient import TestClient

from serverless_emulator.app import EmulatorState, create_api_app
from serverless_emulator.config import EmulatorConfig


@pytest.fixture
def client(config: EmulatorConfig, state: EmulatorState) -> TestClient:
    return TestClient(create_api_app(config, state), headers={"Authorization": "Bearer test"})

"""The example load-balanced worker's own routes, served in-process (no Docker)."""

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pytest
from starlette.testclient import TestClient

APP_PATH = Path(__file__).parent / "lb_worker" / "app.py"


def load_app(monkeypatch: pytest.MonkeyPatch, **env: str) -> ModuleType:
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    spec = importlib.util.spec_from_file_location("lb_worker_app", APP_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, "lb_worker_app", module)
    spec.loader.exec_module(module)
    return module


def test_ping_initializing_then_ready(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_app(monkeypatch, INIT_SECONDS="5")
    client = TestClient(module.app)
    started = module.STARTED_AT
    monkeypatch.setattr(module, "now", lambda: started + 4.9)
    assert client.get("/ping").status_code == 204
    monkeypatch.setattr(module, "now", lambda: started + 5.0)
    assert client.get("/ping").status_code == 200


def test_ping_ready_at_once_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("INIT_SECONDS", raising=False)
    module = load_app(monkeypatch)
    assert TestClient(module.app).get("/ping").status_code == 200


def test_sleep_reports_the_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    module = load_app(monkeypatch, RUNPOD_POD_ID="w-1")
    response = TestClient(module.app).get("/sleep", params={"s": "0"})
    assert response.status_code == 200
    assert response.json() == {"worker": "w-1"}

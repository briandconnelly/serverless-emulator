"""Worker configuration tests that run without Docker."""

from uuid import UUID

import pytest
from testcontainers_runpod_serverless import RunpodServerlessEmulator


@pytest.mark.parametrize(
    ("api_origin", "expected_origin"),
    [
        (None, "http://127.0.0.1:18000"),
        ("http://host.docker.internal:12345", "http://host.docker.internal:12345"),
        ("http://host.docker.internal:12345/", "http://host.docker.internal:12345"),
    ],
)
def test_worker_env(
    monkeypatch: pytest.MonkeyPatch, api_origin: str | None, expected_origin: str
) -> None:
    # Testcontainers connects to Docker during construction, even before start().
    monkeypatch.setattr("testcontainers.core.container.DockerClient", lambda **kwargs: None)
    emulator = RunpodServerlessEmulator(api_key="worker-test-key")
    ports = {8000: 18000, 8001: 18001}
    monkeypatch.setattr(emulator, "get_container_host_ip", lambda: "127.0.0.1")
    monkeypatch.setattr(emulator, "get_exposed_port", ports.__getitem__)

    env = emulator.worker_env("test-endpoint", api_origin)

    worker_id = env.pop("RUNPOD_POD_ID")
    assert UUID(worker_id).version == 4
    assert worker_id != emulator.worker_env("test-endpoint", api_origin)["RUNPOD_POD_ID"]
    base = f"{expected_origin}/_worker/v1/test-endpoint"
    assert env == {
        "RUNPOD_WEBHOOK_GET_JOB": f"{base}/job-take/$ID?w=1",
        "RUNPOD_WEBHOOK_POST_OUTPUT": f"{base}/job-done/$RUNPOD_POD_ID/$ID?w=1",
        "RUNPOD_WEBHOOK_POST_STREAM": f"{base}/job-stream/$RUNPOD_POD_ID/$ID?w=1",
        "RUNPOD_AI_API_KEY": "worker-test-key",
        "RUNPOD_ENDPOINT_ID": "test-endpoint",
        "RUNPOD_WEBHOOK_PING": "",
    }

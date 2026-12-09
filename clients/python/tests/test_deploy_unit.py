"""`deploy_endpoint` helpers and rollback, without Docker."""

import copy
from typing import Any, cast

import pytest
from docker.errors import NotFound
from testcontainers_runpod_serverless import deploy
from testcontainers_runpod_serverless.container import RunpodServerlessEmulator
from testcontainers_runpod_serverless.control import EmulatorControlError
from testcontainers_runpod_serverless.deploy import (
    LABEL_ENDPOINT,
    LABEL_WORKER,
    cleanup,
    gpu_kwargs,
    launch_settings,
    lb_urls,
    lb_worker_env,
    queue_worker_env,
    worker_ids,
)

RESOURCE = {
    "id": "ep1",
    "type": "QUEUE",
    "image": "example/worker:1",
    "env": {"FOO": "1"},
    "entrypoint": ["python"],
    "cmd": ["handler.py"],
    "workers": {"min": 0, "max": 3},
}


def test_worker_ids_include_endpoint_id() -> None:
    assert worker_ids("abc", 3) == ["abc-w0", "abc-w1", "abc-w2"]
    assert worker_ids("abc", 0) == []


def test_launch_settings_from_resource() -> None:
    settings = launch_settings(RESOURCE)
    assert settings.image == "example/worker:1"
    assert settings.env == {"FOO": "1"}
    assert settings.entrypoint == ["python"]
    assert settings.command == ["handler.py"]
    assert settings.workers == 3
    assert settings.type == "QUEUE"
    bare = launch_settings({**RESOURCE, "env": {}, "entrypoint": None, "cmd": None})
    assert (bare.env, bare.entrypoint, bare.command) == ({}, None, None)
    with pytest.raises(ValueError, match="no image"):
        launch_settings({key: value for key, value in RESOURCE.items() if key != "image"})


def test_queue_env_platform_values_win() -> None:
    endpoint_env = {"RUNPOD_POD_ID": "x", "RUNPOD_WEBHOOK_GET_JOB": "y", "FOO": "1"}
    env = queue_worker_env(endpoint_env, "ep1-w0", "ep1", "http://emu:8000", "key")
    assert env["RUNPOD_POD_ID"] == "ep1-w0"
    assert "/_worker/v1/ep1/job-take/" in env["RUNPOD_WEBHOOK_GET_JOB"]
    assert env["RUNPOD_WEBHOOK_GET_JOB"].startswith("http://emu:8000/")
    assert env["RUNPOD_AI_API_KEY"] == "key"
    assert env["FOO"] == "1"


def test_lb_env_and_urls() -> None:
    env = lb_worker_env({"RUNPOD_POD_ID": "x"}, "ep1-w0", "ep1")
    assert env["PORT"] == env["PORT_HEALTH"] == "80"
    assert env["RUNPOD_POD_ID"] == "ep1-w0"
    assert env["RUNPOD_ENDPOINT_ID"] == "ep1"
    assert lb_urls("ep1-w0", env) == ("http://ep1-w0:80", None)

    split = lb_worker_env({"PORT": "8000", "PORT_HEALTH": "8001"}, "ep1-w0", "ep1")
    assert lb_urls("ep1-w0", split) == ("http://ep1-w0:8000", "http://ep1-w0:8001/ping")

    # The ports default independently. Runpod polls /ping whatever HEALTH_CHECK_PATH says.
    only_port = lb_worker_env({"PORT": "8000", "HEALTH_CHECK_PATH": "health"}, "w", "ep1")
    assert lb_urls("w", only_port) == ("http://w:8000", "http://w:80/ping")
    custom = lb_worker_env({"HEALTH_CHECK_PATH": "/healthz"}, "w", "ep1")
    assert lb_urls("w", custom) == ("http://w:80", None)


def test_gpu_kwargs_with_and_without_nvidia() -> None:
    kwargs = gpu_kwargs({"Runtimes": {"nvidia": {}, "runc": {}}})
    [request] = kwargs["device_requests"]
    assert request["Count"] == -1
    assert request["Capabilities"] == [["gpu"]]
    with pytest.raises(RuntimeError, match="nvidia"):
        gpu_kwargs({"Runtimes": {"runc": {}}})


def test_cleanup_runs_every_step_and_keeps_original() -> None:
    ran: list[str] = []

    def first() -> None:
        ran.append("a")
        raise NotFound("gone")

    def second() -> None:
        ran.append("b")
        raise RuntimeError("b")

    original = ValueError("original")
    cleanup([first, second, lambda: ran.append("c")], original)
    assert ran == ["a", "b", "c"]
    assert str(original) == "original"
    notes = getattr(original, "__notes__", [])
    assert len(notes) == 1
    assert "b" in notes[0]


# --- deploy and rollback, with fakes ---------------------------------------------------


class FakeControl:
    def __init__(self, workers_error: Exception | None = None) -> None:
        self.calls: list[tuple] = []
        self.workers_error = workers_error

    def workers(self, endpoint_id: str, timeout: float | None = None) -> list[dict]:
        self.calls.append(("workers", endpoint_id))
        if self.workers_error is not None:
            raise self.workers_error
        return []

    def set_default_behavior(self, endpoint_id: str, behavior: dict) -> None:
        self.calls.append(("default", endpoint_id, behavior))

    def check_lb_worker(self, endpoint_id: str, worker_id: str, timeout: float) -> dict:
        self.calls.append(("check", worker_id))
        return {"health": "initializing"}

    def register_lb_worker(self, endpoint_id: str, url: str, **kwargs: Any) -> str:
        self.calls.append(("register", endpoint_id, url, kwargs))
        return kwargs["worker_id"]


class FakeContainer:
    def __init__(self, image: str, fail_start: bool) -> None:
        self.image = image
        self.fail_start = fail_start
        self.env: dict[str, str] = {}
        self.kwargs: dict[str, Any] = {}
        self.stopped = False

    def with_network(self, network: object) -> "FakeContainer":
        return self

    def with_network_aliases(self, *aliases: str) -> "FakeContainer":
        self.aliases = aliases
        return self

    def with_env(self, key: str, value: str) -> "FakeContainer":
        self.env[key] = value
        return self

    def with_kwargs(self, **kwargs: Any) -> "FakeContainer":
        self.kwargs.update(kwargs)
        return self

    def with_command(self, command: list[str]) -> "FakeContainer":
        return self

    def with_volume_mapping(self, host: str, path: str, mode: str) -> "FakeContainer":
        return self

    def start(self) -> "FakeContainer":
        if self.fail_start:
            raise RuntimeError("start failed")
        return self

    def stop(self) -> None:
        self.stopped = True


class FakeDocker:
    """Answers the by-label sweep with `listed` containers (one by default); records each
    removal, and fails the ones named in `failing`."""

    def __init__(self, listed: int = 1, failing: frozenset[int] = frozenset()) -> None:
        self.removed: list[str] = []
        outer = self

        class Listed:
            def __init__(self, label: str, index: int) -> None:
                self.label = label
                self.index = index

            def remove(self, force: bool) -> None:
                if self.index in failing:
                    raise RuntimeError(f"remove {self.index} failed")
                outer.removed.append(self.label)

        class Containers:
            def list(self, all: bool, filters: dict) -> list[Listed]:
                return [Listed(filters["label"], index) for index in range(listed)]

        self.client = type("Client", (), {"containers": Containers()})()


class FakeEmulator:
    api_key = "key"
    management_url = "http://emu.invalid"
    jobs_url = "http://emu.invalid/v2"
    internal_api_origin = "http://serverless-emulator:8000"
    network = object()
    docker_client_kw = None

    def __init__(self, control: FakeControl) -> None:
        self.control = control
        self.docker = FakeDocker()
        self._deployments: list = []

    def get_docker_client(self) -> FakeDocker:
        return self.docker

    def lb_url(self, endpoint_id: str) -> str:
        return f"{self.management_url}/_lb/v1/{endpoint_id}"

    def _forget(self, deployment: object) -> None:
        if deployment in self._deployments:
            self._deployments.remove(deployment)


@pytest.fixture
def fakes(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    state: dict[str, Any] = {"built": [], "deleted": [], "fail_at": None, "resource": RESOURCE}

    def new_container(image: str, docker_client_kw: object) -> FakeContainer:
        container = FakeContainer(image, fail_start=len(state["built"]) == state["fail_at"])
        state["built"].append(container)
        return container

    monkeypatch.setattr(deploy, "_new_container", new_container)

    def create(emulator: object, body: object) -> dict:
        state["created"] += 1
        return copy.deepcopy(state["resource"])

    state["created"] = 0
    monkeypatch.setattr(deploy, "create_endpoint", create)
    monkeypatch.setattr(
        deploy,
        "delete_endpoint",
        lambda emulator, endpoint_id: state["deleted"].append(endpoint_id),
    )
    return state


def run_deploy(emulator: FakeEmulator, **kwargs: Any) -> deploy.Deployment:
    return RunpodServerlessEmulator.deploy_endpoint(cast(Any, emulator), {"name": "x"}, **kwargs)


@pytest.mark.parametrize("endpoint_type", ["QUEUE", "LOAD_BALANCER"])
def test_failed_second_container_rolls_back(fakes: dict[str, Any], endpoint_type: str) -> None:
    fakes["resource"] = {**RESOURCE, "type": endpoint_type}
    fakes["fail_at"] = 1
    control = FakeControl()
    emulator = FakeEmulator(control)
    with pytest.raises(RuntimeError, match="start failed"):
        run_deploy(emulator, wait=False)
    first, second = fakes["built"]
    assert first.stopped
    assert second.stopped  # tracked before its start() failed
    assert first.kwargs["labels"] == {LABEL_ENDPOINT: "ep1", LABEL_WORKER: "ep1-w0"}
    assert emulator.docker.removed == [f"{LABEL_ENDPOINT}=ep1"]
    assert fakes["deleted"] == ["ep1"]
    assert emulator._deployments == []
    if endpoint_type == "LOAD_BALANCER":
        registered = [call[3]["worker_id"] for call in control.calls if call[0] == "register"]
        assert registered == ["ep1-w0", "ep1-w1", "ep1-w2"]
    else:
        assert ("default", "ep1", {"worker": "external"}) in control.calls


def test_old_emulator_image_fails_before_containers(fakes: dict[str, Any]) -> None:
    route_missing = EmulatorControlError(404, {"title": "Not Found", "detail": "Not Found"})
    emulator = FakeEmulator(FakeControl(workers_error=route_missing))
    with pytest.raises(RuntimeError, match="SERVERLESS_EMULATOR_IMAGE"):
        run_deploy(emulator, wait=False)
    assert fakes["built"] == []
    assert fakes["deleted"] == ["ep1"]


def test_unknown_endpoint_404_is_not_mistaken_for_an_old_image(fakes: dict[str, Any]) -> None:
    gone = EmulatorControlError(404, {"title": "Not Found", "detail": "Endpoint not found."})
    emulator = FakeEmulator(FakeControl(workers_error=gone))
    with pytest.raises(EmulatorControlError):
        run_deploy(emulator, wait=False)
    assert fakes["built"] == []


def test_resource_without_image_deletes_endpoint(fakes: dict[str, Any]) -> None:
    fakes["resource"] = {key: value for key, value in RESOURCE.items() if key != "image"}
    with pytest.raises(ValueError, match="no image"):
        run_deploy(FakeEmulator(FakeControl()), wait=False)
    assert fakes["deleted"] == ["ep1"]
    assert fakes["built"] == []


def test_queue_deploy_wires_workers_and_deletes_once(fakes: dict[str, Any]) -> None:
    emulator = FakeEmulator(FakeControl())
    deployment = run_deploy(emulator, wait=False)
    assert deployment.worker_ids == ["ep1-w0", "ep1-w1", "ep1-w2"]
    assert deployment.url == "http://emu.invalid/v2/ep1"
    env = fakes["built"][2].env
    assert env["RUNPOD_POD_ID"] == "ep1-w2"
    assert env["RUNPOD_WEBHOOK_GET_JOB"].startswith("http://serverless-emulator:8000/")
    assert fakes["built"][0].kwargs["entrypoint"] == ["python"]
    assert emulator._deployments == [deployment]
    deployment.delete()
    deployment.delete()
    assert fakes["deleted"] == ["ep1"]
    assert emulator._deployments == []


def test_wait_ready_with_no_workers_returns_at_once(fakes: dict[str, Any]) -> None:
    fakes["resource"] = {**RESOURCE, "workers": {"max": 0}}
    deployment = run_deploy(FakeEmulator(FakeControl()), wait=True, ready_timeout=0)
    assert deployment.worker_ids == []
    deployment.wait_ready(timeout=0)


def test_endpoint_id_survives_caller_edits(fakes: dict[str, Any]) -> None:
    deployment = run_deploy(FakeEmulator(FakeControl()), wait=False)
    deployment.endpoint["id"] = "other"
    deployment.endpoint["workers"]["max"] = 5
    assert deployment.id == "ep1"
    assert deployment.endpoint["workers"]["max"] == 3
    deployment.delete()
    assert fakes["deleted"] == ["ep1"]


def test_repeated_volume_source_rejected_before_create(fakes: dict[str, Any]) -> None:
    volumes = [("models", "/models", "rw"), ("models", "/cache", "rw")]
    with pytest.raises(ValueError, match="models"):
        run_deploy(FakeEmulator(FakeControl()), volumes=volumes)
    assert fakes["created"] == 0
    assert fakes["built"] == []


def test_old_image_lb_create_gets_the_hint(monkeypatch: pytest.MonkeyPatch) -> None:
    import httpx

    unsupported = {"title": "Not Implemented", "status": 501, "code": "emulator_unsupported"}
    monkeypatch.setattr(
        httpx, "post", lambda *args, **kwargs: httpx.Response(501, json=unsupported)
    )
    emulator = cast(Any, FakeEmulator(FakeControl()))
    with pytest.raises(RuntimeError, match="SERVERLESS_EMULATOR_IMAGE"):
        deploy.create_endpoint(emulator, {**RESOURCE, "type": "LOAD_BALANCER"})
    with pytest.raises(deploy.ManagementError):
        deploy.create_endpoint(emulator, RESOURCE)
    # Any other 501 (a gateway's, say) is not an old image.
    monkeypatch.setattr(httpx, "post", lambda *args, **kwargs: httpx.Response(501, text="no"))
    with pytest.raises(deploy.ManagementError):
        deploy.create_endpoint(emulator, {**RESOURCE, "type": "LOAD_BALANCER"})


def test_lb_wait_ready_checks_nothing_after_the_deadline(fakes: dict[str, Any]) -> None:
    fakes["resource"] = {**RESOURCE, "type": "LOAD_BALANCER"}
    control = FakeControl()
    deployment = run_deploy(FakeEmulator(control), wait=False)
    with pytest.raises(TimeoutError, match="ep1-w0, ep1-w1, ep1-w2"):
        deployment.wait_ready(timeout=0)
    assert [call for call in control.calls if call[0] == "check"] == []


def test_emulator_removal_settles_a_failed_endpoint_delete(
    fakes: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    emulator = FakeEmulator(FakeControl())
    deployment = run_deploy(emulator, wait=False)

    def timed_out(emulator: object, endpoint_id: str) -> None:
        raise TimeoutError("DELETE timed out")

    monkeypatch.setattr(deploy, "delete_endpoint", timed_out)
    deployment.delete()
    assert emulator._deployments == [deployment]  # kept, so the delete can be retried
    deployment._emulator_removed()
    assert emulator._deployments == []


def test_queue_roster_timeout_waits_for_the_deadline(fakes: dict[str, Any]) -> None:
    import httpx

    control = FakeControl(workers_error=httpx.ReadTimeout("stalled"))
    emulator = FakeEmulator(control)
    control.workers_error = None
    deployment = run_deploy(emulator, wait=False)
    control.workers_error = httpx.ReadTimeout("stalled")
    with pytest.raises(TimeoutError, match="ep1-w0, ep1-w1, ep1-w2"):
        deployment.wait_ready(timeout=0.3)
    assert len([call for call in control.calls if call[0] == "workers"]) > 2  # retried


def test_sweep_attempts_every_removal_and_stays_retryable(fakes: dict[str, Any]) -> None:
    emulator = FakeEmulator(FakeControl())
    deployment = run_deploy(emulator, wait=False)
    emulator.docker = FakeDocker(listed=3, failing=frozenset({0}))
    deployment.delete()
    assert len(emulator.docker.removed) == 2  # the two after the failure
    assert emulator._deployments == [deployment]  # the sweep is still pending
    emulator.docker = FakeDocker(listed=1)
    deployment.delete()
    assert emulator.docker.removed == [f"{LABEL_ENDPOINT}=ep1"]
    assert emulator._deployments == []

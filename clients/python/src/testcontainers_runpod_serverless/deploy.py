"""Deploy an endpoint on the emulator with a fleet of real worker containers.

`RunpodServerlessEmulator.deploy_endpoint` is the entry point. The fleet's image, env and
command come from the created endpoint resource, as on Runpod; this module turns that
resource into containers on the emulator's network and wires them to it.
"""

import copy
import logging
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, cast

import httpx
from docker.errors import NotFound
from docker.types import DeviceRequest
from testcontainers.core.container import DockerContainer

from testcontainers_runpod_serverless.container import worker_env
from testcontainers_runpod_serverless.control import EmulatorControlError

if TYPE_CHECKING:
    from testcontainers_runpod_serverless.container import RunpodServerlessEmulator

logger = logging.getLogger(__name__)

LABEL_ENDPOINT = "serverless-emulator.endpoint"
LABEL_WORKER = "serverless-emulator.worker"
DEFAULT_LB_PORT = "80"
LOG_TAIL_LINES = 50
POLL_S = 0.2

EndpointType = Literal["QUEUE", "LOAD_BALANCER"]

OLD_IMAGE_HINT = (
    "This emulator image is too old for deploy_endpoint. Build the image from this "
    "repository (`docker build -t serverless-emulator:dev .`) and pass it as `image=` or "
    "set SERVERLESS_EMULATOR_IMAGE."
)


class ManagementError(Exception):
    """The management API answered a deploy call with a non-2xx status."""

    def __init__(self, status: int, body: str) -> None:
        super().__init__(f"management API returned {status}: {body}")
        self.status = status
        self.body = body


@dataclass(frozen=True)
class LaunchSettings:
    """What a fleet launches, read from the created endpoint resource."""

    image: str
    env: dict[str, str]
    command: list[str] | None
    entrypoint: list[str] | None
    workers: int
    type: EndpointType


def worker_ids(endpoint_id: str, count: int) -> list[str]:
    """Fleet worker ids. One id names a worker everywhere: its network alias,
    `RUNPOD_POD_ID`, its LB registration, its label and error messages."""
    return [f"{endpoint_id}-w{index}" for index in range(count)]


def launch_settings(resource: Mapping[str, Any]) -> LaunchSettings:
    image = resource.get("image")
    if not image:
        raise ValueError(f"Endpoint {resource.get('id')} has no image to launch")
    return LaunchSettings(
        image=image,
        env=dict(resource.get("env") or {}),
        command=resource.get("cmd") or None,
        entrypoint=resource.get("entrypoint") or None,
        workers=int(resource["workers"]["max"]),
        type=resource["type"],
    )


def queue_worker_env(
    endpoint_env: Mapping[str, str],
    worker_id: str,
    endpoint_id: str,
    api_origin: str,
    api_key: str,
) -> dict[str, str]:
    """The endpoint's env, then the SDK worker variables, which win."""
    platform = worker_env(api_origin, endpoint_id, api_key)
    platform["RUNPOD_POD_ID"] = worker_id
    return {**endpoint_env, **platform}


def lb_worker_env(
    endpoint_env: Mapping[str, str], worker_id: str, endpoint_id: str
) -> dict[str, str]:
    """The endpoint's env with the platform's ids; `PORT` and `PORT_HEALTH` keep the
    endpoint's values or each default to 80, as on Runpod."""
    env = {**endpoint_env, "RUNPOD_POD_ID": worker_id, "RUNPOD_ENDPOINT_ID": endpoint_id}
    env.setdefault("PORT", DEFAULT_LB_PORT)
    env.setdefault("PORT_HEALTH", DEFAULT_LB_PORT)
    return env


def lb_urls(worker_id: str, env: Mapping[str, str]) -> tuple[str, str | None]:
    """The worker URL, and the health URL when `PORT_HEALTH` differs from `PORT` (else
    `None`, leaving the emulator's default `<url>/ping`). Health is `/ping` whatever
    `HEALTH_CHECK_PATH` says, as probed on Runpod."""
    url = f"http://{worker_id}:{env['PORT']}"
    if env["PORT_HEALTH"] == env["PORT"]:
        return url, None
    return url, f"http://{worker_id}:{env['PORT_HEALTH']}/ping"


def gpu_kwargs(docker_info: Mapping[str, Any]) -> dict[str, Any]:
    """Container kwargs that request every GPU; needs Docker's nvidia runtime."""
    if "nvidia" not in (docker_info.get("Runtimes") or {}):
        raise RuntimeError(
            "gpu=True needs Docker's nvidia runtime (NVIDIA Container Toolkit), "
            "which this Docker host does not report."
        )
    return {"device_requests": [DeviceRequest(count=-1, capabilities=[["gpu"]])]}


def _is_gone(exc: BaseException) -> bool:
    if isinstance(exc, NotFound):
        return True
    if isinstance(exc, EmulatorControlError | ManagementError):
        return exc.status == 404
    return False


def cleanup(steps: Sequence[Callable[[], None]], original: BaseException | None) -> None:
    """Run every step. Ignore "already gone"; log any other error and attach it to
    `original` as a note. Never raises."""
    for step in steps:
        try:
            step()
        except Exception as exc:
            if _is_gone(exc):
                continue
            logger.warning("Deployment cleanup step failed: %r", exc)
            if original is not None:
                original.add_note(f"Cleanup also failed: {exc!r}")


def check_volumes(volumes: Sequence[tuple[str, str, str]]) -> None:
    """Testcontainers keys mounts by source, so a repeated source would silently drop all
    but its last target."""
    sources = [source for source, _, _ in volumes]
    repeated = sorted({source for source in sources if sources.count(source) > 1})
    if repeated:
        raise ValueError(f"Each volume source may be mounted once; repeated: {repeated}")


def _new_container(image: str, docker_client_kw: dict[str, Any] | None) -> DockerContainer:
    return DockerContainer(image, docker_client_kw=docker_client_kw)


class Deployment:
    """An endpoint on the emulator and the worker containers behind it.

    Use `RunpodServerlessEmulator.deploy_endpoint` to make one. As a context manager it
    deletes the endpoint and its workers on exit.
    """

    def __init__(
        self,
        emulator: "RunpodServerlessEmulator",
        endpoint: dict[str, Any],
        settings: LaunchSettings,
        ready_timeout: float,
    ) -> None:
        self._emulator = emulator
        self._id: str = endpoint["id"]
        self._endpoint = endpoint
        self._settings = settings
        self._ready_timeout = ready_timeout
        self._worker_ids = worker_ids(self._id, settings.workers)
        self._containers: dict[str, DockerContainer] = {}
        self._done: set[str] = set()
        self._deleted = False

    @property
    def id(self) -> str:
        return self._id

    @property
    def type(self) -> EndpointType:
        return self._settings.type

    @property
    def endpoint(self) -> dict[str, Any]:
        """The endpoint resource the create call returned (a copy)."""
        return copy.deepcopy(self._endpoint)

    @property
    def url(self) -> str:
        """The endpoint's base URL: `/run` and friends hang off it (queue-based), or it is
        the load-balanced `requestUrls.base`."""
        if self.type == "LOAD_BALANCER":
            return self._emulator.lb_url(self.id)
        return f"{self._emulator.jobs_url}/{self.id}"

    @property
    def worker_ids(self) -> list[str]:
        return list(self._worker_ids)

    def logs(self, worker_id: str) -> str:
        """The worker container's stdout and stderr, interleaved."""
        return self._logs(worker_id, tail="all")

    def _logs(self, worker_id: str, tail: int | Literal["all"]) -> str:
        container = self._containers[worker_id].get_wrapped_container()
        return container.logs(tail=tail).decode(errors="replace")

    def wait_ready(self, timeout: float | None = None) -> None:
        """Wait until every worker is ready: polling the queue (queue-based) or reporting
        `ready` to a health check (load-balanced; the checks also make it ready under the
        manual clock). Raises `TimeoutError` naming the workers that weren't, with the end
        of their logs."""
        budget = self._ready_timeout if timeout is None else timeout
        deadline = time.monotonic() + budget
        pending = list(self._worker_ids)
        while pending:
            if self.type == "LOAD_BALANCER":
                pending = [w for w in pending if not self._lb_ready(w, deadline)]
            else:
                pending = [w for w in pending if w not in self._queue_pollers(deadline)]
            remaining = deadline - time.monotonic()
            if pending and remaining <= 0:
                raise TimeoutError(self._not_ready_message(pending, budget))
            if pending:
                time.sleep(min(POLL_S, remaining))

    def _queue_pollers(self, deadline: float) -> set[str]:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return set()
        try:
            roster = self._emulator.control.workers(self.id, timeout=remaining)
        except httpx.TimeoutException:
            return set()  # the request used up the budget; the deadline check raises
        return {worker["workerId"] for worker in roster}

    def _lb_ready(self, worker_id: str, deadline: float) -> bool:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        try:
            worker = self._emulator.control.check_lb_worker(self.id, worker_id, timeout=remaining)
        except httpx.TimeoutException:
            return False
        return worker["health"] == "ready"

    def _not_ready_message(self, pending: Sequence[str], budget: float) -> str:
        lines = [
            f"Endpoint {self.id}: {len(pending)} worker(s) not ready after {budget:g} s: "
            + ", ".join(pending)
        ]
        for worker_id in pending:
            try:
                tail = self._logs(worker_id, tail=LOG_TAIL_LINES)
            except Exception as exc:
                tail = f"(logs unavailable: {exc!r})"
            lines.append(f"--- {worker_id} (last {LOG_TAIL_LINES} log lines) ---\n{tail}")
        return "\n".join(lines)

    def delete(self) -> None:
        """Delete the endpoint and remove its worker containers. Idempotent: a step that
        succeeded is not repeated, and one that failed is retried on the next call."""
        self._cleanup(None)

    def __enter__(self) -> "Deployment":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.delete()

    # Launch and teardown, called by `RunpodServerlessEmulator.deploy_endpoint`.

    def _launch(
        self,
        *,
        volumes: Sequence[tuple[str, str, str]],
        device_kwargs: Mapping[str, Any],
        wait: bool,
    ) -> None:
        try:
            self._prove_supported()
            if self.type == "QUEUE":
                self._emulator.control.set_default_behavior(self.id, {"worker": "external"})
            for worker_id in self._worker_ids:
                self._start_worker(worker_id, volumes, device_kwargs)
            if wait:
                self.wait_ready()
        except BaseException as exc:
            self._cleanup(exc)
            raise

    def _prove_supported(self) -> None:
        """Fail before any container starts if the emulator can't run this deployment.
        Load-balanced workers are registered here, before their containers start."""
        control = self._emulator.control
        if self.type == "LOAD_BALANCER":
            for worker_id in self._worker_ids:
                url, health_url = lb_urls(worker_id, self._worker_env(worker_id))
                control.register_lb_worker(self.id, url, worker_id=worker_id, health_url=health_url)
            return
        try:
            control.workers(self.id)
        except EmulatorControlError as exc:
            if exc.status == 404 and exc.problem.get("detail") != "Endpoint not found.":
                raise RuntimeError(OLD_IMAGE_HINT) from exc
            raise

    def _worker_env(self, worker_id: str) -> dict[str, str]:
        if self.type == "LOAD_BALANCER":
            return lb_worker_env(self._settings.env, worker_id, self.id)
        emulator = self._emulator
        return queue_worker_env(
            self._settings.env, worker_id, self.id, emulator.internal_api_origin, emulator.api_key
        )

    def _start_worker(
        self,
        worker_id: str,
        volumes: Sequence[tuple[str, str, str]],
        device_kwargs: Mapping[str, Any],
    ) -> None:
        container = _new_container(self._settings.image, self._emulator.docker_client_kw)
        # Tracked before start(), which can create the container and then fail.
        self._containers[worker_id] = container
        container.with_network(self._emulator.network).with_network_aliases(worker_id)
        for key, value in self._worker_env(worker_id).items():
            container.with_env(key, value)
        kwargs: dict[str, Any] = {
            "labels": {LABEL_ENDPOINT: self.id, LABEL_WORKER: worker_id},
            **device_kwargs,
        }
        if self._settings.entrypoint is not None:
            kwargs["entrypoint"] = self._settings.entrypoint
        container.with_kwargs(**kwargs)
        if self._settings.command is not None:
            container.with_command(self._settings.command)
        for host, path, mode in volumes:
            container.with_volume_mapping(host, path, mode)
        container.start()

    def _cleanup(self, original: BaseException | None) -> None:
        steps: list[tuple[str, Callable[[], None]]] = [
            (f"stop:{worker_id}", container.stop)
            for worker_id, container in self._containers.items()
        ]
        steps.append(("sweep", self._remove_labelled))
        steps.append(("endpoint", self._delete_endpoint))
        cleanup(
            [self._once(name, step) for name, step in steps if name not in self._done], original
        )
        if self._done >= {name for name, _ in steps}:
            self._emulator._forget(self)

    def _emulator_removed(self) -> None:
        """The emulator container is gone, and its endpoints with it: stop retrying the
        endpoint delete. Docker cleanup steps still pending stay pending."""
        self._done.add("endpoint")
        if all(f"stop:{w}" in self._done for w in self._containers) and "sweep" in self._done:
            self._emulator._forget(self)

    def _once(self, name: str, step: Callable[[], None]) -> Callable[[], None]:
        def run() -> None:
            try:
                step()
            except Exception as exc:
                if not _is_gone(exc):
                    raise
            self._done.add(name)

        return run

    def _remove_labelled(self) -> None:
        """Remove containers that `start()` created but never returned."""
        client = self._emulator.get_docker_client().client
        labelled = client.containers.list(
            all=True, filters={"label": f"{LABEL_ENDPOINT}={self.id}"}
        )
        # Every removal is attempted; the first failure is raised after, so the sweep is
        # retried by a later delete().
        errors: list[Exception] = []
        for container in labelled:
            try:
                container.remove(force=True)
            except NotFound:
                pass
            except Exception as exc:
                errors.append(exc)
        if errors:
            raise errors[0]

    def _delete_endpoint(self) -> None:
        # Deleting the endpoint also drops its load-balanced worker registrations.
        delete_endpoint(self._emulator, self.id)


def create_endpoint(emulator: "RunpodServerlessEmulator", body: Mapping[str, Any]) -> dict:
    response = httpx.post(
        f"{emulator.management_url}/v2/serverless",
        json=dict(body),
        headers={"Authorization": f"Bearer {emulator.api_key}"},
        timeout=10.0,
    )
    if _unsupported(response) and body.get("type") == "LOAD_BALANCER":
        # Images before load-balanced support answer 501 `emulator_unsupported`.
        raise RuntimeError(OLD_IMAGE_HINT) from ManagementError(501, response.text)
    if response.status_code != 201:
        raise ManagementError(response.status_code, response.text)
    return cast(dict, response.json())


def _unsupported(response: httpx.Response) -> bool:
    if response.status_code != 501:
        return False
    try:
        problem = response.json()
    except ValueError:
        return False
    return isinstance(problem, dict) and problem.get("code") == "emulator_unsupported"


def delete_endpoint(emulator: "RunpodServerlessEmulator", endpoint_id: str) -> None:
    response = httpx.delete(
        f"{emulator.management_url}/v2/serverless/{endpoint_id}",
        headers={"Authorization": f"Bearer {emulator.api_key}"},
        timeout=10.0,
    )
    if not response.is_success:
        raise ManagementError(response.status_code, response.text)

"""`RunpodServerlessEmulator`: the emulator image as a Testcontainers container."""

import copy
import logging
import os
import secrets
import time
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal
from uuid import uuid4

import httpx
from docker.errors import NotFound
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network

from testcontainers_runpod_serverless.control import TOKEN_HEADER, V1, EmulatorControl

if TYPE_CHECKING:
    from testcontainers_runpod_serverless.deploy import Deployment

DEFAULT_IMAGE = "ghcr.io/briandconnelly/serverless-emulator:0.2.0"
IMAGE_ENV = "SERVERLESS_EMULATOR_IMAGE"

API_PORT = 8000
CONTROL_PORT = 8001
READY_TIMEOUT_S = 30.0
EMULATOR_ALIAS = "serverless-emulator"
"""The emulator's alias on its Docker network, unless the caller sets their own."""

logger = logging.getLogger(__name__)


def worker_env(api_origin: str, endpoint_id: str, api_key: str) -> dict[str, str]:
    """The environment that points a Runpod SDK worker at an emulator's worker routes,
    served on its API port at `api_origin`. Each call gets a fresh worker id."""
    base = f"{api_origin.removesuffix('/')}/_worker/v1/{endpoint_id}"
    # The SDK appends query parameters with `&`, and uses an empty RUNPOD_POD_ID verbatim
    # as the worker id, which would leave a URL segment empty.
    return {
        "RUNPOD_WEBHOOK_GET_JOB": f"{base}/job-take/$ID?w=1",
        "RUNPOD_WEBHOOK_POST_OUTPUT": f"{base}/job-done/$RUNPOD_POD_ID/$ID?w=1",
        "RUNPOD_WEBHOOK_POST_STREAM": f"{base}/job-stream/$RUNPOD_POD_ID/$ID?w=1",
        "RUNPOD_AI_API_KEY": api_key,
        "RUNPOD_ENDPOINT_ID": endpoint_id,
        "RUNPOD_WEBHOOK_PING": "",
        "RUNPOD_POD_ID": str(uuid4()),
    }


class RunpodServerlessEmulator(DockerContainer):
    """The serverless emulator in Docker, with a typed client for its control API.

    The API port (8000) is published normally. The control port (8001) is published to
    `127.0.0.1` only, on a Docker-assigned port, so with a remote Docker host it is
    unreachable by design.
    """

    def __init__(
        self,
        image: str | None = None,
        *,
        api_key: str = "test-key",
        clock: Literal["manual", "real"] = "manual",
        strict: bool = True,
        control_token: str | None = None,
        **kwargs: Any,
    ) -> None:
        if control_token == "":
            raise ValueError("control_token must not be empty; pass None to generate one")
        super().__init__(image or os.environ.get(IMAGE_ENV) or DEFAULT_IMAGE, **kwargs)
        # A snapshot, so the network and workers use the daemon the emulator resolved.
        client_kw = kwargs.get("docker_client_kw")
        self.docker_client_kw: dict[str, Any] | None = copy.deepcopy(client_kw)
        self._api_key = api_key
        self._control_token = control_token or secrets.token_urlsafe(16)
        self._control: EmulatorControl | None = None
        self._owned_network: Network | None = None
        self._deployments: list[Deployment] = []
        loopback_only: dict[str, Any] = {f"{CONTROL_PORT}/tcp": ("127.0.0.1", None)}
        self.ports[f"{API_PORT}/tcp"] = None
        self.ports.update(loopback_only)
        self.with_env("EMULATOR_API_KEY", api_key)
        self.with_env("EMULATOR_CLOCK", clock)
        self.with_env("EMULATOR_STRICT", "1" if strict else "0")
        self.with_env("EMULATOR_CONTROL_TOKEN", self._control_token)

    @property
    def api_key(self) -> str:
        return self._api_key

    @property
    def management_url(self) -> str:
        return f"http://{self.get_container_host_ip()}:{self.get_exposed_port(API_PORT)}"

    @property
    def jobs_url(self) -> str:
        return f"{self.management_url}/v2"

    def lb_url(self, endpoint_id: str) -> str:
        """The base URL of a load-balanced endpoint (the emulator's `requestUrls.base`)."""
        return f"{self.management_url}/_lb/v1/{endpoint_id}"

    @property
    def control_url(self) -> str:
        return f"http://{self.get_container_host_ip()}:{self.get_exposed_port(CONTROL_PORT)}"

    @property
    def control(self) -> EmulatorControl:
        if self._control is None:
            self._control = EmulatorControl(self.control_url, self._control_token)
        return self._control

    @property
    def network(self) -> Network:
        """The Docker network the emulator is on: the caller's, or one it created."""
        if self._network is None:
            raise RuntimeError("The emulator has no network until start()")
        return self._network

    @property
    def internal_api_origin(self) -> str:
        """The API origin as seen from another container on `network`."""
        aliases = self._network_aliases or [EMULATOR_ALIAS]
        return f"http://{aliases[0]}:{API_PORT}"

    def worker_env(self, endpoint_id: str, api_origin: str | None = None) -> dict[str, str]:
        """Return the environment variables for a Runpod SDK worker on this endpoint.

        `api_origin` overrides the API host and port for a worker in another container.
        Run the worker without `~/.runpod/config.toml` (in a container or with `HOME`
        set to an empty directory), or the SDK sends the profile's key instead of
        `RUNPOD_AI_API_KEY`.
        """
        origin = self.management_url if api_origin is None else api_origin
        return worker_env(origin, endpoint_id, self.api_key)

    def deploy_endpoint(
        self,
        body: Mapping[str, Any],
        *,
        volumes: Sequence[tuple[str, str, str]] = (),
        gpu: bool = False,
        wait: bool = True,
        ready_timeout: float = 300.0,
    ) -> "Deployment":
        """Create an endpoint and start `workers.max` worker containers behind it.

        `body` is a management create body, sent unchanged; the workers launch from the
        created endpoint's `image`, `env`, `entrypoint` and `cmd` (a template's included).
        Each worker gets every `volumes` entry (`(host path or volume, container path,
        mode)`), and every GPU when `gpu` is set. With `wait`, returns once every worker
        is ready (`ready_timeout` seconds); otherwise at once, so requests see the cold
        start. Any failure removes what was created and re-raises.
        """
        from testcontainers_runpod_serverless.deploy import (
            Deployment,
            check_volumes,
            cleanup,
            create_endpoint,
            delete_endpoint,
            gpu_kwargs,
            launch_settings,
        )

        check_volumes(volumes)
        device_kwargs = gpu_kwargs(self.get_docker_client().client.info()) if gpu else {}
        endpoint = create_endpoint(self, body)
        try:
            settings = launch_settings(endpoint)
        except BaseException as exc:
            cleanup([lambda: delete_endpoint(self, endpoint["id"])], exc)
            raise
        deployment = Deployment(self, endpoint, settings, ready_timeout)
        self._deployments.append(deployment)
        deployment._launch(volumes=volumes, device_kwargs=device_kwargs, wait=wait)
        return deployment

    def _forget(self, deployment: "Deployment") -> None:
        if deployment in self._deployments:
            self._deployments.remove(deployment)

    def start(self) -> "RunpodServerlessEmulator":
        if self._network is None:
            self._owned_network = Network(docker_client_kw=self.docker_client_kw).create()
            self._network = self._owned_network
        if not self._network_aliases:
            self._network_aliases = [EMULATOR_ALIAS]
        try:
            super().start()
            self._wait_until_ready()
        except BaseException as exc:
            self._release(exc)
            raise
        return self

    def stop(self, force: bool = True, delete_volume: bool = True) -> None:
        for deployment in list(self._deployments):
            try:
                deployment.delete()
            except Exception as exc:
                logger.warning("Deleting deployment %s failed: %r", deployment.id, exc)
        self._release(None, force=force, delete_volume=delete_volume)
        for deployment in list(self._deployments):
            deployment._emulator_removed()

    def _release(
        self,
        original: BaseException | None,
        *,
        force: bool = True,
        delete_volume: bool = True,
    ) -> None:
        """Remove the container, then an owned network. Every step runs; with `original`,
        a cleanup error is logged and attached to it as a note instead of raised."""
        if self._control is not None:
            self._control.close()
            self._control = None
        # A handle is cleared only once its resource is gone, so a later stop() retries.
        errors: list[BaseException] = []
        try:
            super().stop(force=force, delete_volume=delete_volume)
            self._container = None
        except NotFound:
            self._container = None
        except Exception as exc:
            errors.append(exc)
        if self._owned_network is not None:
            try:
                self._owned_network.remove()
                self._owned_network = self._network = None
            except NotFound:
                self._owned_network = self._network = None
            except Exception as exc:
                errors.append(exc)
        if not errors:
            return
        if original is None:
            raise errors[0]
        for error in errors:
            logger.warning("Cleanup after a failed start failed: %r", error)
            original.add_note(f"Cleanup also failed: {error!r}")

    def _wait_until_ready(self) -> None:
        url = f"{self.control_url}{V1}/health"
        headers = {TOKEN_HEADER: self._control_token}
        deadline = time.monotonic() + READY_TIMEOUT_S
        last_error = "no response"
        while time.monotonic() < deadline:
            try:
                response = httpx.get(url, headers=headers, timeout=2.0)
                if response.status_code == 200:
                    return
                last_error = f"HTTP {response.status_code}"
            except httpx.HTTPError as exc:
                last_error = repr(exc)
            time.sleep(0.2)
        logs = self.get_wrapped_container().logs().decode(errors="replace")
        raise TimeoutError(
            f"The emulator was not ready after {READY_TIMEOUT_S:.0f} s ({last_error}).\n{logs}"
        )

    def configure_sdk(self) -> None:
        """Point the Runpod SDK at this emulator.

        Sets `RUNPOD_API_KEY`, `RUNPOD_API_BASE_URL` and `RUNPOD_ENDPOINT_BASE_URL` in
        `os.environ`, plus the `runpod.api_key` and `runpod.endpoint_url_base` module globals.
        Call it before constructing any `runpod.Endpoint`: an existing client keeps its old
        URL. The change is process-wide and is not undone.
        """
        try:
            import runpod
        except ImportError as exc:
            raise ImportError(
                "configure_sdk() needs the Runpod SDK: install "
                "`testcontainers-runpod-serverless[sdk]`."
            ) from exc
        management_url = self.management_url
        jobs_url = f"{management_url}/v2"
        os.environ["RUNPOD_API_KEY"] = self._api_key
        os.environ["RUNPOD_API_BASE_URL"] = management_url
        os.environ["RUNPOD_ENDPOINT_BASE_URL"] = jobs_url
        runpod.api_key = self._api_key
        runpod.endpoint_url_base = jobs_url

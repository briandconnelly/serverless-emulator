"""Replay load-balanced scenarios offline, on loopback, at a uniform time scale.

`replay_lb` serves a fresh emulator (real clock, `LbTimings` scaled by
`LB_REPLAY_TIME_SCALE`) and runs one LB scenario through `LbReplayTarget`, which starts the
conformance LB handler (`conformance/lb_handler/`, `TIME_SCALE` set) for each worker an
endpoint may run and registers it through the control API. Scenario waits, client timeouts
and handler sleeps all shrink by the same factor; client timeouts are floored at
`LB_REPLAY_MIN_CLIENT_TIMEOUT_S` so loopback requests are never cut short by the scale.
Stream and WebSocket capture times are scaled back, so scenarios read them in scenario
time; a WebSocket's idle time is scaled without the floor. A scaled hold head start is too
short to rely on, so `lb_hold_started` waits until the hold is in flight.
tests/conformance/test_fixtures.py compares the result with the live fixture (`compare_lb`).
"""

import asyncio
import contextlib
import secrets
import socket
import threading
import time
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from urllib.parse import urlsplit

import httpx
import uvicorn
from starlette.types import ASGIApp

from conformance.lb_handler.__main__ import build_servers
from conformance.lb_scenarios import LB_SCENARIOS
from conformance.normalize import spec_allowlist
from conformance.run import DEFAULT_EMULATOR_IMAGE, ScenarioResult, run_scenario
from conformance.targets import (
    TIMEOUT_S,
    Api,
    Capture,
    EmulatorTarget,
    LbHeaders,
    TransportFailure,
    WsCapture,
)
from serverless_emulator.app import EmulatorState, create_api_app, create_control_app
from serverless_emulator.auth import CONTROL_TOKEN_HEADER
from serverless_emulator.clock import RealClock
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.lb.health import HealthPoller, LbTimings
from serverless_emulator.spec import Spec

LB_REPLAY_TIME_SCALE = 0.01
LB_REPLAY_MIN_CLIENT_TIMEOUT_S = 2.0
_START_TIMEOUT_S = 10.0
_JOIN_TIMEOUT_S = 10.0
# Wall-clock bound on `LbReplayTarget.lb_hold_started`, and its polling interval.
HOLD_BARRIER_TIMEOUT_S = 2.0
_HOLD_BARRIER_INTERVAL_S = 0.005
# Live CPU workers served one request at a time in the affinity probe (the strict request
# did not end before the hold, `strictEndedBeforeHold: false`; inferred), so these
# scenarios' workers register with `maxConcurrency` 1. Others keep unlimited concurrency.
LB_REPLAY_SINGLE_SLOT = frozenset({"lb_affinity", "lb_affinity_timeout"})


class _Background:
    """Run one serving loop on a daemon thread and preserve its exception for `join`."""

    def __init__(self, target: Callable[[], None]) -> None:
        self._target = target
        self._error: BaseException | None = None
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        try:
            self._target()
        except BaseException as exc:
            self._error = exc

    @property
    def done(self) -> bool:
        return not self._thread.is_alive()

    def join(self) -> None:
        self._thread.join(_JOIN_TIMEOUT_S)
        if self._thread.is_alive():
            raise TimeoutError("loopback server did not stop")
        if self._error is not None:
            raise self._error


@dataclass
class _RunningServer:
    server: uvicorn.Server
    sock: socket.socket
    background: _Background

    def stop(self) -> None:
        self.server.should_exit = True
        self.background.join()
        with contextlib.suppress(OSError):
            self.sock.close()


def _listening_socket(port: int = 0) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", port))
        sock.listen()
    except BaseException:
        sock.close()
        raise
    return sock


def _start_server(
    server: uvicorn.Server,
    sock: socket.socket,
    *,
    after: Callable[[], Awaitable[None]] | None = None,
) -> _RunningServer:
    """Serve an already-bound socket; startup completes before worker registration."""

    async def run() -> None:
        try:
            await server.serve(sockets=[sock])
        finally:
            if after is not None:
                await after()

    background = _Background(lambda: asyncio.run(run()))
    running = _RunningServer(server, sock, background)
    deadline = time.monotonic() + _START_TIMEOUT_S
    try:
        while not server.started:
            if background.done:
                background.join()
                raise RuntimeError("loopback server exited during startup")
            if time.monotonic() >= deadline:
                raise TimeoutError("loopback server did not start")
            time.sleep(0.005)
    except BaseException:
        with contextlib.suppress(BaseException):
            running.stop()
        raise
    return running


def _serve_app(
    app: ASGIApp, *, after: Callable[[], Awaitable[None]] | None = None
) -> _RunningServer:
    sock = _listening_socket()
    config = uvicorn.Config(
        app,
        log_level="warning",
        lifespan="off",
        timeout_graceful_shutdown=2,
    )
    try:
        return _start_server(uvicorn.Server(config), sock, after=after)
    except BaseException:
        with contextlib.suppress(OSError):
            sock.close()
        raise


def _scaled_timeout(seconds: float) -> float:
    return max(seconds * LB_REPLAY_TIME_SCALE, LB_REPLAY_MIN_CLIENT_TIMEOUT_S)


def _unscaled_ms(wall_ms: int) -> int:
    """Wall-clock milliseconds on the scaled replay, as milliseconds of scenario time."""
    return round(wall_ms / LB_REPLAY_TIME_SCALE)


class LbReplayTarget(EmulatorTarget):
    """An emulator target that launches and registers the scenario's LB workers."""

    def __init__(
        self,
        client: httpx.Client,
        control_client: httpx.Client,
        *,
        api_key: str = "conformance",
        max_concurrency: int | None = None,
    ) -> None:
        super().__init__(client, api_key)
        self._control_client = control_client
        self._max_concurrency = max_concurrency
        self._handlers: dict[str, list[_RunningServer]] = {}

    def request(
        self,
        api: Api,
        method: str,
        path: str,
        *,
        json: object | None = None,
        headers: dict[str, str] | None = None,
        raw_body: bytes | None = None,
    ) -> httpx.Response:
        response = super().request(api, method, path, json=json, headers=headers, raw_body=raw_body)
        route = urlsplit(path).path
        if method == "POST" and route == "/v2/serverless" and response.status_code == 201:
            resource = response.json()
            workers = resource.get("workers")
            maximum = workers.get("max") if isinstance(workers, dict) else None
            if (
                resource.get("type") == "LOAD_BALANCER"
                and isinstance(maximum, int)
                and not isinstance(maximum, bool)
                and maximum >= 1
            ):
                self._launch_workers(resource, maximum)
        prefix = "/v2/serverless/"
        if method == "DELETE" and route.startswith(prefix) and 200 <= response.status_code < 300:
            endpoint_id = route[len(prefix) :]
            if endpoint_id and "/" not in endpoint_id:
                self._stop_workers(endpoint_id)
        return response

    def _launch_workers(self, endpoint: dict, count: int) -> None:
        endpoint_id = endpoint["id"]
        env = endpoint.get("env")
        env = env if isinstance(env, dict) else {}
        running: list[_RunningServer] = []
        self._handlers[endpoint_id] = running
        try:
            for number in range(1, count + 1):
                worker_env, sockets = self._worker_env(env)
                try:
                    servers = build_servers(worker_env, host="127.0.0.1", log_level="warning")
                    by_port = {sock.getsockname()[1]: sock for sock in sockets}
                    for server in servers:
                        port = server.config.port
                        assert port is not None
                        running.append(_start_server(server, by_port[port]))
                    data_port = int(worker_env["PORT"])
                    health_port = int(worker_env["PORT_HEALTH"])
                    registration_body: dict[str, object] = {
                        "url": f"http://127.0.0.1:{data_port}",
                        "healthUrl": f"http://127.0.0.1:{health_port}/ping",
                    }
                    if self._max_concurrency is not None:
                        registration_body["maxConcurrency"] = self._max_concurrency
                    registration = self._control_client.put(
                        f"/_emulator/v1/endpoints/{endpoint_id}/lb/workers/worker-{number}",
                        json=registration_body,
                    )
                    registration.raise_for_status()
                except BaseException:
                    for sock in sockets:
                        with contextlib.suppress(OSError):
                            sock.close()
                    raise
        except BaseException:
            self._stop_workers(endpoint_id)
            raise

    @staticmethod
    def _worker_env(env: Mapping[str, object]) -> tuple[dict[str, str], list[socket.socket]]:
        """Map the image's ports to pre-bound loopback listeners.

        A disabled data port is explicitly closed again, leaving connection refused while
        the separate health listener remains available.
        """
        data_value = str(env.get("PORT", "80"))
        health_value = str(env.get("PORT_HEALTH", "80"))
        data_sock = _listening_socket()
        health_sock: socket.socket | None = None
        try:
            health_sock = data_sock if data_value == health_value else _listening_socket()
            sockets = [data_sock] if health_sock is data_sock else [data_sock, health_sock]
            data_port = data_sock.getsockname()[1]
            health_port = health_sock.getsockname()[1]
            worker_env = {key: str(value) for key, value in env.items()}
            worker_env.update(
                PORT=str(data_port),
                PORT_HEALTH=str(health_port),
                TIME_SCALE=str(LB_REPLAY_TIME_SCALE),
            )
            if worker_env.get("DATA_PORT_DISABLED") == "1" and health_sock is not data_sock:
                data_sock.close()
                sockets.remove(data_sock)
            return worker_env, sockets
        except BaseException:
            data_sock.close()
            if health_sock is not None and health_sock is not data_sock:
                health_sock.close()
            raise

    def _stop_workers(self, endpoint_id: str) -> None:
        for running in self._handlers.pop(endpoint_id, []):
            running.stop()

    def close(self) -> None:
        try:
            for endpoint_id in list(self._handlers):
                self._stop_workers(endpoint_id)
        finally:
            self._client.close()
            self._control_client.close()

    def lb_request(
        self,
        endpoint_id: str,
        method: str,
        path: str,
        *,
        headers: LbHeaders | None = None,
        content: bytes | Iterator[bytes] | None = None,
        timeout_s: float = TIMEOUT_S,
    ) -> httpx.Response | TransportFailure:
        return super().lb_request(
            endpoint_id,
            method,
            path,
            headers=headers,
            content=content,
            timeout_s=_scaled_timeout(timeout_s),
        )

    def lb_stream(
        self,
        endpoint_id: str,
        method: str,
        path: str,
        *,
        headers: LbHeaders | None = None,
        max_s: float,
        max_bytes: int,
    ) -> Capture | TransportFailure:
        capture = super().lb_stream(
            endpoint_id,
            method,
            path,
            headers=headers,
            max_s=_scaled_timeout(max_s),
            max_bytes=max_bytes,
        )
        if isinstance(capture, TransportFailure):
            return capture
        # The capture timed wall-clock milliseconds; scenarios compare them with
        # scenario-time thresholds, so report them in scenario time.
        return replace(
            capture,
            headers_ms=_unscaled_ms(capture.headers_ms),
            lines=[(_unscaled_ms(ms), line) for ms, line in capture.lines],
            elapsed_ms=_unscaled_ms(capture.elapsed_ms),
        )

    def lb_websocket(
        self,
        endpoint_id: str,
        path: str,
        *,
        headers: LbHeaders | None = None,
        subprotocols: Sequence[str] = (),
        send: Sequence[str | bytes] = (),
        idle_s: float = 0,
        max_s: float,
    ) -> WsCapture:
        capture = super().lb_websocket(
            endpoint_id,
            path,
            headers=headers,
            subprotocols=subprotocols,
            send=send,
            # Not floored: an idle session must last its scaled time, not the floor.
            idle_s=idle_s * LB_REPLAY_TIME_SCALE,
            max_s=_scaled_timeout(max_s),
        )
        return replace(
            capture,
            received=[(_unscaled_ms(ms), kind, size) for ms, kind, size in capture.received],
            elapsed_ms=_unscaled_ms(capture.elapsed_ms),
        )

    def lb_hold_started(self, endpoint_id: str, worker_id: str) -> None:
        """Wait until `worker_id` has a request in flight, as the hold's head start ensures
        live. Raises `TimeoutError` after `HOLD_BARRIER_TIMEOUT_S` of wall time."""
        deadline = time.monotonic() + HOLD_BARRIER_TIMEOUT_S
        expired = TimeoutError(f"no request reached {worker_id} on {endpoint_id}")
        while True:
            # Each poll gets only the budget left, not the control client's long timeout.
            remaining = max(deadline - time.monotonic(), _HOLD_BARRIER_INTERVAL_S)
            try:
                response = self._control_client.get(
                    f"/_emulator/v1/endpoints/{endpoint_id}/lb/workers", timeout=remaining
                )
            except httpx.TimeoutException as exc:
                raise expired from exc
            response.raise_for_status()
            for worker in response.json()["workers"]:
                if worker["workerId"] == worker_id and worker["inFlight"] >= 1:
                    return
            if time.monotonic() >= deadline:
                raise expired
            time.sleep(_HOLD_BARRIER_INTERVAL_S)


def replay_timings() -> LbTimings:
    """The live `LbTimings`, every field scaled by `LB_REPLAY_TIME_SCALE`."""
    live = LbTimings()
    return LbTimings(
        processing_timeout_ms=round(live.processing_timeout_ms * LB_REPLAY_TIME_SCALE),
        affinity_timeout_ms=round(live.affinity_timeout_ms * LB_REPLAY_TIME_SCALE),
        health_interval_s=live.health_interval_s * LB_REPLAY_TIME_SCALE,
        health_timeout_s=live.health_timeout_s * LB_REPLAY_TIME_SCALE,
    )


def replay_lb(name: str, spec: Spec) -> ScenarioResult:
    """Run an LB scenario against fresh loopback emulator and worker servers."""
    allowed_keys, literals = spec_allowlist(spec.document)
    control_token = secrets.token_hex(16)
    config = EmulatorConfig(api_key="conformance", control_token=control_token)
    timings = replay_timings()
    state = EmulatorState(spec=spec, clock=RealClock(), lb_timings=timings)
    poller = HealthPoller(state.lb, timings)
    api_server: _RunningServer | None = None
    control_server: _RunningServer | None = None
    target: LbReplayTarget | None = None
    try:
        state.scheduler.start()
        api_server = _serve_app(create_api_app(config, state), after=state.relay.aclose)
        control_server = _serve_app(create_control_app(config, state))
        api_url = f"http://127.0.0.1:{api_server.sock.getsockname()[1]}"
        control_url = f"http://127.0.0.1:{control_server.sock.getsockname()[1]}"
        target = LbReplayTarget(
            httpx.Client(base_url=api_url, trust_env=False, timeout=TIMEOUT_S),
            httpx.Client(
                base_url=control_url,
                trust_env=False,
                timeout=TIMEOUT_S,
                headers={CONTROL_TOKEN_HEADER: control_token},
            ),
            max_concurrency=1 if name in LB_REPLAY_SINGLE_SLOT else None,
        )
        poller.start()

        def scaled_sleep(seconds: float) -> None:
            time.sleep(seconds * LB_REPLAY_TIME_SCALE)

        return run_scenario(
            target,
            LB_SCENARIOS[name],
            handler_image=DEFAULT_EMULATOR_IMAGE,
            allowed_keys=allowed_keys,
            literals=literals,
            source="serverless-emulator",
            sleep=scaled_sleep,
            clock=lambda: time.monotonic() / LB_REPLAY_TIME_SCALE,
        )
    finally:
        if target is not None:
            target.close()
        poller.stop()
        state.lb.shutdown()
        state.scheduler.shutdown()
        if control_server is not None:
            control_server.stop()
        if api_server is not None:
            api_server.stop()

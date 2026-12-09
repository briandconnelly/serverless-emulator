"""Real loopback workers and emulators for load-balanced ingress tests."""

import asyncio
import contextlib
import dataclasses
import gzip
import hashlib
import socket
import threading
from collections.abc import AsyncIterator, Awaitable, Callable, Generator, Iterator

import httpx
import pytest
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.routing import Route
from starlette.types import ASGIApp

from serverless_emulator.app import EmulatorState, create_api_app
from serverless_emulator.clock import ManualClock, RealClock
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.lb.health import LbTimings
from serverless_emulator.spec import Spec
from tests.jobs.test_routes import AUTH, LB_ENDPOINT_BODY, Background, wait_until

GZIP_BODY = gzip.compress(b"compressed worker bytes", mtime=0)


@dataclasses.dataclass
class RunningServer:
    base_url: str
    server: uvicorn.Server
    background: Background

    def stop(self) -> None:
        self.server.should_exit = True
        self.background.join()  # also asserts that the serving thread stopped


@dataclasses.dataclass
class Upstream:
    running: RunningServer
    seen: list[str]
    sse_gate: threading.Event
    slow_started: threading.Event
    # Set when /slow-headers or /sse sees its client (the relay) leave before it finished.
    cancelled: threading.Event

    @property
    def base_url(self) -> str:
        return self.running.base_url


@dataclasses.dataclass
class Lb:
    base_url: str
    endpoint_id: str
    request_base: str
    state: EmulatorState
    running: RunningServer
    upstream: Upstream | None

    @property
    def worker(self) -> Upstream:
        """The upstream server registered as `worker-1`; absent on `lb_manual`."""
        assert self.upstream is not None
        return self.upstream

    def url(self, suffix: str = "") -> str:
        return f"{self.request_base}{suffix}"

    def register(self, url: str | None = None, worker_id: str = "worker-1") -> None:
        url = self.worker.base_url if url is None else url
        worker = self.state.lb.register(self.endpoint_id, worker_id, url, None, None)
        self.state.lb.apply_health(self.endpoint_id, worker_id, worker.generation, 200)

    def in_flight(self, worker_id: str = "worker-1") -> int:
        worker = self.state.lb.get(self.endpoint_id, worker_id)
        assert worker is not None
        return worker.in_flight


def _serve(app: ASGIApp, after: Callable[[], Awaitable[None]] | None = None) -> RunningServer:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sock.listen()
    port = sock.getsockname()[1]
    config = uvicorn.Config(
        app,
        log_level="warning",
        lifespan="off",
        timeout_graceful_shutdown=2,
    )
    server = uvicorn.Server(config)

    async def run() -> None:
        await server.serve(sockets=[sock])
        if after is not None:
            await after()

    background = Background(lambda: asyncio.run(run()))
    wait_until(lambda: server.started)
    return RunningServer(f"http://127.0.0.1:{port}", server, background)


async def _echo(request: Request) -> JSONResponse:
    body = await request.body()
    scope = request.scope
    raw_path = scope.get("raw_path", scope["path"].encode())
    return JSONResponse(
        {
            "method": request.method,
            "rawPath": raw_path.decode("latin-1"),
            "queryString": scope["query_string"].decode("latin-1"),
            "headers": [
                [key.decode("latin-1"), value.decode("latin-1")] for key, value in scope["headers"]
            ],
            "bodyLength": len(body),
            "bodySha256": hashlib.sha256(body).hexdigest(),
        }
    )


def _upstream_app(
    name: str,
    seen: list[str],
    sse_gate: threading.Event,
    slow_started: threading.Event,
    cancelled: threading.Event,
) -> Starlette:
    async def echo(request: Request) -> JSONResponse:
        seen.append(request.scope.get("raw_path", request.scope["path"].encode()).decode())
        return await _echo(request)

    async def cookies(request: Request) -> Response:
        response = Response("cookies")
        response.raw_headers.append((b"set-cookie", b"first=one; Path=/"))
        response.raw_headers.append((b"set-cookie", b"second=two; Path=/"))
        return response

    async def compressed(request: Request) -> Response:
        return Response(GZIP_BODY, headers={"content-encoding": "gzip"})

    async def events(request: Request) -> StreamingResponse:
        async def stream() -> AsyncIterator[bytes]:
            finished = False
            try:
                yield b"data: one\n\n"
                # Long enough that only a disconnect, not this wait, ends a stream under test.
                assert await asyncio.to_thread(sse_gate.wait, 30)
                yield b"data: two\n\n"
                finished = True
            finally:
                # Starlette cancels the stream when the client disconnects.
                if not finished:
                    cancelled.set()

        return StreamingResponse(stream(), media_type="text/event-stream")

    async def slow_headers(request: Request) -> Response:
        slow_started.set()
        deadline = asyncio.get_running_loop().time() + 1.0
        while asyncio.get_running_loop().time() < deadline:
            if await request.is_disconnected():
                cancelled.set()
                break
            await asyncio.sleep(0.02)
        return Response("late headers")

    async def slow_body(request: Request) -> StreamingResponse:
        async def stream() -> AsyncIterator[bytes]:
            await asyncio.sleep(0.6)
            yield b"late body"

        return StreamingResponse(stream())

    async def broken(request: Request) -> StreamingResponse:
        async def stream() -> AsyncIterator[bytes]:
            yield b"first"
            raise RuntimeError("intentional upstream break")

        return StreamingResponse(stream())

    async def status(request: Request) -> Response:
        return Response(status_code=int(request.path_params["n"]))

    async def whoami(request: Request) -> Response:
        return Response(name)

    routes = [
        Route("/cookies", cookies),
        Route("/gzip", compressed),
        Route("/sse", events),
        Route("/slow-headers", slow_headers),
        Route("/slow-body", slow_body),
        Route("/break", broken),
        Route("/status/{n:int}", status),
        Route("/whoami", whoami),
        Route("/{path:path}", echo, methods=["GET", "POST", "PUT", "DELETE"]),
    ]
    return Starlette(routes=routes)


@contextlib.contextmanager
def _running_upstream(name: str) -> Generator[Upstream]:
    """A loopback upstream; its `/whoami` answers `name`."""
    seen: list[str] = []
    gate = threading.Event()
    started = threading.Event()
    cancelled = threading.Event()
    running = _serve(_upstream_app(name, seen, gate, started, cancelled))
    value = Upstream(running, seen, gate, started, cancelled)
    try:
        yield value
    finally:
        gate.set()
        running.stop()


@pytest.fixture
def upstream() -> Iterator[Upstream]:
    with _running_upstream("upstream-1") as value:
        yield value


@contextlib.contextmanager
def _running_lb(
    spec: Spec,
    upstream: Upstream | None,
    *,
    config: EmulatorConfig | None = None,
    timings: LbTimings | None = None,
    manual: bool = False,
    workers_max: int = 1,
) -> Generator[Lb]:
    """A served emulator with one LB endpoint; with `upstream`, one ready worker for it.

    On exit the platform and scheduler shut down first, so no request holds the drain.
    """
    state = EmulatorState(
        spec=spec,
        clock=ManualClock() if manual else RealClock(),
        lb_timings=timings or LbTimings(),
    )
    if not manual:
        state.scheduler.start()
    running = _serve(create_api_app(config or EmulatorConfig(), state), state.relay.aclose)
    try:
        with httpx.Client(base_url=running.base_url, trust_env=False) as client:
            body = {**LB_ENDPOINT_BODY, "workers": {"max": workers_max}}
            created = client.post("/v2/serverless", json=body, headers=AUTH)
            assert created.status_code == 201, created.text
        resource = created.json()
        value = Lb(
            running.base_url,
            resource["id"],
            resource["requestUrls"]["base"],
            state,
            running,
            upstream,
        )
        if upstream is not None:
            value.register()
        yield value
    finally:
        state.lb.shutdown()
        state.scheduler.shutdown()
        running.stop()


@pytest.fixture
def lb(spec: Spec, upstream: Upstream) -> Iterator[Lb]:
    with _running_lb(spec, upstream) as value:
        yield value


@pytest.fixture
def lb_two_workers(spec: Spec, upstream: Upstream) -> Iterator[Lb]:
    """Two ready, active workers: `worker-1` on `upstream`, `worker-2` on a second server."""
    with (
        _running_upstream("upstream-2") as second,
        _running_lb(spec, upstream, workers_max=2) as value,
    ):
        value.register(second.base_url, "worker-2")
        yield value


@pytest.fixture
def lb_fast_timeout(spec: Spec, upstream: Upstream) -> Iterator[Lb]:
    with _running_lb(spec, upstream, timings=LbTimings(processing_timeout_ms=300)) as value:
        yield value


@pytest.fixture
def lb_auth(spec: Spec, upstream: Upstream) -> Iterator[Lb]:
    with _running_lb(spec, upstream, config=EmulatorConfig(api_key="test")) as value:
        yield value


@pytest.fixture
def lb_manual(spec: Spec) -> Iterator[Lb]:
    """Manual clock, no worker: for scripted behaviors driven by `scheduler.advance`."""
    with _running_lb(
        spec, None, timings=LbTimings(processing_timeout_ms=300), manual=True
    ) as value:
        yield value

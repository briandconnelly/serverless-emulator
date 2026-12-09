"""Real loopback workers and emulators for load-balanced ingress tests."""

import asyncio
import contextlib
import dataclasses
import gzip
import hashlib
import socket
import threading
from collections.abc import AsyncIterator, Awaitable, Callable, Generator, Iterator, Sequence
from urllib.parse import parse_qs

import httpx
import pytest
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.routing import Route
from starlette.types import ASGIApp
from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed
from websockets.http11 import Request as WsRequest
from websockets.http11 import Response as WsResponse
from websockets.typing import Subprotocol

from serverless_emulator.app import EmulatorState, create_api_app
from serverless_emulator.clock import ManualClock, RealClock
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.lb.health import LbTimings
from serverless_emulator.lb.log import install_lb_log_filters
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
class WsConnection:
    """One connection a WebSocket upstream saw, from its opening handshake on."""

    target: str  # the request target: path and query
    headers: list[tuple[str, str]]
    closed: threading.Event
    close_code: int | None = None  # set before `closed`

    @property
    def path(self) -> str:
        return self.target.partition("?")[0]


@dataclasses.dataclass
class WsUpstream:
    base_url: str
    connections: list[WsConnection]
    # `/gate` handshakes wait for `gate`; `gate_reached` is set when one starts waiting.
    # `/stall` sessions read nothing until `gate`.
    gate: threading.Event
    gate_reached: threading.Event
    # Handshakes the `/redirect` target received; a relay that follows no redirect leaves 0.
    redirect_hits: list[str]

    def only_connection(self, timeout_s: float = 5.0) -> WsConnection:
        wait_until(lambda: len(self.connections) == 1, timeout_s)
        return self.connections[0]


@dataclasses.dataclass
class Lb:
    base_url: str
    endpoint_id: str
    request_base: str
    state: EmulatorState
    running: RunningServer
    upstream: Upstream | WsUpstream | None

    @property
    def worker(self) -> Upstream:
        """The HTTP upstream registered as `worker-1`; absent on `lb_manual`."""
        assert isinstance(self.upstream, Upstream)
        return self.upstream

    @property
    def ws_worker(self) -> WsUpstream:
        """The WebSocket upstream registered as `worker-1` on `lb_ws`."""
        assert isinstance(self.upstream, WsUpstream)
        return self.upstream

    def url(self, suffix: str = "") -> str:
        return f"{self.request_base}{suffix}"

    def ws_url(self, suffix: str = "") -> str:
        return self.url(suffix).replace("http://", "ws://", 1)

    def register(
        self,
        url: str | None = None,
        worker_id: str = "worker-1",
        max_concurrency: int | None = None,
    ) -> None:
        if url is None:
            assert self.upstream is not None
            url = self.upstream.base_url
        worker = self.state.lb.register(self.endpoint_id, worker_id, url, None, max_concurrency)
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


def _select_subprotocol(
    connection: ServerConnection, offered: Sequence[Subprotocol]
) -> Subprotocol | None:
    return Subprotocol("conformance.v1") if "conformance.v1" in offered else None


@contextlib.contextmanager
def _running_ws_upstream() -> Generator[WsUpstream]:
    """A loopback `websockets` server on its own thread (tests need its transport).

    Paths: `/ws` echoes; `/refuse` answers 403; `/deny-teapot` 418 with body `no` and two
    `x-a` headers; `/redirect` 302 to a second listener; `/close?code=N`, `/empty-close`
    and `/abort` end the connection that way after one echo; `/gate` is `/ws` once
    `gate` is set; `/plain` answers a plain HTTP 200.
    """
    connections: list[WsConnection] = []
    gate = threading.Event()
    gate_reached = threading.Event()
    redirect_hits: list[str] = []
    started = threading.Event()
    address: dict[str, str] = {}
    stop: list[Callable[[], object]] = []

    async def main() -> None:
        loop = asyncio.get_running_loop()
        stopped = loop.create_future()
        watchers: set[asyncio.Task[None]] = set()

        async def watch(connection: ServerConnection, record: WsConnection) -> None:
            await connection.wait_closed()
            record.close_code = connection.close_code
            record.closed.set()

        def record_redirect(connection: ServerConnection, request: WsRequest) -> None:
            redirect_hits.append(request.path)

        async def ignore(connection: ServerConnection) -> None:
            await connection.wait_closed()

        async def process_request(
            connection: ServerConnection, request: WsRequest
        ) -> WsResponse | None:
            headers = list(request.headers.raw_items())
            record = WsConnection(request.path, headers, threading.Event())
            path = record.path
            connections.append(record)
            task = asyncio.create_task(watch(connection, record))
            watchers.add(task)
            task.add_done_callback(watchers.discard)
            if path == "/refuse":
                return connection.respond(403, "refused\n")
            if path == "/deny-teapot":
                response = connection.respond(418, "no")
                response.headers["x-a"] = "1"
                response.headers["x-a"] = "2"  # websockets `Headers` appends repeats
                return response
            if path == "/redirect":
                response = connection.respond(302, "")
                response.headers["Location"] = f"{address['redirect']}/ws"
                return response
            if path == "/plain":
                return connection.respond(200, "plain")
            if path == "/gate":
                gate_reached.set()
                assert await asyncio.to_thread(gate.wait, 30)
            return None

        async def handler(connection: ServerConnection) -> None:
            assert connection.request is not None
            path, _, query = connection.request.path.partition("?")
            try:
                if path in ("/ws", "/gate"):
                    async for message in connection:
                        await connection.send(message)
                    return
                if path == "/stall":  # reads nothing until `gate`: the relay's writes back up
                    assert await asyncio.to_thread(gate.wait, 30)
                    async for _ in connection:
                        pass
                    return
                await connection.send(await connection.recv())
                if path == "/close":
                    await connection.close(int(parse_qs(query)["code"][0]))
                elif path == "/empty-close":
                    # websockets 17 refuses `close(1005)`; no code sends an empty close frame.
                    await connection.close(None)  # ty: ignore[invalid-argument-type]  # runtime accepts None
                elif path == "/abort":
                    connection.transport.abort()
            except ConnectionClosed:
                pass

        async with (
            serve(
                handler,
                "127.0.0.1",
                0,
                process_request=process_request,
                select_subprotocol=_select_subprotocol,
                # Pause reading after one unread message, so `/stall` backs up the relay
                # quickly; messages up to 16 MiB, as the relay allows.
                max_queue=1,
                max_size=16 * 1024 * 1024,
            ) as server,
            serve(ignore, "127.0.0.1", 0, process_request=record_redirect) as target,
        ):
            address["base"] = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            address["redirect"] = f"ws://127.0.0.1:{target.sockets[0].getsockname()[1]}"
            stop.append(lambda: loop.call_soon_threadsafe(stopped.set_result, None))
            started.set()
            await stopped

    background = Background(lambda: asyncio.run(main()))
    assert started.wait(5)
    value = WsUpstream(address["base"], connections, gate, gate_reached, redirect_hits)
    try:
        yield value
    finally:
        gate.set()
        stop[0]()
        background.join()


@pytest.fixture
def upstream() -> Iterator[Upstream]:
    with _running_upstream("upstream-1") as value:
        yield value


@contextlib.contextmanager
def _running_lb(
    spec: Spec,
    upstream: Upstream | WsUpstream | None,
    *,
    config: EmulatorConfig | None = None,
    timings: LbTimings | None = None,
    manual: bool = False,
    workers_max: int = 1,
    max_concurrency: int | None = None,
) -> Generator[Lb]:
    """A served emulator with one LB endpoint; with `upstream`, one ready worker for it.

    On exit the platform and scheduler shut down first, so no request holds the drain.
    """
    install_lb_log_filters()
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
            value.register(max_concurrency=max_concurrency)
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


@pytest.fixture
def ws_upstream() -> Iterator[WsUpstream]:
    with _running_ws_upstream() as value:
        yield value


@pytest.fixture
def lb_ws(spec: Spec, ws_upstream: WsUpstream) -> Iterator[Lb]:
    """Manual clock; `ws_upstream` is `worker-1` with `maxConcurrency` 1, `workers.max` 2."""
    with _running_lb(spec, ws_upstream, manual=True, workers_max=2, max_concurrency=1) as value:
        yield value


@pytest.fixture
def lb_ws_two_workers(spec: Spec, ws_upstream: WsUpstream) -> Iterator[tuple[Lb, WsUpstream]]:
    """Two ready WebSocket workers: `worker-1` on `ws_upstream`, `worker-2` on the second."""
    with (
        _running_ws_upstream() as second,
        _running_lb(spec, ws_upstream, workers_max=2) as value,
    ):
        value.register(second.base_url, "worker-2")
        yield value, second

"""Exercise LB transports over real loopback connections."""

import hashlib
import socket
import threading
import time
from collections.abc import Iterator

import httpx
import pytest
import uvicorn
from starlette.requests import Request
from starlette.responses import RedirectResponse
from starlette.routing import Route
from starlette.websockets import WebSocket

from conformance.lb_handler.app import create_app
from conformance.targets import API_KEY, OMIT, Capture, EmulatorTarget, RealTarget, TransportFailure

ENDPOINT = "fixture"


class LoopbackTarget(RealTarget):
    def __init__(self, base: str) -> None:
        super().__init__("fixture-key")
        self.base = base

    def lb_base(self, endpoint_id: str) -> str:
        return self.base


@pytest.fixture(scope="module")
def lb_server() -> Iterator[str]:
    app = create_app()

    async def redirect(request: Request) -> RedirectResponse:
        return RedirectResponse("/echo", status_code=307)

    @app.websocket("/redirect-ws")
    async def redirect_ws(websocket: WebSocket) -> None:
        await websocket.send_denial_response(RedirectResponse("/ws", status_code=307))

    app.router.routes.append(Route("/redirect", redirect))
    app.mount(f"/_lb/v1/{ENDPOINT}", create_app())
    ready = threading.Event()

    class Server(uvicorn.Server):
        async def startup(self, sockets: list[socket.socket] | None = None) -> None:
            await super().startup(sockets=sockets)
            ready.set()

    server = Server(uvicorn.Config(app, ws="websockets-sansio", timeout_graceful_shutdown=0))
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        thread = threading.Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        thread.start()
        try:
            assert ready.wait(3), "uvicorn did not start"
            yield f"http://127.0.0.1:{listener.getsockname()[1]}"
        finally:
            server.should_exit = True
            thread.join(3)
            assert not thread.is_alive(), "uvicorn did not stop"


@pytest.fixture
def target() -> Iterator[LoopbackTarget]:
    real = LoopbackTarget("http://conformance.invalid")
    try:
        yield real
    finally:
        for client in real._clients.values():
            client.close()


@pytest.fixture
def lb_target(target: LoopbackTarget, lb_server: str) -> LoopbackTarget:
    target.base = lb_server
    return target


def test_lb_request_echo_round_trip(lb_target: LoopbackTarget) -> None:
    response = lb_target.lb_request(
        ENDPOINT,
        "POST",
        "/echo/a%2Fb?x=1&x=2",
        headers={"x-conformance-probe": "p1", "Authorization": API_KEY},
        content=b"abc",
    )
    assert isinstance(response, httpx.Response)
    assert response.status_code == 200
    body = response.json()
    assert body["rawPath"] == "/echo/a%2Fb?x=1&x=2"
    assert body["queryNames"] == ["x", "x"]
    assert body["probeHeaders"] == ["p1"]
    assert body["authScheme"] == "bare"
    assert body["bodySha256"] == hashlib.sha256(b"abc").hexdigest()


def test_lb_request_chunked_upload(lb_target: LoopbackTarget) -> None:
    response = lb_target.lb_request(ENDPOINT, "POST", "/upload", content=iter([b"ab", b"c"]))
    assert isinstance(response, httpx.Response)
    assert response.status_code == 200
    assert response.json()["bodyLength"] == 3
    assert response.json()["bodySha256"] == hashlib.sha256(b"abc").hexdigest()
    assert response.request.headers["transfer-encoding"] == "chunked"


def test_lb_request_does_not_follow_redirects(lb_target: LoopbackTarget) -> None:
    response = lb_target.lb_request(ENDPOINT, "GET", "/redirect")
    assert isinstance(response, httpx.Response)
    assert response.status_code == 307


def test_lb_request_connect_failure_is_recorded(
    target: LoopbackTarget, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A port that was free a moment ago: nothing listens, so the connection is refused.
    # (A bound socket that never listens can drop the SYN instead, timing out on macOS.)
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    monkeypatch.setattr(target, "base", f"http://127.0.0.1:{port}")
    assert target.lb_request(ENDPOINT, "GET", "/echo", timeout_s=2) == TransportFailure("connect")


def test_lb_request_dns_failure(target: LoopbackTarget, monkeypatch: pytest.MonkeyPatch) -> None:
    resolve = socket.getaddrinfo

    def local_resolve(host, *args, **kwargs):
        if host == "conformance.invalid":
            raise socket.gaierror(socket.EAI_NONAME, "name not found")
        return resolve(host, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", local_resolve)
    assert target.lb_request(ENDPOINT, "GET", "/echo", timeout_s=0.5) == TransportFailure("dns")


def test_lb_stream_cut_short_on_budget(lb_target: LoopbackTarget) -> None:
    assert lb_target.lb_stream(
        ENDPOINT, "GET", "/sleep?s=5", max_s=0.5, max_bytes=1024
    ) == TransportFailure("timeout")
    capture = lb_target.lb_stream(ENDPOINT, "GET", "/slow-body?s=5", max_s=0.5, max_bytes=1024)
    assert isinstance(capture, Capture)
    assert capture.status == 200
    assert capture.cut_short
    assert [line for _, line in capture.lines] == ['{"part": 1}']


def test_lb_stream_preserves_headers_on_protocol_error() -> None:
    class InterruptedBody(httpx.SyncByteStream):
        def __iter__(self) -> Iterator[bytes]:
            yield b"complete\npartial"
            raise httpx.RemoteProtocolError("connection closed during the response")

    transport = httpx.MockTransport(lambda _: httpx.Response(200, stream=InterruptedBody()))
    with httpx.Client(base_url="http://conformance.invalid", transport=transport) as client:
        target = EmulatorTarget(client)
        assert target.lb_request(ENDPOINT, "GET", "/echo") == TransportFailure("protocol")
        capture = target.lb_stream(ENDPOINT, "GET", "/echo", max_s=1, max_bytes=1024)
    assert isinstance(capture, Capture)
    assert capture.status == 200
    assert capture.cut_short
    assert [line for _, line in capture.lines] == ["complete"]


def test_lb_websocket_echo_subprotocol_close(lb_target: LoopbackTarget) -> None:
    capture = lb_target.lb_websocket(
        ENDPOINT, "/ws?close=4001", subprotocols=["conformance.v1"], send=["hi"], max_s=1
    )
    assert capture.accepted
    assert capture.handshake_status == 101
    assert capture.subprotocol == "conformance.v1"
    assert [(kind, length) for _, kind, length in capture.received] == [("text", 2)]
    assert capture.closed_by == "server"
    assert capture.close_code == 4001


def test_lb_websocket_refused(lb_target: LoopbackTarget) -> None:
    capture = lb_target.lb_websocket(ENDPOINT, "/ws?refuse=1", max_s=1)
    assert not capture.accepted
    assert capture.handshake_status == 403


def test_lb_websocket_does_not_follow_redirects(lb_target: LoopbackTarget) -> None:
    capture = lb_target.lb_websocket(ENDPOINT, "/redirect-ws", max_s=1)
    assert not capture.accepted
    assert capture.handshake_status == 307


def test_emulator_lb_transports_use_endpoint_prefix(lb_server: str) -> None:
    with httpx.Client(base_url=lb_server) as client:
        target = EmulatorTarget(client)
        assert target.lb_base(ENDPOINT) == f"{lb_server}/_lb/v1/{ENDPOINT}"
        response = target.lb_request(ENDPOINT, "GET", "/echo", headers={"Authorization": OMIT})
        assert isinstance(response, httpx.Response)
        assert response.json()["authScheme"] is None
        capture = target.lb_stream(ENDPOINT, "GET", "/sse?n=2&interval=0", max_s=1, max_bytes=1024)
        assert isinstance(capture, Capture)
        assert not capture.cut_short
        assert [line for _, line in capture.lines] == [
            'data: {"i": 0}',
            "",
            'data: {"i": 1}',
            "",
            "data: [DONE]",
            "",
        ]
        ws = target.lb_websocket(ENDPOINT, "/ws", send=[b"\x00\xff"], max_s=1)
        assert [(kind, length) for _, kind, length in ws.received] == [("binary", 2)]
        assert ws.closed_by == "client"
        assert ws.close_code == 1000


def test_real_lb_base_rejects_bad_ids(target: LoopbackTarget) -> None:
    assert RealTarget.lb_base(target, "sample123") == "https://sample123.api.runpod.ai"
    for invalid in ("short", "A23456", "abc-def", "abc123.other", "a" * 33, "abc123\n"):
        with pytest.raises(ValueError):
            RealTarget.lb_base(target, invalid)


def test_real_target_repr_hides_key(target: LoopbackTarget) -> None:
    assert repr(target) == "RealTarget()"
    assert "fixture-key" not in repr(target)


def test_lb_request_sends_repeated_headers_in_order(lb_target: LoopbackTarget) -> None:
    probe = "x-conformance-probe"
    response = lb_target.lb_request(
        ENDPOINT, "GET", "/echo", headers=[(probe, "p1"), (probe, "p2")]
    )
    assert isinstance(response, httpx.Response)
    echo = response.json()
    assert echo["probeHeaders"] == ["p1", "p2"]
    assert echo["authScheme"] == "bearer"


def test_lb_websocket_records_transport_failures(
    target: LoopbackTarget, monkeypatch: pytest.MonkeyPatch
) -> None:
    resolve = socket.getaddrinfo

    def local_resolve(host, *args, **kwargs):
        if host == "conformance.invalid":
            raise socket.gaierror(socket.EAI_NONAME, "name not found")
        return resolve(host, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", local_resolve)
    dns = target.lb_websocket(ENDPOINT, "/ws", max_s=1)
    assert (dns.accepted, dns.handshake_status, dns.transport) == (False, None, "dns")

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    target.base = f"http://127.0.0.1:{port}"
    refused = target.lb_websocket(ENDPOINT, "/ws", max_s=2)
    assert (refused.accepted, refused.transport) == (False, "connect")


def test_lb_stream_deadline_is_absolute_across_body_stall(lb_target: LoopbackTarget) -> None:
    release = threading.Event()
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen()

    def serve() -> None:
        conn, _ = listener.accept()
        with conn:
            conn.recv(65536)
            time.sleep(0.7)  # headers land late, so a per-read timeout outlives the budget
            conn.sendall(
                b"HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ntransfer-encoding: chunked\r\n\r\n"
                b"5\r\nhello\r\n"
            )
            release.wait(10)

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    lb_target.base = f"http://127.0.0.1:{listener.getsockname()[1]}"
    max_s = 1.0
    try:
        start = time.monotonic()
        capture = lb_target.lb_stream(ENDPOINT, "GET", "/stall", max_s=max_s, max_bytes=1024)
        took = time.monotonic() - start
    finally:
        release.set()
        thread.join(3)
        listener.close()
    assert isinstance(capture, Capture)
    assert capture.status == 200
    assert capture.cut_short
    assert capture.bytes_received == 5
    assert took < max_s + 0.5

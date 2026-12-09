"""Load-balanced WebSocket relay over real loopback connections."""

import asyncio
import logging
import os
import socket
from typing import Any

import httpx
import pytest
from starlette.responses import Response
from starlette.types import Message
from websockets.exceptions import ConnectionClosed, InvalidStatus
from websockets.sync.client import ClientConnection, connect

from serverless_emulator.lb import websocket
from serverless_emulator.lb.behaviors import LbBehavior
from serverless_emulator.lb.websocket import deny
from tests.jobs.test_routes import AUTH, ENDPOINT_BODY, Background, wait_until
from tests.lb.conftest import Lb, WsUpstream

WAIT_S = 5.0


def _connect(
    lb: Lb, path: str, headers: dict[str, str] | None = None, **kwargs: Any
) -> ClientConnection:
    return _connect_url(lb.ws_url(path), AUTH if headers is None else headers, **kwargs)


def _connect_url(url: str, headers: dict[str, str], **kwargs: Any) -> ClientConnection:
    kwargs.setdefault("open_timeout", WAIT_S)
    return connect(url, additional_headers=headers, proxy=None, close_timeout=WAIT_S, **kwargs)


def _refusal(lb: Lb, path: str, headers: dict[str, str] | None = None) -> InvalidStatus:
    with pytest.raises(InvalidStatus) as caught:
        _connect(lb, path, headers)
    return caught.value


def _echo(ws: ClientConnection, message: str | bytes) -> None:
    ws.send(message)
    assert ws.recv(timeout=WAIT_S) == message


def _close_code_after_echo(lb: Lb, path: str) -> int | None:
    with _connect(lb, path) as ws:
        _echo(ws, "once")
        with pytest.raises(ConnectionClosed) as caught:
            ws.recv(timeout=WAIT_S)
    rcvd = caught.value.rcvd
    return None if rcvd is None else rcvd.code


def _assert_nothing_leaked(lb: Lb) -> None:
    wait_until(lambda: not lb.state.lb._tracked)
    wait_until(lambda: all(worker.in_flight == 0 for worker in lb.state.lb.snapshot()))
    assert lb.state.lb.pending() == 0


def _entries(lb: Lb, count: int) -> list:
    wait_until(lambda: len(lb.state.lb.requests(lb.endpoint_id)) == count)
    return lb.state.lb.requests(lb.endpoint_id)


def _raw_upgrade(lb: Lb, path: str, extra_headers: str = "") -> socket.socket:
    """Send an upgrade request over a bare socket, which the test can drop at will.
    `extra_headers` is raw header lines, each ending in CRLF."""
    host, port = lb.base_url.removeprefix("http://").split(":")
    sock = socket.create_connection((host, int(port)), timeout=WAIT_S)
    sock.sendall(
        (
            f"GET /_lb/v1/{lb.endpoint_id}{path} HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            "Authorization: Bearer test\r\n"
            f"{extra_headers}\r\n"
        ).encode()
    )
    return sock


def _read_head(sock: socket.socket) -> bytes:
    received = b""
    while b"\r\n\r\n" not in received:
        chunk = sock.recv(65536)
        assert chunk, received
        received += chunk
    return received.partition(b"\r\n\r\n")[0]


def test_ws_echo_text_and_binary(lb_ws: Lb) -> None:
    with _connect(lb_ws, "/ws?x=1&x=2") as ws:
        _echo(ws, "hello")
        _echo(ws, b"\x00binary\xff")
        assert ws.response is not None
        assert ws.response.headers["x-runpod-worker-id"] == "worker-1"
    assert lb_ws.ws_worker.only_connection().target == "/ws?x=1&x=2"
    [entry] = _entries(lb_ws, 1)
    assert (entry.method, entry.path, entry.status, entry.response_length) == ("GET", "/ws", 101, 0)
    assert (entry.behavior, entry.worker_id, entry.outcome) == ("external", "worker-1", "completed")


def _values(headers: list[tuple[str, str]], name: str) -> list[str]:
    return [value for key, value in headers if key.lower() == name]


def test_ws_forwarded_headers(lb_ws: Lb) -> None:
    headers = {**AUTH, "Sec-WebSocket-Client-Only": "from-client", "X-Repeat": "kept"}
    with _connect(lb_ws, "/ws", headers) as ws:
        _echo(ws, "x")
        assert ws.request is not None
        client_key = ws.request.headers["Sec-WebSocket-Key"]
    forwarded = lb_ws.ws_worker.only_connection().headers
    emulator_host = lb_ws.base_url.removeprefix("http://")
    worker_host = lb_ws.ws_worker.base_url.removeprefix("http://")
    assert _values(forwarded, "authorization") == []
    assert _values(forwarded, "host") == [worker_host]  # written by the upstream client
    assert _values(forwarded, "sec-websocket-client-only") == []
    assert client_key not in _values(forwarded, "sec-websocket-key")
    assert _values(forwarded, "x-repeat") == ["kept"]
    assert _values(forwarded, "x-forwarded-for") == ["127.0.0.1"]
    assert _values(forwarded, "x-forwarded-host") == [emulator_host]
    assert _values(forwarded, "x-forwarded-proto") == ["http"]


def test_ws_subprotocol_carried(lb_ws: Lb) -> None:
    with _connect(lb_ws, "/ws", subprotocols=["other", "conformance.v1"]) as ws:
        assert ws.subprotocol == "conformance.v1"
    with _connect(lb_ws, "/ws") as ws:
        assert ws.subprotocol is None


def test_ws_empty_subprotocol_offer_is_ignored(lb_ws: Lb) -> None:
    # The handshake parser accepts a trailing comma; uvicorn passes the empty item on.
    offer = "Sec-WebSocket-Protocol: conformance.v1,\r\n"
    with _raw_upgrade(lb_ws, "/ws", offer) as sock:
        head = _read_head(sock).decode()
    assert head.split("\r\n")[0].endswith(" 101 Switching Protocols"), head
    assert "sec-websocket-protocol: conformance.v1" in head.lower(), head


def test_ws_refused_is_403(lb_ws: Lb) -> None:
    refusal = _refusal(lb_ws, "/refuse")
    assert refusal.response.status_code == 403
    [entry] = _entries(lb_ws, 1)
    assert (entry.status, entry.outcome) == (403, "completed")


def test_ws_refusal_relays_status_body_headers(lb_ws: Lb) -> None:
    response = _refusal(lb_ws, "/deny-teapot").response
    assert response.status_code == 418
    assert response.body == b"no"
    assert response.headers.get_all("x-a") == ["1", "2"]
    assert response.headers["x-runpod-worker-id"] == "worker-1"
    [entry] = _entries(lb_ws, 1)
    assert (entry.status, entry.response_length) == (418, 2)


def test_ws_redirect_not_followed(lb_ws: Lb) -> None:
    # A bare socket: the websockets clients would follow the relayed redirect themselves.
    with _raw_upgrade(lb_ws, "/redirect") as sock:
        head = _read_head(sock)
    assert head.startswith(b"HTTP/1.1 302"), head
    assert b"\r\nlocation: ws://127.0.0.1:" in head.lower()
    assert lb_ws.ws_worker.redirect_hits == []


def test_ws_server_close_code_reaches_client(lb_ws: Lb) -> None:
    assert _close_code_after_echo(lb_ws, "/close?code=4001") == 4001


def test_ws_server_normal_close(lb_ws: Lb) -> None:
    assert _close_code_after_echo(lb_ws, "/close?code=1000") == 1000


def test_ws_upstream_empty_close_is_1000(lb_ws: Lb) -> None:
    assert _close_code_after_echo(lb_ws, "/empty-close") == 1000


def test_ws_upstream_abort_is_1011(lb_ws: Lb) -> None:
    assert _close_code_after_echo(lb_ws, "/abort") == 1011


def test_ws_client_close_code_reaches_upstream(lb_ws: Lb) -> None:
    with _connect(lb_ws, "/ws") as ws:
        _echo(ws, "x")
        ws.close(4002)
    record = lb_ws.ws_worker.only_connection()
    assert record.closed.wait(WAIT_S)
    assert record.close_code == 4002


def test_ws_session_holds_worker_slot(lb_ws: Lb) -> None:
    lb = lb_ws
    with _connect(lb, "/ws") as ws:
        _echo(ws, "x")

        def plain() -> httpx.Response:
            with httpx.Client(trust_env=False, headers=AUTH, timeout=WAIT_S) as client:
                return client.get(lb.url("/plain"))

        request = Background(plain)
        wait_until(lambda: lb.state.lb.pending() == 1)
        assert not request.done
    response = request.join()
    assert response.status_code == 200, response.text
    assert response.text == "plain"
    wait_until(lambda: lb.in_flight() == 0)
    session = next(entry for entry in _entries(lb, 2) if entry.status == 101)
    assert (session.method, session.outcome) == ("GET", "completed")


def test_ws_no_deadline_after_accept(lb_ws: Lb) -> None:
    with _connect(lb_ws, "/ws") as ws:
        _echo(ws, "before")
        assert lb_ws.state.lb.pending() == 0
        lb_ws.state.scheduler.advance(400_000)
        _echo(ws, "after")


def test_ws_handshake_deadline_is_504(lb_ws: Lb) -> None:
    lb = lb_ws
    attempt = Background(lambda: _refusal(lb, "/gate"))
    assert lb.ws_worker.gate_reached.wait(WAIT_S)
    assert lb.state.lb.pending() == 1  # the armed processing deadline
    lb.state.scheduler.advance(330_000)
    response = attempt.join().response
    lb.ws_worker.gate.set()
    assert response.status_code == 504
    assert response.headers["content-type"].startswith("text/html")
    assert "x-runpod-worker-id" not in response.headers
    [entry] = _entries(lb, 1)
    assert (entry.status, entry.outcome) == (504, "timeout")
    _assert_nothing_leaked(lb)


def _pause(lb: Lb) -> str:
    with httpx.Client(trust_env=False, headers=AUTH) as client:
        response = client.patch(
            f"{lb.base_url}/v2/serverless/{lb.endpoint_id}", json={"workers": {"max": 0}}
        )
    assert response.status_code == 200, response.text
    return lb.ws_url("/ws")


def _queue_endpoint(lb: Lb) -> str:
    with httpx.Client(trust_env=False, headers=AUTH) as client:
        response = client.post(f"{lb.base_url}/v2/serverless", json=ENDPOINT_BODY)
    assert response.status_code == 201, response.text
    return f"{lb.base_url}/_lb/v1/{response.json()['id']}/ws".replace("http://", "ws://", 1)


@pytest.mark.parametrize(
    ("case", "status"), [("no-auth", 401), ("unknown", 404), ("queue", 400), ("paused", 409)]
)
def test_ws_rejections_before_upgrade(lb_ws: Lb, case: str, status: int) -> None:
    lb = lb_ws
    lb.state.lb.queue_behaviors(lb.endpoint_id, [LbBehavior(status=418)])
    headers = AUTH
    if case == "no-auth":
        url, headers = lb.ws_url("/ws"), {}
    elif case == "unknown":
        url = f"{lb.base_url}/_lb/v1/not-an-endpoint/ws".replace("http://", "ws://", 1)
    elif case == "queue":
        url = _queue_endpoint(lb)
    else:
        url = _pause(lb)
    with pytest.raises(InvalidStatus) as caught:
        _connect_url(url, headers)
    response = caught.value.response
    assert response.status_code == status
    assert response.headers["content-type"] == "application/problem+json"
    assert "x-runpod-worker-id" not in response.headers
    assert lb.ws_worker.connections == []
    if case == "no-auth":
        # The rejection consumed nothing: the queued script answers the next upgrade.
        assert _refusal(lb, "/ws").response.status_code == 418


def test_ws_denial_without_extension_is_403() -> None:
    sent: list[Message] = []

    async def send(message: Message) -> None:
        sent.append(message)

    result = asyncio.run(deny({"type": "websocket"}, send, Response("no", status_code=418)))
    assert result == (403, 0)
    assert sent == [{"type": "websocket.close", "code": 1008}]


def test_ws_scripted_behavior_refuses_upgrade(lb_ws: Lb) -> None:
    lb_ws.state.lb.queue_behaviors(lb_ws.endpoint_id, [LbBehavior(status=418)])
    response = _refusal(lb_ws, "/ws").response
    assert response.status_code == 418
    assert "x-runpod-worker-id" in response.headers
    assert lb_ws.ws_worker.connections == []
    [entry] = _entries(lb_ws, 1)
    assert (entry.status, entry.behavior, entry.outcome) == (418, "scripted", "completed")


def test_ws_dead_data_port_is_502(lb_ws: Lb) -> None:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        dead_port = sock.getsockname()[1]
    lb_ws.register(f"http://127.0.0.1:{dead_port}", max_concurrency=1)
    response = _refusal(lb_ws, "/ws").response
    assert response.status_code == 502
    assert response.headers["content-type"].startswith("text/html")
    assert "x-runpod-worker-id" not in response.headers
    [entry] = _entries(lb_ws, 1)
    assert (entry.status, entry.outcome) == (502, "bad_gateway")
    _assert_nothing_leaked(lb_ws)


def test_ws_client_leaves_while_waiting(lb_ws: Lb) -> None:
    lb = lb_ws
    assert lb.state.lb.remove(lb.endpoint_id, "worker-1")

    def give_up() -> None:
        with pytest.raises(TimeoutError):
            _connect(lb, "/ws", open_timeout=1)

    attempt = Background(give_up)
    wait_until(lambda: lb.state.lb.pending() == 1)
    attempt.join()
    wait_until(lambda: lb.state.lb.pending() == 0)
    lb.register(max_concurrency=1)
    assert lb.in_flight() == 0
    assert lb.ws_worker.connections == []


def test_ws_client_leaves_during_handshake(lb_ws: Lb) -> None:
    lb = lb_ws
    with _raw_upgrade(lb, "/gate"):
        assert lb.ws_worker.gate_reached.wait(WAIT_S)
    record = lb.ws_worker.only_connection()
    lb.ws_worker.gate.set()
    assert record.closed.wait(WAIT_S)
    wait_until(lambda: lb.in_flight() == 0)
    [entry] = _entries(lb, 1)
    assert (entry.status, entry.outcome) == (None, "client_disconnect")
    _assert_nothing_leaked(lb)


def _assert_session_ended_with_1001(lb: Lb, ws: ClientConnection) -> None:
    with pytest.raises(ConnectionClosed) as caught:
        ws.recv(timeout=WAIT_S)
    assert caught.value.rcvd is not None
    assert caught.value.rcvd.code == 1001
    assert lb.ws_worker.only_connection().closed.wait(WAIT_S)
    _assert_nothing_leaked(lb)


def test_ws_client_leaving_frees_a_stalled_worker(lb_ws: Lb) -> None:
    # The worker stops reading, so the relay's writes to it block; the client's leaving
    # must still end the session and free the worker slot.
    lb = lb_ws
    # 48 MiB, incompressible (the relay's leg negotiates permessage-deflate): more than
    # socket buffers and the worker's queue hold, while what is left over fits the outbox.
    chunk = os.urandom(8 * 1024 * 1024)

    def flood_then_leave() -> None:
        with _connect(lb, "/stall", compression=None) as ws:
            for _ in range(6):
                ws.send(chunk)

    Background(flood_then_leave).join(WAIT_S)
    _assert_nothing_leaked(lb)  # while the worker is still not reading
    [entry] = _entries(lb, 1)
    assert (entry.status, entry.outcome) == (101, "completed")
    lb.ws_worker.gate.set()
    assert lb.ws_worker.only_connection().closed.wait(WAIT_S)


def test_ws_session_ends_on_endpoint_delete(lb_ws: Lb) -> None:
    with _connect(lb_ws, "/ws") as ws:
        _echo(ws, "x")
        with httpx.Client(trust_env=False, headers=AUTH) as client:
            deleted = client.delete(f"{lb_ws.base_url}/v2/serverless/{lb_ws.endpoint_id}")
        assert deleted.status_code == 204, deleted.text
        _assert_session_ended_with_1001(lb_ws, ws)


def test_ws_session_ends_on_reset(lb_ws: Lb) -> None:
    with _connect(lb_ws, "/ws") as ws:
        _echo(ws, "x")
        lb_ws.state.lb.reset()
        _assert_session_ended_with_1001(lb_ws, ws)


def test_ws_session_outlives_platform_shutdown(lb_ws: Lb) -> None:
    # uvicorn, not the platform, closes sessions open at process shutdown (with 1012).
    with _connect(lb_ws, "/ws") as ws:
        _echo(ws, "before")
        lb_ws.state.lb.shutdown()
        _echo(ws, "after")
    [entry] = _entries(lb_ws, 1)
    assert (entry.status, entry.outcome) == (101, "completed")


def test_ws_strict_affinity(lb_ws_two_workers: tuple[Lb, WsUpstream]) -> None:
    lb, second = lb_ws_two_workers
    headers = {**AUTH, "X-Runpod-Worker-Id": "strict worker-2"}
    with _connect(lb, "/ws", headers) as ws:
        assert ws.response is not None
        assert ws.response.status_code == 101
        assert ws.response.headers["x-runpod-worker-id"] == "worker-2"
        _echo(ws, "pinned")
    assert second.only_connection().path == "/ws"
    assert lb.ws_worker.connections == []


def test_ws_query_values_not_logged(lb_ws: Lb, caplog: pytest.LogCaptureFixture) -> None:
    logger = logging.getLogger("uvicorn.error")
    caplog.set_level(logging.INFO, logger="uvicorn.error")
    # uvicorn's loggers do not propagate to the root logger, where caplog listens.
    logger.addHandler(caplog.handler)
    try:
        with _connect(lb_ws, "/ws?token=SYNTHETIC-SECRET") as ws:
            _echo(ws, "x")
        assert _refusal(lb_ws, "/refuse?token=SYNTHETIC-SECRET").response.status_code == 403
    finally:
        logger.removeHandler(caplog.handler)
    messages = [record.getMessage() for record in caplog.records]
    websocket_lines = [message for message in messages if '"WebSocket ' in message]
    assert any(f"/_lb/v1/{lb_ws.endpoint_id}/ws" in line for line in websocket_lines), messages
    assert any(f"/_lb/v1/{lb_ws.endpoint_id}/refuse" in line for line in websocket_lines)
    assert not [message for message in messages if "SYNTHETIC-SECRET" in message]


def test_ws_fragment_in_target_is_502_and_not_logged(
    lb_ws: Lb, caplog: pytest.LogCaptureFixture
) -> None:
    # uvicorn keeps a `#` in the request target, which makes the upstream URI invalid.
    logger = logging.getLogger("uvicorn.error")
    caplog.set_level(logging.INFO, logger="uvicorn.error")
    logger.addHandler(caplog.handler)
    try:
        with _raw_upgrade(lb_ws, "/ws?token=SYNTHETIC-SECRET#frag") as sock:
            head = _read_head(sock)
        [entry] = _entries(lb_ws, 1)
    finally:
        logger.removeHandler(caplog.handler)
    assert head.split(b"\r\n")[0].endswith(b" 502 Bad Gateway"), head
    assert (entry.status, entry.outcome) == (502, "bad_gateway")
    formatter = logging.Formatter()
    logged = [formatter.format(record) for record in caplog.records]
    assert not [line for line in logged if "SYNTHETIC-SECRET" in line], logged
    _assert_nothing_leaked(lb_ws)


def test_ws_cleanup_survives_failing_pump(lb_ws: Lb, monkeypatch: pytest.MonkeyPatch) -> None:
    async def failing_pump(*_args: object) -> None:
        raise RuntimeError("pump failed")

    monkeypatch.setattr(websocket, "_client_to_upstream", failing_pump)
    with _connect(lb_ws, "/ws") as ws, pytest.raises(ConnectionClosed):
        ws.recv(timeout=WAIT_S)
    assert lb_ws.ws_worker.only_connection().closed.wait(WAIT_S)
    _assert_nothing_leaked(lb_ws)
    [entry] = _entries(lb_ws, 1)  # the 101 was sent before the relay failed
    assert (entry.status, entry.outcome) == (101, "bad_gateway")

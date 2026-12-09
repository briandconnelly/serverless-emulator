"""Exercise the load-balanced probe worker without a live platform."""

import hashlib
import re
import socket
import threading
import time
from typing import Any, cast

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.types import ASGIApp
from starlette.websockets import WebSocketDisconnect

from conformance.lb_handler import __main__ as handler_main
from conformance.lb_handler.__main__ import build_servers, serve
from conformance.lb_handler.app import create_app


@pytest.fixture
def client() -> TestClient:
    return TestClient(create_app())


def test_time_scale_scales_sleeps_and_init_seconds() -> None:
    server = build_servers(
        {"PORT": "8000", "TIME_SCALE": "0.01", "INIT_SECONDS": "20"},
        host="127.0.0.1",
    )[0]
    with TestClient(cast(ASGIApp, server.config.app)) as scaled:
        assert scaled.get("/ping").status_code == 204  # INIT_SECONDS 20 -> 0.2 s
        started = time.monotonic()
        response = scaled.get("/sleep?s=1")
        assert response.status_code == 200
        assert response.json() == {"slept": 1.0}
        assert time.monotonic() - started < 0.5
        time.sleep(0.25)
        assert scaled.get("/ping").status_code == 200


def test_ping_is_204_until_init_then_200() -> None:
    now = 10.0
    client = TestClient(create_app(init_seconds=5, clock=lambda: now))
    response = client.get("/ping")
    assert response.status_code == 204
    assert response.content == b""
    now = 15.0
    response = client.get("/ping")
    assert response.status_code == 200
    assert response.json() == {"status": "healthy"}


def test_ping_status_switch(client: TestClient) -> None:
    assert client.post("/control/ping-status?code=503").status_code == 200
    assert client.get("/ping").status_code == 503
    assert client.post("/control/ping-status?code=200").status_code == 200
    assert client.get("/ping").json() == {"status": "healthy"}


def test_custom_health_path() -> None:
    client = TestClient(create_app(health_path="/healthz"))
    assert client.get("/healthz").status_code == 200
    assert client.get("/ping").status_code == 404


def test_echo_reports_raw_target_and_repeats(client: TestClient) -> None:
    response = client.get(
        "/echo/a%2Fb?x=1&x=2",
        headers=[("X-Conformance-Probe", "p1"), ("x-conformance-probe", "p2")],
    )
    assert response.status_code == 200
    body = response.json()
    assert body["method"] == "GET"
    assert body["rawPath"] == "/echo/a%2Fb?x=1&x=2"
    assert body["queryNames"] == ["x", "x"]
    assert body["headerNames"][-2:] == ["x-conformance-probe", "x-conformance-probe"]
    assert body["probeHeaders"] == ["p1", "p2"]
    marker = client.get("/whoami").json()["worker"]
    assert body["worker"] == marker
    assert re.fullmatch("[0-9a-f]{8}", marker)


def test_apps_have_distinct_markers() -> None:
    # Replay runs several workers in one process; each must answer as itself.
    first = TestClient(create_app()).get("/whoami").json()["worker"]
    second = TestClient(create_app()).get("/whoami").json()["worker"]
    assert first != second
    assert TestClient(create_app(marker="m1")).get("/echo").json()["worker"] == "m1"


def test_build_servers_share_one_marker(monkeypatch: pytest.MonkeyPatch) -> None:
    markers: list[str | None] = []

    def recording_create_app(*, marker: str | None = None, **kwargs: Any) -> FastAPI:
        markers.append(marker)
        return create_app(marker=marker, **kwargs)

    monkeypatch.setattr(handler_main, "create_app", recording_create_app)
    env = {"PORT": "8000", "PORT_HEALTH": "8001"}
    servers = build_servers(env, host="127.0.0.1")
    assert len(servers) == 2
    assert markers and markers[0] is not None and set(markers) == {markers[0]}
    with TestClient(cast(ASGIApp, servers[0].config.app)) as data:
        assert data.get("/whoami").json()["worker"] == markers[0]
    build_servers(env, host="127.0.0.1")
    assert markers[-1] != markers[0]  # a fresh marker per call


@pytest.mark.parametrize(
    ("authorization", "scheme"), [("Bearer fixture", "bearer"), ("fixture", "bare"), (None, None)]
)
def test_echo_auth_scheme(
    client: TestClient, authorization: str | None, scheme: str | None
) -> None:
    headers = {} if authorization is None else {"Authorization": authorization}
    assert client.get("/echo", headers=headers).json()["authScheme"] == scheme


def test_echo_head_has_no_body(client: TestClient) -> None:
    response = client.head("/echo")
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.content == b""


def test_echo_body_hash(client: TestClient) -> None:
    body = client.post("/echo", content=b"abc").json()
    assert body["bodyLength"] == 3
    assert body["bodySha256"] == hashlib.sha256(b"abc").hexdigest()


def test_status_passthrough(client: TestClient) -> None:
    response = client.get("/status/418")
    assert response.status_code == 418
    assert response.json() == {"status": 418}
    for code in (204, 304):
        response = client.get(f"/status/{code}")
        assert response.status_code == code
        assert response.content == b""


def test_cookies_two_headers(client: TestClient) -> None:
    response = client.get("/cookies")
    assert response.status_code == 200
    assert response.headers.get_list("set-cookie") == ["a=1", "b=2"]


def test_gzip_decodes(client: TestClient) -> None:
    response = client.get("/gzip")
    assert response.headers["content-encoding"] == "gzip"
    assert response.json() == {"gzip": True}


def test_big_size(client: TestClient) -> None:
    response = client.get("/big?mb=1")
    assert response.headers["content-type"] == "application/octet-stream"
    assert response.content == b"a" * 1048576


def test_websocket_echo_and_subprotocol(client: TestClient) -> None:
    with client.websocket_connect("/ws", subprotocols=["other", "conformance.v1"]) as ws:
        assert ws.accepted_subprotocol == "conformance.v1"
        ws.send_text("hello")
        assert ws.receive_text() == "hello"
        ws.send_bytes(b"\x00\xff")
        assert ws.receive_bytes() == b"\x00\xff"


def test_websocket_refuse(client: TestClient) -> None:
    with pytest.raises(WebSocketDisconnect) as raised, client.websocket_connect("/ws?refuse=1"):
        pytest.fail("the handshake was accepted")
    assert raised.value.code == 1008


def test_websocket_close_code(client: TestClient) -> None:
    with client.websocket_connect("/ws?close=4001") as ws:
        ws.send_text("hello")
        assert ws.receive_text() == "hello"
        with pytest.raises(WebSocketDisconnect) as raised:
            ws.receive_text()
    assert raised.value.code == 4001


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _get(port: int, path: str) -> int | None:
    """The status of `GET path` on loopback `port`, or None if the connection fails."""
    try:
        return httpx.get(f"http://127.0.0.1:{port}{path}", timeout=2).status_code
    except httpx.TransportError:
        return None


def _serve_in_background(env: dict[str, str], ready_port: int) -> None:
    threading.Thread(target=serve, args=(env,), daemon=True).start()
    deadline = time.monotonic() + 10
    while _get(ready_port, "/ping") != 200:
        assert time.monotonic() < deadline, "handler did not start"
        time.sleep(0.05)


def test_main_serves_both_ports() -> None:
    port, health_port = _free_port(), _free_port()
    _serve_in_background({"PORT": str(port), "PORT_HEALTH": str(health_port)}, health_port)
    assert _get(port, "/ping") == 200
    assert _get(port, "/echo") == 200
    assert _get(health_port, "/echo") == 404


def test_data_port_disabled() -> None:
    port, health_port = _free_port(), _free_port()
    env = {"PORT": str(port), "PORT_HEALTH": str(health_port), "DATA_PORT_DISABLED": "1"}
    _serve_in_background(env, health_port)
    assert _get(port, "/echo") is None

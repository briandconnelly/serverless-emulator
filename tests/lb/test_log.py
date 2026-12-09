"""Per-endpoint request logs for load-balanced ingress."""

import dataclasses
import json
import logging
import socket

import httpx
import pytest
from fastapi.testclient import TestClient

from serverless_emulator.app import create_control_app
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.lb.behaviors import LbBehavior
from serverless_emulator.lb.log import LbAccessFilter, RequestEntry, auth_scheme
from tests.jobs.test_routes import AUTH, Background, wait_until
from tests.lb.conftest import Lb

CONTROL_HEADERS = {"X-Emulator-Control-Token": "control"}


def _client(lb: Lb, **kwargs) -> httpx.Client:
    headers = kwargs.pop("headers", AUTH)
    kwargs.setdefault("timeout", 5)
    return httpx.Client(trust_env=False, headers=headers, **kwargs)


def _entry(endpoint_id: str, **changes: object) -> RequestEntry:
    entry = RequestEntry(
        endpoint_id=endpoint_id,
        at=0,
        method="GET",
        path="/",
        query_names=[],
        header_names=[],
        auth_scheme=None,
        body_length=0,
        behavior=None,
        worker_id=None,
        status=200,
        response_length=0,
        outcome="completed",
        duration_ms=0,
    )
    return dataclasses.replace(entry, **changes)


def _requests(lb: Lb) -> list[dict[str, object]]:
    return [entry.to_json() for entry in lb.state.lb.requests(lb.endpoint_id)]


def test_completed_external_records_metadata_without_values(lb: Lb) -> None:
    secret = "[redacted: secret value]"
    body = f"body {secret}".encode()
    with httpx.Client(trust_env=False, timeout=5) as client:
        response = client.post(
            lb.url(f"/echo/a%20b%2Fc?first={secret}&first=2&empty=&flag"),
            content=body,
            headers=[
                (b"Authorization", b"Bearer test"),
                (b"X-Mixed-Case", secret.encode()),
                (b"X-Repeat", b"one"),
                (b"X-Repeat", b"two"),
            ],
        )
    assert response.status_code == 200
    wait_until(lambda: len(_requests(lb)) == 1)
    entries = _requests(lb)
    assert len(entries) == 1
    entry = entries[0]
    assert set(entry) == {
        "at",
        "method",
        "path",
        "queryNames",
        "headerNames",
        "authScheme",
        "bodyLength",
        "behavior",
        "workerId",
        "status",
        "responseLength",
        "outcome",
        "durationMs",
    }
    assert isinstance(entry["at"], int)
    assert isinstance(entry["durationMs"], int)
    assert entry["method"] == "POST"
    assert entry["path"] == "/echo/a%20b%2Fc"
    assert entry["queryNames"] == ["first", "first", "empty", "flag"]
    header_names = entry["headerNames"]
    assert isinstance(header_names, list)
    custom_header = header_names.index("x-mixed-case")
    assert header_names[custom_header - 1 : custom_header + 3] == [
        "authorization",
        "x-mixed-case",
        "x-repeat",
        "x-repeat",
    ]
    assert entry["authScheme"] == "bearer"
    assert entry["bodyLength"] == len(body)
    assert entry["behavior"] == "external"
    assert entry["workerId"] == "worker-1"
    assert entry["status"] == 200
    assert entry["responseLength"] == len(response.content)
    assert entry["outcome"] == "completed"
    assert secret not in json.dumps(entries)


def test_auth_scheme_bearer_bare_and_absent(lb_auth: Lb) -> None:
    with _client(lb_auth) as client:
        assert (
            client.get(lb_auth.url(), headers={"Authorization": "Bearer test"}).status_code == 200
        )
        assert client.get(lb_auth.url(), headers={"Authorization": "test"}).status_code == 200
        assert client.get(lb_auth.url(), headers={"Authorization": ""}).status_code == 401
    with httpx.Client(trust_env=False) as client:
        assert client.get(lb_auth.url()).status_code == 401
    wait_until(lambda: len(_requests(lb_auth)) == 4)
    # Entries are appended as requests end, and a relayed request can end after the client
    # has its response, so the order is not the send order.
    seen = sorted((str(entry["authScheme"]), entry["outcome"]) for entry in _requests(lb_auth))
    assert seen == [
        ("None", "rejected"),
        ("bare", "completed"),
        ("bare", "rejected"),
        ("bearer", "completed"),
    ]
    assert auth_scheme(None) is None
    assert auth_scheme("bearer key") == "bearer"
    assert auth_scheme("BEARER key") == "bearer"
    assert auth_scheme("key") == "bare"


def test_completed_scripted(lb_manual: Lb) -> None:
    lb_manual.state.lb.queue_behaviors(
        lb_manual.endpoint_id,
        [LbBehavior(status=201, body="scripted response", workerId="script-worker")],
    )
    with _client(lb_manual) as client:
        response = client.get(lb_manual.url())
    assert response.status_code == 201
    wait_until(lambda: len(_requests(lb_manual)) == 1)
    entry = _requests(lb_manual)[0]
    assert entry["behavior"] == "scripted"
    assert entry["workerId"] == "script-worker"
    assert entry["status"] == 201
    assert entry["responseLength"] == len(response.content)
    assert entry["outcome"] == "completed"


def test_rejected_401_403_and_409(lb_auth: Lb) -> None:
    with httpx.Client(trust_env=False) as client:
        assert client.get(lb_auth.url()).status_code == 401
    with _client(lb_auth) as client:
        assert client.patch(lb_auth.url()).status_code == 403
        paused = client.patch(
            f"{lb_auth.base_url}/v2/serverless/{lb_auth.endpoint_id}",
            json={"workers": {"max": 0}},
            headers={"Authorization": "Bearer test"},
        )
        assert paused.status_code == 200
        assert client.get(lb_auth.url()).status_code == 409
    wait_until(lambda: len(_requests(lb_auth)) == 3)
    entries = _requests(lb_auth)
    assert [entry["outcome"] for entry in entries] == ["rejected"] * 3
    assert [entry["status"] for entry in entries] == [401, 403, 409]
    assert all(entry["behavior"] is None for entry in entries)
    assert all(entry["workerId"] is None for entry in entries)


def test_rejected_unknown_endpoint_is_not_logged(lb_auth: Lb) -> None:
    with httpx.Client(trust_env=False) as client:
        response = client.get(f"{lb_auth.base_url}/_lb/v1/missing/path")
    assert response.status_code == 401
    assert _requests(lb_auth) == []
    assert lb_auth.state.lb.requests("missing") == []


def test_scripted_delay_timeout(lb_manual: Lb) -> None:
    lb_manual.state.lb.queue_behaviors(
        lb_manual.endpoint_id, [LbBehavior(delayMs=301, body="too late")]
    )
    with _client(lb_manual) as client:
        request = Background(lambda: client.get(lb_manual.url()))
        wait_until(lambda: lb_manual.state.lb.pending() == 1)
        lb_manual.state.scheduler.advance(300)
        response = request.join()
    assert response.status_code == 504
    wait_until(lambda: len(_requests(lb_manual)) == 1)
    entry = _requests(lb_manual)[0]
    assert entry["outcome"] == "timeout"
    assert entry["status"] == 504
    assert entry["behavior"] is None
    assert entry["workerId"] is None
    assert entry["durationMs"] == 300


def test_bad_gateway_before_response_headers(lb: Lb) -> None:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    lb.register(f"http://127.0.0.1:{port}")
    with _client(lb) as client:
        response = client.get(lb.url("/echo"))
    assert response.status_code == 502
    wait_until(lambda: len(_requests(lb)) == 1)
    entry = _requests(lb)[0]
    assert entry["outcome"] == "bad_gateway"
    assert entry["status"] == 502
    assert entry["behavior"] == "external"
    assert entry["workerId"] == "worker-1"
    assert entry["responseLength"] == len(response.content)


def test_bad_gateway_after_response_headers(lb: Lb) -> None:
    with _client(lb) as client:
        with client.stream("GET", lb.url("/break")) as response:
            assert response.status_code == 200
            with pytest.raises(httpx.RemoteProtocolError):
                b"".join(response.iter_raw())
    wait_until(lambda: len(_requests(lb)) == 1)
    entry = _requests(lb)[0]
    assert entry["outcome"] == "bad_gateway"
    assert entry["status"] == 200
    assert entry["responseLength"] == len(b"first")


def test_client_disconnect_while_waiting_for_lease(lb_manual: Lb) -> None:
    def give_up() -> None:
        with _client(lb_manual, timeout=0.2) as client:
            with pytest.raises(httpx.TimeoutException):
                client.get(lb_manual.url("/echo"))

    request = Background(give_up)
    wait_until(lambda: lb_manual.state.lb.pending() == 1)
    request.join()
    wait_until(lambda: len(_requests(lb_manual)) == 1)
    entry = _requests(lb_manual)[0]
    assert entry["outcome"] == "client_disconnect"
    assert entry["status"] is None
    assert entry["responseLength"] is None
    assert entry["bodyLength"] == 0


def test_reset_while_waiting_is_no_workers(lb_manual: Lb) -> None:
    with _client(lb_manual) as client:
        request = Background(lambda: client.get(lb_manual.url("/echo")))
        wait_until(lambda: lb_manual.state.lb.pending() == 1)
        lb_manual.state.lb.reset()
        response = request.join()
    assert response.status_code == 503
    wait_until(lambda: len(_requests(lb_manual)) == 1)
    entry = _requests(lb_manual)[0]
    assert entry["outcome"] == "no_workers"
    assert entry["status"] == 503


def test_control_route_returns_oldest_first_and_unknown_is_404(lb: Lb) -> None:
    with _client(lb) as client:
        assert client.get(lb.url("/first")).status_code == 200
        assert client.get(lb.url("/second")).status_code == 200
    wait_until(lambda: len(_requests(lb)) == 2)
    control = TestClient(
        create_control_app(EmulatorConfig(control_token="control"), lb.state),
        headers=CONTROL_HEADERS,
    )
    response = control.get(f"/_emulator/v1/endpoints/{lb.endpoint_id}/lb/requests")
    assert response.status_code == 200, response.text
    assert response.json() == {"requests": _requests(lb)}
    assert [entry["path"] for entry in response.json()["requests"]] == ["/first", "/second"]
    missing = control.get("/_emulator/v1/endpoints/missing/lb/requests")
    assert missing.status_code == 404


def test_request_log_is_bounded_at_one_thousand(lb: Lb) -> None:
    for index in range(1001):
        lb.state.lb.log_request(_entry(lb.endpoint_id, at=index))
    entries = lb.state.lb.requests(lb.endpoint_id)
    assert len(entries) == 1000
    assert entries[0].at == 1
    assert entries[-1].at == 1000


def test_reset_and_endpoint_delete_clear_request_log(lb: Lb) -> None:
    lb.state.lb.log_request(_entry(lb.endpoint_id))
    lb.state.lb.reset()
    assert lb.state.lb.requests(lb.endpoint_id) == []

    lb.state.lb.log_request(_entry(lb.endpoint_id))
    with _client(lb) as client:
        response = client.delete(f"{lb.base_url}/v2/serverless/{lb.endpoint_id}", headers=AUTH)
    assert response.status_code == 204
    assert lb.state.lb.requests(lb.endpoint_id) == []


def test_access_filter_removes_only_lb_query_strings() -> None:
    access_filter = LbAccessFilter()

    def record(path: str) -> logging.LogRecord:
        return logging.LogRecord(
            "uvicorn.access",
            logging.INFO,
            __file__,
            1,
            '%s - "%s %s HTTP/%s" %d',
            ("127.0.0.1:1234", "GET", path, "1.1", 200),
            None,
        )

    lb_record = record("/_lb/v1/e/x?secret=1")
    assert access_filter.filter(lb_record)
    assert "secret" not in lb_record.getMessage()
    assert "/_lb/v1/e/x" in lb_record.getMessage()

    other_record = record("/v2/serverless?secret=1")
    assert access_filter.filter(other_record)
    assert "/v2/serverless?secret=1" in other_record.getMessage()

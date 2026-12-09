"""Load-balanced ingress and relay over real loopback HTTP connections."""

import hashlib
import json
import socket
import time

import httpx
import pytest

from serverless_emulator.lb.behaviors import LbBehavior
from tests.jobs.test_routes import AUTH, ENDPOINT_BODY, Background, wait_until
from tests.lb.conftest import GZIP_BODY, Lb

PROBLEM = "application/problem+json"


def _client(lb: Lb, **kwargs) -> httpx.Client:
    headers = kwargs.pop("headers", AUTH)
    kwargs.setdefault("timeout", 5)
    return httpx.Client(trust_env=False, headers=headers, **kwargs)


def _header_pairs(body: dict, name: str) -> list[str]:
    return [value for key, value in body["headers"] if key.lower() == name]


def _problem(response: httpx.Response, status: int, title: str) -> dict:
    assert response.status_code == status, response.text
    assert response.headers["content-type"] == PROBLEM
    body = response.json()
    assert body["title"] == title
    assert body["status"] == status
    return body


def test_echo_preserves_path_query_headers_body(lb: Lb) -> None:
    body = b"\x00request body\xff"
    with _client(lb) as client:
        response = client.post(
            lb.url("/echo/a%20b%2Fc?x=1&x=2"),
            content=body,
            headers=[(b"authorization", b"test"), (b"x-repeat", b"one"), (b"x-repeat", b"two")],
        )
    assert response.status_code == 200, response.text
    echoed = response.json()
    assert echoed["method"] == "POST"
    assert echoed["rawPath"] == "/echo/a%20b%2Fc"
    assert echoed["queryString"] == "x=1&x=2"
    assert _header_pairs(echoed, "x-repeat") == ["one", "two"]
    assert echoed["bodyLength"] == len(body)
    assert echoed["bodySha256"] == hashlib.sha256(body).hexdigest()


def test_authorization_is_not_forwarded(lb: Lb) -> None:
    with _client(lb) as client:
        response = client.get(lb.url("/echo"), headers={"Authorization": "Bearer test"})
    assert response.status_code == 200
    assert _header_pairs(response.json(), "authorization") == []


def _raw_response(lb: Lb, target: str) -> bytes:
    """GET `target` over a bare socket: no client normalizes the target or adds headers."""
    host, port = lb.base_url.removeprefix("http://").split(":")
    with socket.create_connection((host, int(port)), timeout=5) as sock:
        sock.sendall(
            (
                f"GET {target} HTTP/1.1\r\n"
                f"Host: {host}:{port}\r\n"
                "Authorization: test\r\n"
                "Connection: close\r\n\r\n"
            ).encode()
        )
        received = bytearray()
        while chunk := sock.recv(65536):
            received.extend(chunk)
    return bytes(received)


def _raw_get(lb: Lb, target: str) -> dict:
    """GET `target` over a bare socket and decode its 200 JSON body."""
    head, _, raw_body = _raw_response(lb, target).partition(b"\r\n\r\n")
    assert head.startswith(b"HTTP/1.1 200"), head
    return json.loads(raw_body)


@pytest.mark.parametrize("path", ["/a/../b", "/./x", "/a//b/."])
def test_dot_segments_reach_worker_unchanged(lb: Lb, path: str) -> None:
    echoed = _raw_get(lb, f"/_lb/v1/{lb.endpoint_id}/echo{path}?q=/../")
    assert echoed["rawPath"] == f"/echo{path}"
    assert echoed["queryString"] == "q=/../"


def test_forwarded_headers_added_and_no_client_defaults(lb: Lb) -> None:
    host, port = lb.base_url.removeprefix("http://").split(":")
    body = _raw_get(lb, f"/_lb/v1/{lb.endpoint_id}/echo")
    assert _header_pairs(body, "x-forwarded-for") == ["127.0.0.1"]
    assert _header_pairs(body, "x-forwarded-host") == [f"{host}:{port}"]
    assert _header_pairs(body, "x-forwarded-proto") == ["http"]
    for name in ("user-agent", "accept", "accept-encoding"):
        assert _header_pairs(body, name) == []


@pytest.mark.parametrize("method", ["PATCH", "OPTIONS", "HEAD"])
def test_rejected_methods_are_403(lb: Lb, method: str) -> None:
    with _client(lb) as client:
        response = client.request(method, lb.url("/echo/forbidden"))
    assert response.status_code == 403
    assert response.headers["content-type"] == PROBLEM
    if method != "HEAD":
        assert response.json()["title"] == "Forbidden"
    assert lb.worker.seen == []


def test_bare_key_and_bearer_accepted_no_auth_401(lb_auth: Lb) -> None:
    with _client(lb_auth) as client:
        for value in ("test", "Bearer test"):
            response = client.get(lb_auth.url("/echo"), headers={"Authorization": value})
            assert response.status_code == 200
        response = client.get(lb_auth.url("/echo"), headers={"Authorization": ""})
    body = _problem(response, 401, "Unauthorized")
    assert body["detail"] == "Missing or malformed API key."
    assert "x-runpod-worker-id" not in response.headers


def test_unknown_endpoint_is_404(lb: Lb) -> None:
    with _client(lb) as client:
        response = client.get(f"{lb.base_url}/_lb/v1/not-an-endpoint/echo")
    body = _problem(response, 404, "Not Found")
    assert body["detail"] == "endpoint not found"
    assert "x-runpod-worker-id" not in response.headers


def test_paused_endpoint_is_409(lb: Lb) -> None:
    with _client(lb) as client:
        paused = client.patch(
            f"{lb.base_url}/v2/serverless/{lb.endpoint_id}",
            json={"workers": {"max": 0}},
            headers=AUTH,
        )
        assert paused.status_code == 200, paused.text
        response = client.get(lb.url("/echo"))
    body = _problem(response, 409, "Conflict")
    assert body["code"] == "ENDPOINT_PAUSED"
    assert lb.worker.seen == []


def test_qb_endpoint_on_lb_ingress_is_400(lb: Lb) -> None:
    with _client(lb) as client:
        created = client.post(f"{lb.base_url}/v2/serverless", json=ENDPOINT_BODY, headers=AUTH)
        assert created.status_code == 201, created.text
        response = client.get(f"{lb.base_url}/_lb/v1/{created.json()['id']}/echo")
    body = _problem(response, 400, "Bad Request")
    assert body["detail"] == "not allowed for QB API"
    assert lb.worker.seen == []


def test_repeated_set_cookie_and_gzip_relayed_raw(lb: Lb) -> None:
    with _client(lb) as client:
        cookies = client.get(lb.url("/cookies"))
        assert cookies.status_code == 200
        assert cookies.headers.get_list("set-cookie") == [
            "first=one; Path=/",
            "second=two; Path=/",
        ]
        client.cookies.clear()
        echoed = client.get(lb.url("/echo")).json()
        assert _header_pairs(echoed, "cookie") == []

        with client.stream("GET", lb.url("/gzip")) as compressed:
            assert compressed.headers["content-encoding"] == "gzip"
            assert b"".join(compressed.iter_raw()) == GZIP_BODY


def test_sse_arrives_event_by_event(lb: Lb) -> None:
    with _client(lb) as client:
        with client.stream("GET", lb.url("/sse")) as response:
            chunks = response.iter_raw()
            first = next(chunks)
            assert b"one" in first
            assert b"two" not in first
            lb.worker.sse_gate.set()
            assert b"".join(chunks) == b"data: two\n\n"
    wait_until(lambda: lb.in_flight() == 0)


def test_worker_id_header_on_worker_responses_only(lb: Lb) -> None:
    with _client(lb) as client:
        worker = client.get(lb.url("/status/418"))
        missing = client.get(f"{lb.base_url}/_lb/v1/missing/echo")
    assert worker.status_code == 418
    assert worker.headers["x-runpod-worker-id"] == "worker-1"
    assert "x-runpod-worker-id" not in missing.headers


def test_dead_data_port_is_502_text_html(lb: Lb) -> None:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    lb.register(f"http://127.0.0.1:{port}")
    with _client(lb) as client:
        response = client.get(lb.url("/echo"))
    assert response.status_code == 502
    assert response.headers["content-type"].startswith("text/html")
    assert "502 Bad Gateway" in response.text
    assert "x-runpod-worker-id" not in response.headers
    wait_until(lambda: lb.in_flight() == 0)


def test_processing_timeout_is_504_before_headers_only(lb_fast_timeout: Lb) -> None:
    lb = lb_fast_timeout
    with _client(lb) as client:
        timeout = client.get(lb.url("/slow-headers"))
        assert timeout.status_code == 504
        assert timeout.headers["content-type"].startswith("text/html")
        assert "504 Gateway Timeout" in timeout.text
        assert "x-runpod-worker-id" not in timeout.headers
        wait_until(lambda: lb.in_flight() == 0)
        assert lb.worker.cancelled.wait(5)  # the timeout cancelled the upstream request

        completed = client.get(lb.url("/slow-body"))
        assert completed.status_code == 200
        assert completed.content == b"late body"
        assert completed.headers["x-runpod-worker-id"] == "worker-1"


def test_chunked_upload_is_forwarded_with_content_length(lb: Lb) -> None:
    def chunks():
        yield b"first"
        yield b"second"

    with _client(lb) as client:
        response = client.post(lb.url("/echo"), content=chunks())
    body = response.json()
    assert body["bodyLength"] == len(b"firstsecond")
    assert _header_pairs(body, "transfer-encoding") == []
    assert _header_pairs(body, "content-length") == [str(len(b"firstsecond"))]


@pytest.mark.parametrize("suffix", ["", "/", "?x=1"])
def test_endpoint_root_forms_reach_worker_root(lb: Lb, suffix: str) -> None:
    with _client(lb) as client:
        response = client.get(lb.url(suffix))
    body = response.json()
    assert body["rawPath"] == "/"
    assert body["queryString"] == ("x=1" if suffix == "?x=1" else "")


def test_upstream_failure_after_headers_truncates(lb: Lb) -> None:
    with _client(lb) as client:
        with client.stream("GET", lb.url("/break")) as response:
            assert response.status_code == 200
            with pytest.raises(httpx.RemoteProtocolError):
                b"".join(response.iter_raw())
    wait_until(lambda: lb.in_flight() == 0)


def test_client_disconnect_while_waiting_frees_nothing(lb: Lb) -> None:
    assert lb.state.lb.remove(lb.endpoint_id, "worker-1")

    def give_up() -> None:
        with _client(lb, timeout=1.0) as client:
            with pytest.raises(httpx.TimeoutException):
                client.get(lb.url("/echo"))

    request = Background(give_up)
    wait_until(lambda: lb.state.lb.pending() == 1)
    request.join()
    wait_until(lambda: lb.state.lb.pending() == 0)
    lb.register()
    with _client(lb) as client:
        assert client.get(lb.url("/echo")).status_code == 200
    wait_until(lambda: lb.in_flight() == 0)


def test_scripted_response_and_delay(lb_manual: Lb) -> None:
    lb = lb_manual
    lb.state.lb.queue_behaviors(
        lb.endpoint_id,
        [
            LbBehavior(body={"ok": True}, workerId="json-worker"),
            LbBehavior(body="hello", headers={"X-Test": "yes"}),
            LbBehavior(body=None),
        ],
    )
    with _client(lb) as client:
        structured = client.get(lb.url())
        assert structured.content == b'{"ok":true}'
        assert structured.headers["content-type"] == "application/json"
        assert structured.headers["x-runpod-worker-id"] == "json-worker"

        string = client.get(lb.url())
        assert string.content == b"hello"
        assert string.headers["content-type"] == "text/plain; charset=utf-8"
        assert string.headers["x-test"] == "yes"

        empty = client.get(lb.url())
        assert empty.content == b""
        assert "content-type" not in empty.headers

        lb.state.lb.queue_behaviors(lb.endpoint_id, [LbBehavior(delayMs=100, body="eventually")])
        delayed = Background(lambda: client.get(lb.url()))
        wait_until(lambda: lb.state.lb.pending() == 1)
        lb.state.scheduler.advance(99)
        time.sleep(0.02)
        assert not delayed.done
        lb.state.scheduler.advance(1)
        assert delayed.join().content == b"eventually"

        lb.state.lb.queue_behaviors(lb.endpoint_id, [LbBehavior(delayMs=301, body="too late")])
        timed_out = Background(lambda: client.get(lb.url()))
        wait_until(lambda: lb.state.lb.pending() == 1)
        lb.state.scheduler.advance(300)
        response = timed_out.join()
    assert response.status_code == 504
    assert response.headers["content-type"].startswith("text/html")


@pytest.mark.parametrize("status", [204, 205, 304])
def test_scripted_no_body_status_sends_no_body(lb_manual: Lb, status: int) -> None:
    lb = lb_manual
    lb.state.lb.queue_behaviors(
        lb.endpoint_id,
        [LbBehavior(status=status, body="hello"), LbBehavior(status=status, body={"a": 1})],
    )
    for _ in range(2):
        head, _, body = _raw_response(lb, f"/_lb/v1/{lb.endpoint_id}").partition(b"\r\n\r\n")
        assert head.startswith(f"HTTP/1.1 {status}".encode()), head
        assert body == b""
        lines = head.lower().split(b"\r\n")
        # RFC 9110: a 205 states its empty body as Content-Length 0; 204 and 304 send none.
        expected_length = [b"content-length: 0"] if status == 205 else []
        content_length = [line for line in lines if line.startswith(b"content-length:")]
        assert content_length == expected_length, head
        assert not [line for line in lines if line.startswith(b"content-type:")], head


def test_raw_upgrade_without_auth_is_401(lb: Lb) -> None:
    host, port = lb.base_url.removeprefix("http://").split(":")
    with socket.create_connection((host, int(port)), timeout=5) as sock:
        request = (
            f"GET /_lb/v1/{lb.endpoint_id}/ws HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n"
        )
        sock.sendall(request.encode())
        response = sock.recv(4096)
    assert response.startswith(b"HTTP/1.1 401"), response
    assert lb.worker.seen == []


def test_client_follows_request_urls_base(lb: Lb) -> None:
    with _client(lb, base_url=lb.request_base) as client:
        response = client.get("/echo")
    assert response.status_code == 200
    assert response.json()["rawPath"] == "/echo"


def _slow_request(lb: Lb) -> httpx.Response:
    with _client(lb) as client:
        return client.get(lb.url("/slow-headers"))


def test_in_flight_request_ends_on_endpoint_delete(lb: Lb) -> None:
    request = Background(lambda: _slow_request(lb))
    assert lb.worker.slow_started.wait(5)
    with _client(lb) as client:
        deleted = client.delete(f"{lb.base_url}/v2/serverless/{lb.endpoint_id}", headers=AUTH)
        assert deleted.status_code == 204, deleted.text
    response = request.join()
    body = _problem(response, 404, "Not Found")
    assert body["detail"] == "endpoint not found"
    assert lb.state.lb.list(lb.endpoint_id) == []
    assert lb.state.lb.pending() == 0


def test_in_flight_request_ends_on_reset(lb: Lb) -> None:
    request = Background(lambda: _slow_request(lb))
    assert lb.worker.slow_started.wait(5)
    lb.state.lb.reset()
    response = request.join()
    _problem(response, 503, "Service Unavailable")
    assert lb.state.lb.list(lb.endpoint_id) == []
    assert lb.state.lb.pending() == 0


def test_in_flight_request_after_headers_is_cut_on_reset(lb: Lb) -> None:
    with _client(lb) as client, client.stream("GET", lb.url("/slow-body")) as response:
        assert response.status_code == 200  # headers are in; the body is 0.6 s away
        lb.state.lb.reset()
        with pytest.raises(httpx.RemoteProtocolError):
            b"".join(response.iter_raw())
    assert lb.state.lb.list(lb.endpoint_id) == []


def test_client_disconnect_before_upstream_headers_cancels_upstream(lb: Lb) -> None:
    with _client(lb, timeout=0.3) as client, pytest.raises(httpx.ReadTimeout):
        client.get(lb.url("/slow-headers"))
    assert lb.worker.cancelled.wait(5)
    wait_until(lambda: lb.in_flight() == 0)


def test_client_disconnect_mid_stream_cancels_upstream(lb: Lb) -> None:
    with (
        _client(lb, timeout=0.3) as client,
        client.stream("GET", lb.url("/sse")) as response,
    ):
        chunks = response.iter_raw()
        assert b"one" in next(chunks)
        with pytest.raises(httpx.ReadTimeout):
            next(chunks)  # the gate stays shut; the client gives up and closes
    assert lb.worker.cancelled.wait(5)
    wait_until(lambda: lb.in_flight() == 0)


def _start_unfinished_upload(lb: Lb) -> socket.socket:
    """Open a chunked POST that sends one chunk and never finishes its body."""
    host, port = lb.base_url.removeprefix("http://").split(":")
    sock = socket.create_connection((host, int(port)), timeout=5)
    sock.sendall(
        (
            f"POST /_lb/v1/{lb.endpoint_id}/echo HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            "Authorization: Bearer test\r\n"
            "Transfer-Encoding: chunked\r\n\r\n"
            "5\r\nfirst\r\n"
        ).encode()
    )
    # The upload is registered for lifecycle cancellation before its body is read.
    wait_until(lambda: len(lb.state.lb._tracked) == 1)
    return sock


def _read_response(sock: socket.socket) -> tuple[int, dict]:
    """Read one response with a Content-Length body; return its status and JSON body."""
    received = b""
    while b"\r\n\r\n" not in received:
        chunk = sock.recv(65536)
        assert chunk, received
        received += chunk
    head, _, body = received.partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    headers = dict(line.lower().split(": ", 1) for line in lines[1:])
    while len(body) < int(headers["content-length"]):
        chunk = sock.recv(65536)
        assert chunk, received
        body += chunk
    assert headers["content-type"] == PROBLEM
    return int(lines[0].split(" ")[1]), json.loads(body)


def _assert_nothing_leaked(lb: Lb) -> None:
    wait_until(lambda: not lb.state.lb._tracked)
    assert lb.state.lb.pending() == 0
    for worker in lb.state.lb.snapshot():
        assert worker.in_flight == 0


def test_unfinished_upload_ends_on_endpoint_delete(lb: Lb) -> None:
    with _start_unfinished_upload(lb) as sock:
        with _client(lb) as client:
            deleted = client.delete(f"{lb.base_url}/v2/serverless/{lb.endpoint_id}", headers=AUTH)
            assert deleted.status_code == 204, deleted.text
        status, body = _read_response(sock)
    assert status == 404
    assert body["detail"] == "endpoint not found"
    _assert_nothing_leaked(lb)


def test_unfinished_upload_ends_on_reset(lb: Lb) -> None:
    with _start_unfinished_upload(lb) as sock:
        lb.state.lb.reset()
        status, body = _read_response(sock)
    assert status == 503
    assert body["detail"] == "The emulator was reset."
    _assert_nothing_leaked(lb)
    # The reset cleared the log; the upload it ended is logged after it, once.
    wait_until(lambda: len(lb.state.lb.requests(lb.endpoint_id)) == 1)
    [entry] = lb.state.lb.requests(lb.endpoint_id)
    assert (entry.method, entry.status, entry.outcome) == ("POST", 503, "no_workers")
    assert entry.behavior is None and entry.worker_id is None


def test_unfinished_upload_ends_on_shutdown(lb: Lb) -> None:
    with _start_unfinished_upload(lb) as sock:
        lb.state.lb.shutdown()
        status, body = _read_response(sock)
    assert status == 503
    assert body["detail"] == "The emulator is shutting down."
    _assert_nothing_leaked(lb)
    wait_until(lambda: len(lb.state.lb.requests(lb.endpoint_id)) == 1)
    [entry] = lb.state.lb.requests(lb.endpoint_id)
    assert (entry.status, entry.outcome) == (503, "no_workers")


def test_affinity_header_routes_http(lb_two_workers: Lb) -> None:
    lb = lb_two_workers
    with _client(lb) as client:
        pinned = client.get(
            lb.url("/whoami"), headers={**AUTH, "X-Runpod-Worker-Id": "strict worker-2"}
        )
        unknown = client.get(
            lb.url("/whoami"), headers={**AUTH, "X-Runpod-Worker-Id": "strict nobody"}
        )
    assert pinned.status_code == 200, pinned.text
    assert pinned.text == "upstream-2"
    assert pinned.headers["x-runpod-worker-id"] == "worker-2"
    _problem(unknown, 404, "Not Found")
    assert "x-runpod-worker-id" not in unknown.headers
    wait_until(lambda: len(lb.state.lb.requests(lb.endpoint_id)) == 2)
    outcomes = [(entry.status, entry.outcome) for entry in lb.state.lb.requests(lb.endpoint_id)]
    assert outcomes == [(200, "completed"), (404, "rejected")]


def test_only_first_affinity_header_counts(lb_two_workers: Lb) -> None:
    lb = lb_two_workers
    headers = [
        ("Authorization", AUTH["Authorization"]),
        ("X-Runpod-Worker-Id", "strict worker-2"),
        ("X-Runpod-Worker-Id", "strict nobody"),
    ]
    with _client(lb) as client:
        response = client.get(lb.url("/whoami"), headers=headers)
    assert response.status_code == 200, response.text
    assert response.text == "upstream-2"
    assert response.headers["x-runpod-worker-id"] == "worker-2"

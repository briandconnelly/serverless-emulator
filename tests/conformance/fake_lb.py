"""A fake platform for the load-balanced (LB) scenarios.

Not conformance evidence: it only proves the LB scenarios run end to end without harness
errors, clean up, and produce fixtures that pass `redact_check`, before the live probe.
Management keeps endpoints in memory, validated against the pinned spec; LB requests go
to the conformance LB handler, one in-process app per worker. Its platform answers are
the minimal ones the design documents (a paused endpoint answers 400
`no workers available`, a queue route on an LB endpoint 400 `not allowed for QB API`).
"""

import itertools
import time
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any
from urllib.parse import parse_qs, urlsplit

import httpx
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from conformance.lb_handler.app import create_app
from conformance.lb_scenarios import MIB, WORKER_ID_HEADER
from conformance.targets import Api, Capture, LbHeaders, TransportFailure, WsCapture, _lb_headers
from serverless_emulator.spec import Spec

FAKE_KEY = "fake-key"
SCHEMAS = "#/components/schemas/"


def _json(status: int, body: object = None) -> httpx.Response:
    if body is None:
        return httpx.Response(status)
    return httpx.Response(status, json=body)


@dataclass
class _Worker:
    id: str
    client: TestClient
    ready_at: float
    busy_until: float = 0.0


@dataclass
class _Endpoint:
    resource: dict[str, Any]
    workers: list[_Worker] = field(default_factory=list)
    turn: Iterator[int] = field(default_factory=itertools.count)

    @property
    def is_lb(self) -> bool:
        return self.resource["type"] == "LOAD_BALANCER"

    def env(self) -> dict[str, str]:
        env = self.resource.get("env")
        return env if isinstance(env, dict) else {}

    def refresh_urls(self) -> None:
        endpoint_id = self.resource["id"]
        if self.is_lb:
            base = f"https://{endpoint_id}.api.runpod.ai"
            health = self.env().get("HEALTH_CHECK_PATH", "/ping")
            self.resource["requestUrls"] = {"base": base, "health": base + health}
        else:
            base = f"https://api.runpod.ai/v2/{endpoint_id}"
            self.resource["requestUrls"] = {"run": f"{base}/run", "runsync": f"{base}/runsync"}


class FakeLbPlatform:
    """Management in memory plus LB traffic to in-process handler apps (see module doc).

    `accept_queue_delay_create` and `accept_patch_type` make the fake accept requests the
    spec rejects, to test that scenarios clean up after an unexpected success.
    `honor_health_path` False makes the fake poll `/ping` whatever `HEALTH_CHECK_PATH` says.
    `sticky_routing` sends each plain request to the first idle worker, not round robin.
    """

    name = "fake-lb"

    def __init__(
        self,
        spec: Spec,
        *,
        accept_queue_delay_create: bool = False,
        accept_patch_type: bool = False,
        buffer_sse: bool = False,
        honor_health_path: bool = True,
        sticky_routing: bool = False,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._spec = spec
        self.accept_queue_delay_create = accept_queue_delay_create
        self.accept_patch_type = accept_patch_type
        self.buffer_sse = buffer_sse
        self.honor_health_path = honor_health_path
        self.sticky_routing = sticky_routing
        self.clock = clock
        self.sleep = sleep
        self.endpoints: dict[str, _Endpoint] = {}
        self._ids = itertools.count(1)

    # --- management and jobs -------------------------------------------------------------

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
        parts = path.strip("/").split("/")
        if api == "jobs":
            endpoint = self.endpoints.get(parts[1]) if len(parts) > 1 else None
            if endpoint is not None and endpoint.is_lb:
                return _json(400, {"error": "not allowed for QB API"})
            return _json(404, {"error": "not found"})
        if parts[:2] != ["v2", "serverless"]:
            return _json(404, {"error": "not found"})
        if len(parts) == 2 and method == "POST":
            return self._create(json)
        if len(parts) == 2 and method == "GET":
            listed = [e.resource for e in self.endpoints.values()]
            return _json(200, {"endpoints": listed, "pagination": {"limit": 100}})
        endpoint = self.endpoints.get(parts[2]) if len(parts) == 3 else None
        if endpoint is None:
            return _json(404, {"error": "endpoint not found"})
        if method == "GET":
            return _json(200, endpoint.resource)
        if method == "PATCH":
            return self._update(endpoint, json)
        if method == "DELETE":
            del self.endpoints[endpoint.resource["id"]]
            return _json(204)
        return _json(405, {"error": "method not allowed"})

    def _create(self, body: object) -> httpx.Response:
        if not isinstance(body, dict):
            return _json(400, {"error": "body must be an object"})
        errors = self._spec.validate(SCHEMAS + "CreateEndpointRequest", body)
        if errors and not self.accept_queue_delay_create:
            return _json(400, {"error": "invalid request"})
        endpoint_id = f"fakelb{next(self._ids):04d}"
        resource = {"id": endpoint_id, "timeout": 300000, **body}
        endpoint = _Endpoint(resource)
        endpoint.refresh_urls()
        self.endpoints[endpoint_id] = endpoint
        return _json(201, resource)

    def _update(self, endpoint: _Endpoint, body: object) -> httpx.Response:
        if not isinstance(body, dict):
            return _json(400, {"error": "body must be an object"})
        errors = self._spec.validate(SCHEMAS + "UpdateEndpointRequest", body)
        if errors and not ("type" in body and self.accept_patch_type):
            return _json(400, {"error": "invalid request"})
        endpoint.resource.update(body)
        endpoint.refresh_urls()
        return _json(200, endpoint.resource)

    def stream(self, api: Api, method: str, path: str, **kwargs: Any) -> Capture:
        raise NotImplementedError("the LB fake has no queue streams")

    # --- LB traffic ----------------------------------------------------------------------

    def lb_base(self, endpoint_id: str) -> str:
        return f"https://{endpoint_id}.api.runpod.ai"

    def _worker(self, endpoint: _Endpoint, affinity: str) -> _Worker | httpx.Response:
        workers = endpoint.resource.get("workers", {})
        count = max(1, int(workers.get("max", 1)))
        if not endpoint.workers:
            env = endpoint.env()
            init_s = float(env.get("INIT_SECONDS", "0"))
            for i in range(1, count + 1):
                ready_at = self.clock() + init_s
                app = create_app(
                    health_path=env.get("HEALTH_CHECK_PATH", "/ping"),
                    init_seconds=init_s,
                    clock=self.clock,
                    marker=f"fakemarker{i}",
                )
                endpoint.workers.append(
                    _Worker(f"fakeworker{i}", TestClient(app, follow_redirects=False), ready_at)
                )
        mode, _, name = affinity.partition(" ")
        strict = mode in ("strict", "strict-resume")
        for worker in endpoint.workers:
            if worker.id == (name if strict else affinity):
                return worker
        if strict:
            return _json(404, {"error": "affinity_worker_gone"})
        if self.sticky_routing:
            idle = [w for w in endpoint.workers if w.busy_until <= self.clock()]
            return (idle or endpoint.workers)[0]
        return endpoint.workers[next(endpoint.turn) % count]

    def _route(self, endpoint_id: str) -> _Endpoint | TransportFailure | httpx.Response:
        """The LB endpoint to forward to, or the platform's own answer."""
        endpoint = self.endpoints.get(endpoint_id)
        if endpoint is None or not endpoint.is_lb:
            return TransportFailure("dns")  # no such LB host
        if endpoint.resource.get("workers", {}).get("max", 0) == 0:
            return _json(400, {"error": "no workers available"})
        return endpoint

    def lb_request(
        self,
        endpoint_id: str,
        method: str,
        path: str,
        *,
        headers: LbHeaders | None = None,
        content: bytes | Iterator[bytes] | None = None,
        timeout_s: float = 150.0,
    ) -> httpx.Response | TransportFailure:
        start = self.clock()
        routed = self._route(endpoint_id)
        if not isinstance(routed, _Endpoint):
            return routed
        request_headers = httpx.Headers(_lb_headers(FAKE_KEY, headers))
        affinity = request_headers.get(WORKER_ID_HEADER, "")
        worker = self._worker(routed, affinity)
        if isinstance(worker, httpx.Response):
            return worker
        delay = worker.ready_at - self.clock()
        if affinity.startswith(("strict ", "strict-resume ")):
            delay = max(delay, worker.busy_until - self.clock())
        if delay > 0:
            self.sleep(min(delay, timeout_s))
            if delay >= timeout_s:
                return TransportFailure("timeout")

        route = urlsplit(path)
        query = parse_qs(route.query)
        health_path = routed.env().get("HEALTH_CHECK_PATH", "/ping")
        polled_path = health_path if self.honor_health_path else "/ping"
        if route.path != health_path:
            if worker.client.get(polled_path).status_code != 200:
                return _json(400, {"error": "no workers available"})
            if routed.env().get("DATA_PORT_DISABLED") == "1":
                return _json(502, {"error": "bad gateway"})

        cap = 30 * MIB
        if int(request_headers.get("content-length", "0")) > cap or (
            route.path == "/big" and int(query.get("mb", ["0"])[0]) * MIB > cap
        ):
            return _json(400, {"error": "payload too large"})
        if isinstance(content, bytes | None):
            body = content
        else:
            chunks = []
            size = 0
            for chunk in content:
                size += len(chunk)
                if size > cap:
                    return _json(400, {"error": "payload too large"})
                chunks.append(chunk)
            body = b"".join(chunks)
        if body is not None and len(body) > cap:
            return _json(400, {"error": "payload too large"})

        if route.path == "/sleep":
            delay = float(query.get("s", ["0"])[0])
            worker.busy_until = self.clock() + delay
            # Keep the worker busy on the fake clock after acknowledging the hold.
            return httpx.Response(200, headers={WORKER_ID_HEADER: worker.id}, json={"slept": delay})

        answer = worker.client.request(
            method, path, headers=request_headers.multi_items(), content=body
        )
        if len(answer.content) > cap:
            return _json(400, {"error": "payload too large"})
        # The test client's response type is not `httpx.Response`, and its content is
        # already decoded, so rebuild one without the encoding headers.
        kept = [
            (name, value)
            for name, value in answer.headers.multi_items()
            if name.lower() not in ("content-encoding", "content-length")
        ]
        kept.append((WORKER_ID_HEADER, worker.id))
        # TestClient apps share the process marker. Real workers run in separate processes.
        if (
            answer.status_code == 200
            and method != "HEAD"
            and (
                route.path == "/whoami" or route.path == "/echo" or route.path.startswith("/echo/")
            )
        ):
            payload = {**answer.json(), "worker": f"fake-marker-{worker.id}"}
            response = httpx.Response(answer.status_code, headers=kept, json=payload)
        else:
            response = httpx.Response(answer.status_code, headers=kept, content=answer.content)
        response.elapsed = timedelta(seconds=self.clock() - start)
        return response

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
        start = self.clock()
        route = urlsplit(path)
        query = parse_qs(route.query)
        request_path = path
        if route.path == "/sse":
            request_path = f"/sse?n={int(query['n'][0])}&interval=0"
        elif route.path == "/slow-body":
            request_path = "/slow-body?s=0"
        response = self.lb_request(
            endpoint_id, method, request_path, headers=headers, timeout_s=max_s
        )
        if isinstance(response, TransportFailure):
            return response

        # TestClient buffers ASGI responses. Replay the handler's lines at the times
        # the platform would release them, without making the app sleep on wall time.
        content_type = response.headers.get("content-type", "").split(";")[0] or None
        if response.is_success and route.path == "/sse":
            interval = float(query["interval"][0])
            last = int(query["n"][0]) * interval
            if self.buffer_sse:
                self.sleep(min(last, max(0, max_s - (self.clock() - start))))
            delays = (0.0 if self.buffer_sse else (i // 2) * interval for i in itertools.count())
        elif response.is_success and route.path == "/slow-body":
            delays = iter((0.0, float(query["s"][0])))
        else:
            delays = itertools.repeat(0.0)

        headers_ms = round((self.clock() - start) * 1000)
        capture = Capture(response.status_code, content_type, headers_ms, [], False, headers_ms)
        if content_type == "application/octet-stream":
            capture.bytes_received = min(len(response.content), max_bytes)
            capture.cut_short = len(response.content) >= max_bytes
            return capture
        headers_at = self.clock()
        for delay, line in zip(delays, response.content.splitlines(keepends=True), strict=False):
            self.sleep(max(0, min(headers_at + delay, start + max_s) - self.clock()))
            if self.clock() - start >= max_s:
                capture.cut_short = True
                break
            remaining = max_bytes - capture.bytes_received
            capture.bytes_received += min(len(line), remaining)
            if len(line) <= remaining:
                ms = round((self.clock() - start) * 1000)
                capture.lines.append((ms, line.decode("utf-8", "replace").rstrip("\r\n")))
            if len(line) >= remaining:
                capture.cut_short = True
                break
        capture.elapsed_ms = round((self.clock() - start) * 1000)
        return capture

    def lb_hold_started(self, endpoint_id: str, worker_id: str) -> None:
        pass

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
        start = self.clock()
        capture = WsCapture(False, None, None, [], None, "none", 0)
        routed = self._route(endpoint_id)
        if not isinstance(routed, _Endpoint):
            if isinstance(routed, httpx.Response):
                capture.handshake_status = routed.status_code
            return capture
        worker = self._worker(routed, httpx.Headers(headers).get(WORKER_ID_HEADER, ""))
        if isinstance(worker, httpx.Response):
            capture.handshake_status = worker.status_code
            return capture
        try:
            with worker.client.websocket_connect(
                path, subprotocols=list(subprotocols), headers=dict(_lb_headers(FAKE_KEY, headers))
            ) as ws:
                capture.accepted = True
                capture.handshake_status = 101
                capture.subprotocol = ws.accepted_subprotocol
                capture.closed_by = "client"
                capture.close_code = 1000
                for message in send:
                    if isinstance(message, str):
                        ws.send_text(message)
                    else:
                        ws.send_bytes(message)
                    received = ws.receive()
                    if received["type"] == "websocket.close":
                        raise WebSocketDisconnect(received["code"])
                    ms = round((self.clock() - start) * 1000)
                    if "text" in received:
                        capture.received.append((ms, "text", len(received["text"])))
                    else:
                        capture.received.append((ms, "binary", len(received["bytes"])))
                if send and "close" in parse_qs(urlsplit(path).query):
                    ws.receive_text()  # The handler closes immediately after the first echo.
                self.sleep(min(idle_s, max_s))
        except WebSocketDisconnect as exc:
            if capture.accepted:
                capture.closed_by = "server"
                capture.close_code = exc.code
            else:
                capture.handshake_status = 403
        capture.elapsed_ms = round((self.clock() - start) * 1000)
        return capture

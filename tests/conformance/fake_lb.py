"""A fake platform for the load-balanced (LB) scenarios.

Not conformance evidence: it only proves the LB scenarios run end to end without harness
errors, clean up, and produce fixtures that pass `redact_check`, before the live probe.
Management keeps endpoints in memory, validated against the pinned spec; LB requests go
to the conformance LB handler, one in-process app per worker. Its platform answers are
the minimal ones the design documents (a paused endpoint answers 400
`no workers available`, a queue route on an LB endpoint 400 `not allowed for QB API`).
"""

import itertools
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from typing import Any

import httpx
from fastapi.testclient import TestClient

from conformance.lb_handler.app import create_app
from conformance.targets import Api, Capture, TransportFailure, WsCapture, _headers
from serverless_emulator.spec import Spec

FAKE_KEY = "fake-key"
SCHEMAS = "#/components/schemas/"


def _json(status: int, body: object = None) -> httpx.Response:
    if body is None:
        return httpx.Response(status)
    return httpx.Response(status, json=body)


@dataclass
class _Endpoint:
    resource: dict[str, Any]
    workers: list[tuple[str, TestClient]] = field(default_factory=list)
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
    """

    name = "fake-lb"

    def __init__(
        self,
        spec: Spec,
        *,
        accept_queue_delay_create: bool = False,
        accept_patch_type: bool = False,
    ) -> None:
        self._spec = spec
        self.accept_queue_delay_create = accept_queue_delay_create
        self.accept_patch_type = accept_patch_type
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

    def _worker(self, endpoint: _Endpoint) -> tuple[str, TestClient]:
        workers = endpoint.resource.get("workers", {})
        count = max(1, int(workers.get("max", 1)))
        while len(endpoint.workers) < count:
            app = create_app(health_path=endpoint.env().get("HEALTH_CHECK_PATH", "/ping"))
            worker_id = f"fakeworker{len(endpoint.workers) + 1}"
            endpoint.workers.append((worker_id, TestClient(app, follow_redirects=False)))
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
        headers: dict[str, str] | None = None,
        content: bytes | Iterator[bytes] | None = None,
        timeout_s: float = 150.0,
    ) -> httpx.Response | TransportFailure:
        routed = self._route(endpoint_id)
        if not isinstance(routed, _Endpoint):
            return routed
        worker_id, client = self._worker(routed)
        body = content if isinstance(content, bytes | None) else b"".join(content)
        answer = client.request(
            method, path, headers=_headers(FAKE_KEY, headers, None), content=body
        )
        # The test client's response type is not `httpx.Response`, and its content is
        # already decoded, so rebuild one without the encoding headers.
        kept = [
            (name, value)
            for name, value in answer.headers.multi_items()
            if name.lower() not in ("content-encoding", "content-length")
        ]
        return httpx.Response(
            answer.status_code,
            headers=[*kept, ("x-runpod-worker-id", worker_id)],
            content=answer.content,
        )

    def lb_stream(
        self,
        endpoint_id: str,
        method: str,
        path: str,
        *,
        headers: dict[str, str] | None = None,
        max_s: float,
        max_bytes: int,
    ) -> Capture | TransportFailure:
        raise NotImplementedError("LB streams are faked from Task 6 on")

    def lb_websocket(
        self,
        endpoint_id: str,
        path: str,
        *,
        headers: dict[str, str] | None = None,
        subprotocols: Sequence[str] = (),
        send: Sequence[str | bytes] = (),
        idle_s: float = 0,
        max_s: float,
    ) -> WsCapture:
        raise NotImplementedError("LB WebSockets are faked from Task 6 on")

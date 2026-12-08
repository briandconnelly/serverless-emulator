"""Load-balanced (LB) endpoint probe scenarios.

Each scenario creates its own LB endpoint running the conformance LB handler
(`conformance/lb_handler/`), sends requests to the endpoint's own host, and records what
the platform did with them. As with the queue scenarios, checkpoints assert only what
holds whatever the unknowns turn out to be; anything the probe is meant to discover is
recorded as a step or an observation.

Raw handler answers (header names, hashes, the worker marker) stay in memory: steps that
need them record facts the scenario reduces them to (`reduce_echo`), and worker markers
become ordinals (`worker_ordinal`).
"""

import hashlib
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlsplit

import httpx

from conformance.normalize import header_name
from conformance.scenarios import (
    CPU,
    NO_WORKERS,
    QUEUE_DELAY,
    Recorder,
    Scenario,
    ScenarioContext,
    _ok,
    _rejected,
    _Run,
)
from conformance.targets import API_KEY, OMIT, Target

LB_SCALING = {"type": "REQUEST_COUNT", "requestCount": 1}
LB_PORTS = {"PORT": "8000", "PORT_HEALTH": "8000"}
ONE_WORKER = {"min": 0, "max": 1}
# How long to wait for a worker to come up, including the image pull.
READY_TIMEOUT_S = 900
READY_INTERVAL_S = 5
PROBE_HEADER = "x-conformance-probe"
# Header names HTTPX sends on its own; not counted as headers the platform added.
CLIENT_HEADER_NAMES = frozenset(
    {
        "host",
        "accept",
        "accept-encoding",
        "connection",
        "user-agent",
        "content-length",
        "content-type",
        "transfer-encoding",
    }
)


@dataclass
class EchoSent:
    """What a scenario sent to `/echo`, to compare with what the handler saw."""

    method: str
    path: str
    query_names: list[str] = field(default_factory=list)
    header_names: list[str] = field(default_factory=list)
    probe_values: list[str] = field(default_factory=list)
    body: bytes = b""


def reduce_echo(sent: EchoSent) -> Callable[[dict], dict]:
    """A reducer from the handler's echo to boolean facts and header names.

    `worker` stays the raw marker here; `_LbRun.lb` turns it into an ordinal.
    """

    def reduce(echo: dict) -> dict:
        sent_names = {name.lower() for name in sent.header_names} | CLIENT_HEADER_NAMES
        seen = echo.get("headerNames")
        seen = seen if isinstance(seen, list) else []
        added = sorted({header_name(str(name)) for name in seen} - sent_names)
        return {
            "method": echo.get("method"),
            "pathPreserved": echo.get("rawPath") == sent.path,
            "queryNamesPreserved": echo.get("queryNames") == sent.query_names,
            "probeHeadersPreserved": echo.get("probeHeaders") == sent.probe_values,
            "authForwarded": echo.get("authScheme") is not None,
            "authScheme": echo.get("authScheme"),
            "addedHeaderNames": added,
            "bodyLengthMatches": echo.get("bodyLength") == len(sent.body),
            "bodyShaMatches": echo.get("bodySha256") == hashlib.sha256(sent.body).hexdigest(),
            "worker": echo.get("worker"),
        }

    return reduce


def _json_object(response: httpx.Response) -> dict:
    try:
        body = response.json()
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}


class _LbRun(_Run):
    """A scenario run with LB endpoint helpers."""

    def __init__(self, name: str, target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
        super().__init__(name, target, rec, ctx)
        self._workers: dict[str, int] = {}

    def lb_body(
        self, suffix: str = "", *, workers: dict, env: dict | None = None, **extra: Any
    ) -> dict:
        body: dict[str, Any] = {
            "name": self.resource_name(suffix),
            "type": "LOAD_BALANCER",
            "workers": dict(workers),
            "scaling": dict(LB_SCALING),
            "cpu": CPU,
            "image": self.ctx.lb_handler_image,
            "env": {**LB_PORTS, **(env or {})},
        }
        body.update(extra)
        return body

    def lb_endpoint(self, label: str, body: dict) -> dict:
        return self.endpoint(label, body)

    def wait_ready(self, endpoint_id: str, *, timeout_s: float = READY_TIMEOUT_S) -> None:
        """Poll `GET /whoami` (unrecorded) until a worker answers 200."""

        def ready() -> bool:
            outcome = self.target.lb_request(endpoint_id, "GET", "/whoami", timeout_s=30)
            return isinstance(outcome, httpx.Response) and outcome.status_code == 200

        self.ctx.poll(ready, bool, timeout_s=timeout_s, interval_s=READY_INTERVAL_S)

    def worker_ordinal(self, marker: str) -> int:
        """1, 2, ... in order of first sight; the marker itself is never recorded."""
        return self._workers.setdefault(marker, len(self._workers) + 1)

    def lb(
        self,
        label: str,
        endpoint_id: str,
        method: str,
        path: str,
        *,
        reduce: Callable[[dict], dict] | None = None,
        **kwargs: Any,
    ) -> tuple[int | None, dict]:
        """Send an LB request and record it; return its status (None on a transport
        failure) and its raw JSON object body, which stays in memory."""
        outcome = self.target.lb_request(endpoint_id, method, path, **kwargs)
        body = _json_object(outcome) if isinstance(outcome, httpx.Response) else {}
        facts = None
        if reduce is not None and "worker" in body:
            facts = reduce(body)
            if isinstance(facts.get("worker"), str):
                facts["worker"] = self.worker_ordinal(facts["worker"])
        self.rec.lb_step(label, outcome, method, path, facts=facts)
        status = outcome.status_code if isinstance(outcome, httpx.Response) else None
        return status, body

    def echo(
        self,
        label: str,
        endpoint_id: str,
        method: str = "GET",
        path: str = "/echo",
        *,
        headers: Mapping[str, str] | None = None,
        body: bytes = b"",
        **kwargs: Any,
    ) -> tuple[int | None, dict]:
        """`lb` to the handler's `/echo`, recorded as `reduce_echo` facts."""
        headers = dict(headers or {})
        query = urlsplit(path).query
        sent = EchoSent(
            method=method,
            path=path,
            query_names=[part.partition("=")[0] for part in query.split("&")] if query else [],
            header_names=[name for name, value in headers.items() if value != OMIT]
            + (["authorization"] if "Authorization" not in headers else []),
            probe_values=[value for name, value in headers.items() if name.lower() == PROBE_HEADER],
            body=body,
        )
        return self.lb(
            label,
            endpoint_id,
            method,
            path,
            reduce=reduce_echo(sent),
            headers=headers,
            content=body or None,
            **kwargs,
        )


def _lb_endpoint_id(endpoint: dict) -> str:
    return endpoint["id"]


def _request_urls(endpoint: dict) -> dict:
    urls = endpoint.get("requestUrls")
    return urls if isinstance(urls, dict) else {}


# --- fast scenarios ----------------------------------------------------------------------


def lb_crud(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Settles LB create and update rules, `requestUrls` and LB defaults."""
    run = _LbRun("lb_crud", target, rec, ctx)
    run.reject(
        "create with QUEUE_DELAY",
        "endpoint",
        run.lb_body("queue-delay", workers=NO_WORKERS, scaling=QUEUE_DELAY),
    )
    sent_env = {**LB_PORTS}
    created = run.lb_endpoint("create endpoint", run.lb_body(workers=NO_WORKERS))
    endpoint_id = _lb_endpoint_id(created)
    urls = _request_urls(created)
    base, health = urls.get("base"), urls.get("health")
    env = created.get("env")
    env = env if isinstance(env, dict) else {}
    rec.observe(
        "lb defaults",
        {
            "baseIsEndpointHost": base == f"https://{endpoint_id}.api.runpod.ai",
            "healthIsBasePlusPing": isinstance(base, str) and health == base.rstrip("/") + "/ping",
            "idleTimeoutShown": isinstance(created.get("workers"), dict)
            and "idleTimeout" in created["workers"],
            "timeout": created.get("timeout"),
            "envKeysAdded": len(set(env) - set(sent_env)),
        },
    )

    custom = run.lb_endpoint(
        "create endpoint custom health path",
        run.lb_body("health", workers=NO_WORKERS, env={"HEALTH_CHECK_PATH": "/healthz"}),
    )
    custom_health = _request_urls(custom).get("health")
    rec.observe(
        "custom health path",
        {"healthFollowsEnv": isinstance(custom_health, str) and custom_health.endswith("/healthz")},
    )

    path = f"/v2/serverless/{endpoint_id}"
    status, _ = run.mgmt("get endpoint", "GET", path)
    run.checkpoint("get endpoint: 200", status == 200)
    status, _ = run.mgmt("list endpoints", "GET", "/v2/serverless")
    run.checkpoint("list endpoints: 200", status == 200)

    status, patched = run.mgmt(
        "patch env health path",
        "PATCH",
        path,
        json={"env": {**LB_PORTS, "HEALTH_CHECK_PATH": "/healthz"}},
    )
    patched_health = _request_urls(patched).get("health")
    rec.observe(
        "patched health path",
        {
            "patchStatus": status,
            "healthFollowsPatch": isinstance(patched_health, str)
            and patched_health.endswith("/healthz"),
        },
    )
    run.mgmt("patch scaling to QUEUE_DELAY", "PATCH", path, json={"scaling": QUEUE_DELAY})
    status, _ = run.mgmt("patch type", "PATCH", path, json={"type": "QUEUE"})
    run.checkpoint("patch type: rejected with a 4xx", _rejected(status))

    status, _ = run.mgmt("delete endpoint", "DELETE", path)
    run.checkpoint("delete endpoint: 2xx", _ok(status))
    status, _ = run.mgmt("get endpoint after delete", "GET", path)
    run.checkpoint("get endpoint after delete: 404", status == 404)


def lb_requests(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Settles ingress auth, method, path, query and header forwarding, and response
    headers."""
    run = _LbRun("lb_requests", target, rec, ctx)
    endpoint_id = _lb_endpoint_id(
        run.lb_endpoint("create endpoint", run.lb_body(workers=ONE_WORKER))
    )
    run.wait_ready(endpoint_id)

    probe = {PROBE_HEADER: "p1"}
    status, bearer = run.echo("echo bearer", endpoint_id, headers=probe)
    run.echo("echo bare key", endpoint_id, headers={**probe, "Authorization": API_KEY})
    run.echo("echo no auth", endpoint_id, headers={**probe, "Authorization": OMIT})
    run.echo("echo post body", endpoint_id, "POST", body=b'{"probe": 1}')
    for method in ("PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"):
        run.echo(f"echo {method.lower()}", endpoint_id, method)
    run.echo("echo escaped path", endpoint_id, path="/echo/a%2Fb")
    run.echo("echo repeated query", endpoint_id, path="/echo?x=1&x=2")
    for code in (418, 204, 500):
        run.lb(f"status {code}", endpoint_id, "GET", f"/status/{code}")
    run.lb("cookies", endpoint_id, "GET", "/cookies")
    _, gzipped = run.lb("gzip", endpoint_id, "GET", "/gzip")
    rec.observe("gzip", {"decodedMatches": gzipped == {"gzip": True}})

    seen = bearer.get("headerNames")
    seen = seen if isinstance(seen, list) else []
    rec.observe(
        "forwarding",
        {"status": status, "authorizationForwarded": "authorization" in seen},
    )
    counts = [
        raw.header_counts.get("x-runpod-worker-id", 0)
        for raw in rec.steps
        if raw.header_counts is not None
    ]
    rec.observe(
        "response headers",
        {
            "workerIdOnEveryResponse": bool(counts) and all(c == 1 for c in counts),
            "workerIdOnSomeResponses": any(counts),
        },
    )


def lb_health_url(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Settles what `requestUrls.health` answers: the platform or the worker."""
    run = _LbRun("lb_health_url", target, rec, ctx)
    created = run.lb_endpoint(
        "create endpoint",
        run.lb_body(
            workers=ONE_WORKER, env={"PORT_HEALTH": "8001", "HEALTH_CHECK_PATH": "/healthz"}
        ),
    )
    endpoint_id = _lb_endpoint_id(created)
    run.wait_ready(endpoint_id)
    health = _request_urls(created).get("health")
    health_path = urlsplit(health).path if isinstance(health, str) else "/healthz"
    status, body = run.lb("get health url", endpoint_id, "GET", health_path or "/")
    run.lb("get ping on data port path", endpoint_id, "GET", "/ping")
    rec.observe(
        "health url",
        {"status": status, "healthAnsweredByWorker": body == {"status": "healthy"}},
    )


def lb_kind_mismatch(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Settles queue-based routes on an LB endpoint, and the LB host of a QB endpoint."""
    run = _LbRun("lb_kind_mismatch", target, rec, ctx)
    endpoint_id = _lb_endpoint_id(
        run.lb_endpoint("create endpoint", run.lb_body(workers=ONE_WORKER))
    )
    run.wait_ready(endpoint_id)
    run.call("run on lb endpoint", "jobs", "POST", f"/v2/{endpoint_id}/run", json={"input": {}})
    run.call(
        "runsync on lb endpoint", "jobs", "POST", f"/v2/{endpoint_id}/runsync", json={"input": {}}
    )
    run.call("health on lb endpoint", "jobs", "GET", f"/v2/{endpoint_id}/health")
    run.call("openai models on lb endpoint", "jobs", "GET", f"/v2/{endpoint_id}/openai/v1/models")

    queue = run.endpoint("create queue endpoint", run.endpoint_body("queue"))
    run.lb("lb host of queue endpoint", queue["id"], "GET", "/ping", timeout_s=30)


def lb_paused(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Settles what an LB endpoint with `workers.max` 0 answers."""
    run = _LbRun("lb_paused", target, rec, ctx)
    endpoint_id = _lb_endpoint_id(
        run.lb_endpoint("create endpoint", run.lb_body(workers=NO_WORKERS))
    )
    status, _ = run.lb("echo on paused endpoint", endpoint_id, "GET", "/echo", timeout_s=30)
    rec.observe("paused", {"status": status, "answered": status is not None})


_LB_FREE = "free: workers.max 0, ~5 s wall clock"
_LB_WARM = "LB cold start (up to ~15 min wall clock, usually 1-3) + ~1 min CPU worker"

LB_SCENARIOS: dict[str, Scenario] = {
    s.name: s
    for s in (
        Scenario("lb_crud", "lb", lb_crud, _LB_FREE),
        Scenario("lb_requests", "lb", lb_requests, _LB_WARM),
        Scenario("lb_health_url", "lb", lb_health_url, _LB_WARM),
        Scenario("lb_kind_mismatch", "lb", lb_kind_mismatch, _LB_WARM),
        Scenario("lb_paused", "lb", lb_paused, "free: workers.max 0, up to 30 s wall clock"),
    )
}

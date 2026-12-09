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
from collections.abc import Callable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from threading import Event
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
from conformance.targets import API_KEY, OMIT, Capture, LbHeaders, Target, TransportFailure

LB_SCALING = {"type": "REQUEST_COUNT", "requestCount": 1}
LB_PORTS = {"PORT": "8000", "PORT_HEALTH": "8000"}
ONE_WORKER = {"min": 0, "max": 1}
# How long to wait for a worker to come up, including the image pull.
READY_TIMEOUT_S = 900
READY_INTERVAL_S = 5
PROBE_HEADER = "x-conformance-probe"
WORKER_ID_HEADER = "x-runpod-worker-id"
MIB = 1024 * 1024
# Header names HTTPX sends on its own; not counted as headers the platform added.
CLIENT_HEADER_NAMES = frozenset(
    {
        "host",
        "accept",
        "accept-encoding",
        "connection",
        "user-agent",
        "content-length",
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

    def became_ready(self, endpoint_id: str, *, timeout_s: float = READY_TIMEOUT_S) -> bool:
        """Like `wait_ready`, but a worker that never answers is a result, not a failure."""
        deadline = self.ctx.clock() + timeout_s
        while True:
            outcome = self.target.lb_request(endpoint_id, "GET", "/whoami", timeout_s=30)
            if isinstance(outcome, httpx.Response) and outcome.status_code == 200:
                return True
            if self.ctx.clock() >= deadline:
                return False
            self.ctx.sleep(READY_INTERVAL_S)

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
        headers: LbHeaders | None = None,
        body: bytes = b"",
        **kwargs: Any,
    ) -> tuple[int | None, dict]:
        """`lb` to the handler's `/echo`, recorded as `reduce_echo` facts."""
        pairs = list(headers.items()) if isinstance(headers, Mapping) else list(headers or ())
        names = [name.lower() for name, value in pairs if value != OMIT]
        query = urlsplit(path).query
        sent = EchoSent(
            method=method,
            path=path,
            query_names=[part.partition("=")[0] for part in query.split("&")] if query else [],
            # The target adds bearer auth unless the scenario sets `Authorization`.
            header_names=names
            + (
                []
                if any(name.lower() == "authorization" for name, _ in pairs)
                else ["authorization"]
            ),
            probe_values=[value for name, value in pairs if name.lower() == PROBE_HEADER],
            body=body,
        )
        return self.lb(
            label,
            endpoint_id,
            method,
            path,
            reduce=reduce_echo(sent),
            headers=pairs,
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
    run.echo(
        "echo repeated query and headers",
        endpoint_id,
        path="/echo?x=1&x=2",
        headers=[(PROBE_HEADER, "p1"), (PROBE_HEADER, "p2")],
    )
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


# Health-check trials: which of `PORT_HEALTH` and `HEALTH_CHECK_PATH` the platform honors.
# The handler serves the health route only at `HEALTH_CHECK_PATH`, and on `PORT_HEALTH`
# serves nothing else, so a platform ignoring either never sees a healthy worker.
HEALTH_TRIALS: dict[str, dict[str, str]] = {
    "split port custom path": {"PORT_HEALTH": "8001", "HEALTH_CHECK_PATH": "/healthz"},
    "split port default path": {"PORT_HEALTH": "8001"},
    "same port custom path": {"HEALTH_CHECK_PATH": "/healthz"},
}
# Per trial; the trials' cold starts overlap, as all endpoints are created first.
HEALTH_READY_TIMEOUT_S = 600


def lb_health_url(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Settles which health settings the platform honors, and what `requestUrls.health`
    answers once a worker is up."""
    run = _LbRun("lb_health_url", target, rec, ctx)
    created = {
        trial: run.lb_endpoint(
            f"create endpoint {trial}",
            run.lb_body(f"h{i}", workers=ONE_WORKER, env=env),
        )
        for i, (trial, env) in enumerate(HEALTH_TRIALS.items(), 1)
    }
    for trial, endpoint in created.items():
        endpoint_id = _lb_endpoint_id(endpoint)
        ready = run.became_ready(endpoint_id, timeout_s=HEALTH_READY_TIMEOUT_S)
        facts: dict[str, object] = {"ready": ready}
        if ready:
            health = _request_urls(endpoint).get("health")
            if isinstance(health, str):
                base = target.lb_base(endpoint_id)
                path = health[len(base) :] if health.startswith(base) else urlsplit(health).path
            else:
                path = ""
            status, body = run.lb(f"get health url {trial}", endpoint_id, "GET", path or "/")
            facts |= {"status": status, "healthAnsweredByWorker": body == {"status": "healthy"}}
        rec.observe(f"health {trial}", facts)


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

    # workers.max 0, so the image is never pulled; the LB image avoids needing the queue one.
    queue = run.endpoint(
        "create queue endpoint", run.endpoint_body("queue", image=ctx.lb_handler_image)
    )
    run.lb("lb host of queue endpoint", queue["id"], "GET", "/ping", timeout_s=30)


def lb_paused(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Settles what an LB endpoint with `workers.max` 0 answers."""
    run = _LbRun("lb_paused", target, rec, ctx)
    endpoint_id = _lb_endpoint_id(
        run.lb_endpoint("create endpoint", run.lb_body(workers=NO_WORKERS))
    )
    status, _ = run.lb("echo on paused endpoint", endpoint_id, "GET", "/echo", timeout_s=30)
    rec.observe("paused", {"status": status, "answered": status is not None})


def _record_whoami(
    run: _LbRun, label: str, outcome: httpx.Response | TransportFailure
) -> int | None:
    marker = _json_object(outcome).get("worker") if isinstance(outcome, httpx.Response) else None
    worker = run.worker_ordinal(marker) if isinstance(marker, str) else None
    facts = {"worker": worker} if worker is not None else None
    run.rec.lb_step(label, outcome, "GET", "/whoami", facts=facts)
    return worker


def lb_cold_start(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Settles first-request latency and routing after a worker starts failing health."""
    run = _LbRun("lb_cold_start", target, rec, ctx)
    endpoint_id = _lb_endpoint_id(
        run.lb_endpoint(
            "create endpoint", run.lb_body(workers=ONE_WORKER, env={"INIT_SECONDS": "20"})
        )
    )
    started = ctx.clock()
    first = target.lb_request(endpoint_id, "GET", "/whoami", timeout_s=900)
    first_ms = round((ctx.clock() - started) * 1000)
    _record_whoami(run, "first request", first)
    rec.steps[-1].request_ms = first_ms
    _record_whoami(run, "second request", target.lb_request(endpoint_id, "GET", "/whoami"))
    ping_status, _ = run.lb("set ping 503", endpoint_id, "POST", "/control/ping-status?code=503")

    served_after_failure = False
    previous = None
    switched_at = ctx.clock()
    for seconds in range(5, 61, 5):
        ctx.wait(max(0, switched_at + seconds - ctx.clock()))
        outcome = target.lb_request(endpoint_id, "GET", "/whoami", timeout_s=5)
        result = outcome.status_code if isinstance(outcome, httpx.Response) else outcome.kind
        served_after_failure |= isinstance(result, int) and _ok(result)
        if result != previous:
            label = "after ping failure" if previous is None else f"after ping failure {seconds} s"
            _record_whoami(run, label, outcome)
            previous = result

    rec.observe(
        "cold start",
        {
            "firstRequestStatus": first.status_code if isinstance(first, httpx.Response) else None,
            "firstRequestMs": first_ms,
            "servedAfterPingFailure": served_after_failure
            if ping_status is not None and _ok(ping_status)
            else None,
        },
    )


def lb_bad_gateway(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Settles the ingress response when health succeeds but the data port is dead."""
    run = _LbRun("lb_bad_gateway", target, rec, ctx)
    endpoint_id = _lb_endpoint_id(
        run.lb_endpoint(
            "create endpoint",
            run.lb_body(
                workers={"min": 1, "max": 1},
                env={"PORT_HEALTH": "8001", "DATA_PORT_DISABLED": "1"},
            ),
        )
    )
    for attempt in range(1, 4):
        label = "echo with dead data port"
        if attempt > 1:
            ctx.wait(10)
            label += f" {attempt}"
        run.echo(label, endpoint_id, timeout_s=150)


def lb_stream(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Settles whether ingress buffers SSE and a response with a slow body."""
    run = _LbRun("lb_stream", target, rec, ctx)
    endpoint_id = _lb_endpoint_id(
        run.lb_endpoint("create endpoint", run.lb_body(workers=ONE_WORKER))
    )
    run.wait_ready(endpoint_id)

    path = "/sse?n=5&interval=2"
    sse = target.lb_stream(endpoint_id, "GET", path, max_s=60, max_bytes=64 * 1024)
    rec.lb_stream_step("sse", sse, "GET", path)
    events = []
    if isinstance(sse, Capture) and sse.content_type == "text/event-stream":
        events = [ms for ms, line in sse.lines if line.startswith("data:")]
    rec.observe("sse streamed", {"streamed": len(events) > 1 and events[-1] - events[0] >= 4000})

    path = "/slow-body?s=20"
    slow = target.lb_stream(endpoint_id, "GET", path, max_s=60, max_bytes=64 * 1024)
    rec.lb_stream_step("slow body", slow, "GET", path)
    rec.observe(
        "slow body",
        {
            "headersBeforeBody": isinstance(slow, Capture)
            and len(slow.lines) >= 2
            and slow.lines[-1][0] - slow.headers_ms >= 10_000
        },
    )


def lb_payload(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Settles request and response size limits for fixed-length and chunked bodies."""
    run = _LbRun("lb_payload", target, rec, ctx)
    endpoint_id = _lb_endpoint_id(
        run.lb_endpoint("create endpoint", run.lb_body(workers=ONE_WORKER))
    )
    run.wait_ready(endpoint_id)

    chunk = b"a" * MIB
    for size, chunked in ((29, False), (31, False), (31, True)):
        length = size * MIB
        digest = hashlib.sha256()
        for _ in range(size):
            digest.update(chunk)
        content: Iterator[bytes] = (chunk for _ in range(size))
        headers = {} if chunked else {"Content-Length": str(length)}
        label = f"upload {size} MiB " + ("chunked" if chunked else "known length")
        outcome = target.lb_request(
            endpoint_id, "POST", "/upload", headers=headers, content=content
        )
        body = _json_object(outcome) if isinstance(outcome, httpx.Response) else {}
        body_length = body.get("bodyLength")
        facts: dict[str, object] = {
            "bodyLengthMatches": body_length == length,
            "bodyShaMatches": body.get("bodySha256") == digest.hexdigest(),
            "workerSawBytes": isinstance(body_length, int) and body_length > 0,
        }
        if isinstance(body.get("error"), str):
            facts["error"] = body["error"]
        rec.lb_step(label, outcome, "POST", "/upload", facts=facts)

    for size in (29, 31):
        label = f"download {size} MiB"
        path = f"/big?mb={size}"
        result = target.lb_stream(endpoint_id, "GET", path, max_s=150, max_bytes=size * MIB + 1)
        rec.lb_stream_step(label, result, "GET", path)
        captured = isinstance(result, Capture)
        rec.observe(
            label,
            {
                "bytesReceived": result.bytes_received if captured else None,
                "cutShort": result.cut_short if captured else None,
                "status": result.status if captured else None,
            },
        )


def lb_websocket(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Settles upgrade, messages, negotiation, refusal, close and idle behavior."""
    run = _LbRun("lb_websocket", target, rec, ctx)
    endpoint_id = _lb_endpoint_id(
        run.lb_endpoint("create endpoint", run.lb_body(workers=ONE_WORKER))
    )
    run.wait_ready(endpoint_id)
    for label, path, protocols, messages, idle in (
        ("ws echo", "/ws", (), ("hello", b"hello"), 0),
        ("ws subprotocol", "/ws", ("conformance.v1",), (), 0),
        ("ws refused", "/ws?refuse=1", (), (), 0),
        ("ws server close 4001", "/ws?close=4001", (), ("hello",), 0),
        ("ws client close", "/ws", (), (), 0),
        ("ws idle 90 s", "/ws", (), (), 90),
    ):
        result = target.lb_websocket(
            endpoint_id, path, subprotocols=protocols, send=messages, idle_s=idle, max_s=idle + 30
        )
        rec.ws_step(label, result, path)
        if idle:
            rec.observe(
                label,
                {
                    "idleSurvived": result.accepted
                    and idle * 1000 <= result.elapsed_ms < (idle + 30) * 1000
                    and result.closed_by == "client"
                },
            )


def _first_worker_id(run: _LbRun, endpoint_id: str, label: str) -> str | None:
    """Record a `/whoami` and return the response's worker id header (memory only)."""
    outcome = run.target.lb_request(endpoint_id, "GET", "/whoami")
    _record_whoami(run, label, outcome)
    if isinstance(outcome, httpx.Response):
        return outcome.headers.get(WORKER_ID_HEADER)
    return None


# Head start for the hold request, so it reaches the worker before the strict one.
HOLD_HEAD_START_S = 3


def _strict_to_busy_worker(
    run: _LbRun, endpoint_id: str, worker_id: str, *, hold_s: float, timeout_s: float
) -> dict[str, object]:
    """Hold `worker_id` with `/sleep`, then send a strict request to it; record both.

    Returns facts for an observation: how long the strict request took, and whether it
    ended no later than the hold did. A strict request that ended first was served alongside
    the hold (or the hold had not reached the worker yet), so a short wait is evidence
    of waiting only when `strictEndedBeforeHold` is false. The worker id stays in memory.
    """
    holding = Event()
    path = f"/sleep?s={hold_s:g}"
    strict = {WORKER_ID_HEADER: f"strict {worker_id}"}
    hold_ended: list[float] = []

    def hold_worker() -> httpx.Response | TransportFailure:
        holding.set()
        outcome = run.target.lb_request(
            endpoint_id, "GET", path, headers=strict, timeout_s=timeout_s
        )
        hold_ended.append(run.ctx.clock())
        return outcome

    with ThreadPoolExecutor(max_workers=1) as pool:
        hold = pool.submit(hold_worker)
        holding.wait()
        run.ctx.wait(HOLD_HEAD_START_S)
        run.target.lb_hold_started(endpoint_id, worker_id)
        started = run.ctx.clock()
        outcome = run.target.lb_request(
            endpoint_id, "GET", "/whoami", headers=strict, timeout_s=timeout_s
        )
        strict_ended = run.ctx.clock()
        waited_ms = round((strict_ended - started) * 1000)
        _record_whoami(run, "strict to busy worker", outcome)
        run.rec.steps[-1].request_ms = waited_ms
        held = hold.result()
    facts = None
    held_ok = isinstance(held, httpx.Response) and _ok(held.status_code)
    if isinstance(held, httpx.Response) and held_ok:
        facts = {"worker": 1 if held.headers.get(WORKER_ID_HEADER) == worker_id else None}
    run.rec.lb_step("hold worker 1", held, "GET", path, facts=facts)
    both_ok = held_ok and isinstance(outcome, httpx.Response) and _ok(outcome.status_code)
    return {
        "strictWaitedMs": waited_ms,
        # A tie is inconclusive too: the hold may not have been in flight.
        "strictEndedBeforeHold": strict_ended <= hold_ended[0] if both_ok else None,
    }


def _discover_workers(
    run: _LbRun, endpoint_id: str, *, want: int, timeout_s: float = READY_TIMEOUT_S
) -> dict[int, str]:
    """Find up to `want` workers, unrecorded: worker ordinal -> platform worker id.

    The platform may send every idle-time request to the same worker, so each round holds
    a known worker with a strict `/sleep` while a plain `/whoami` looks for another.
    """
    found: dict[int, str] = {}

    def whoami(headers: dict[str, str] | None = None) -> None:
        outcome = run.target.lb_request(
            endpoint_id, "GET", "/whoami", headers=headers, timeout_s=30
        )
        if not isinstance(outcome, httpx.Response) or outcome.status_code != 200:
            return
        marker = _json_object(outcome).get("worker")
        worker_id = outcome.headers.get(WORKER_ID_HEADER)
        if isinstance(marker, str) and worker_id:
            found.setdefault(run.worker_ordinal(marker), worker_id)

    deadline = run.ctx.clock() + timeout_s
    while len(found) < want and run.ctx.clock() < deadline:
        if not found:
            whoami()
            run.ctx.sleep(READY_INTERVAL_S)
            continue
        held = next(iter(found.values()))
        strict = {WORKER_ID_HEADER: f"strict {held}"}
        with ThreadPoolExecutor(max_workers=1) as pool:
            hold = pool.submit(
                run.target.lb_request,
                endpoint_id,
                "GET",
                "/sleep?s=10",
                headers=strict,
                timeout_s=60,
            )
            run.ctx.wait(HOLD_HEAD_START_S)
            run.target.lb_hold_started(endpoint_id, held)
            whoami()
            hold.result()
        if len(found) < want:
            run.ctx.sleep(READY_INTERVAL_S)
    return found


def lb_affinity(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Settles soft and strict worker selection, including strict affinity while busy."""
    run = _LbRun("lb_affinity", target, rec, ctx)
    endpoint_id = _lb_endpoint_id(
        run.lb_endpoint("create endpoint", run.lb_body(workers={"min": 2, "max": 2}))
    )
    run.wait_ready(endpoint_id)
    discovered = _discover_workers(run, endpoint_id, want=2)

    def whoami(
        affinity: str | None = None, *, timeout_s: float = 150
    ) -> httpx.Response | TransportFailure:
        headers = {WORKER_ID_HEADER: affinity} if affinity is not None else None
        return target.lb_request(
            endpoint_id, "GET", "/whoami", headers=headers, timeout_s=timeout_s
        )

    workers_seen: set[int] = set()
    worker_ids: dict[int, str] = dict(discovered)
    header_present = False
    for attempt in range(1, 7):
        outcome = whoami()
        worker = _record_whoami(run, "whoami" if attempt == 1 else f"whoami {attempt}", outcome)
        if worker is not None:
            workers_seen.add(worker)
        if isinstance(outcome, httpx.Response) and (
            worker_id := outcome.headers.get(WORKER_ID_HEADER)
        ):
            header_present = True
            if worker is not None:
                worker_ids.setdefault(worker, worker_id)
    rec.observe(
        "affinity",
        {
            "workersDiscovered": len(discovered),
            "workersSeen": len(workers_seen),
            "responseHeaderPresent": header_present,
        },
    )

    worker_one = worker_ids.get(1)
    worker_two = worker_ids.get(2)
    unknown = "conformance-unknown-worker"
    if worker_one:
        for attempt in range(1, 4):
            label = "soft to worker 1" if attempt == 1 else f"soft to worker 1 attempt {attempt}"
            _record_whoami(run, label, whoami(worker_one))
    _record_whoami(run, "soft to unknown", whoami(unknown))
    if worker_two:
        _record_whoami(run, "strict to worker 2", whoami(f"strict {worker_two}"))
    invalid = whoami(f"strict {unknown}")
    _record_whoami(run, "strict to unknown", invalid)
    run.checkpoint(
        "strict to unknown: rejected with a 4xx",
        isinstance(invalid, httpx.Response) and _rejected(invalid.status_code),
    )

    busy: dict[str, object] = {"strictWaitedMs": None, "strictEndedBeforeHold": None}
    if worker_one:
        busy = _strict_to_busy_worker(run, endpoint_id, worker_one, hold_s=20, timeout_s=60)
    rec.observe("strict to busy worker", busy)
    if worker_two:
        _record_whoami(run, "strict-resume to worker 2", whoami(f"strict-resume {worker_two}"))


# --- slow scenarios ------------------------------------------------------------------------


def lb_no_workers(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Settles what a request gets when no worker becomes ready: status, body, wait."""
    run = _LbRun("lb_no_workers", target, rec, ctx)
    endpoint_id = _lb_endpoint_id(
        run.lb_endpoint(
            "create endpoint",
            run.lb_body(workers=ONE_WORKER, env={"INIT_SECONDS": "100000"}),  # never ready
        )
    )
    started = ctx.clock()
    status, _ = run.lb("request with no ready worker", endpoint_id, "GET", "/echo", timeout_s=200)
    rec.observe(
        "no workers",
        {"status": status, "requestMs": round((ctx.clock() - started) * 1000)},
    )


def lb_processing_timeout(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Settles the processing deadline: endpoint `timeout` vs the documented 5.5 min, and
    a response that is still sending its body."""
    run = _LbRun("lb_processing_timeout", target, rec, ctx)
    endpoint_id = _lb_endpoint_id(
        run.lb_endpoint("create endpoint", run.lb_body(workers=ONE_WORKER, timeout=30000))
    )
    run.wait_ready(endpoint_id)
    run.lb("sleep 60 with endpoint timeout 30 s", endpoint_id, "GET", "/sleep?s=60", timeout_s=120)
    status, _ = run.mgmt(
        "patch timeout 0", "PATCH", f"/v2/serverless/{endpoint_id}", json={"timeout": 0}
    )
    run.lb("sleep 400 default timeout", endpoint_id, "GET", "/sleep?s=400", timeout_s=420)
    path = "/slow-body?s=400"
    slow = target.lb_stream(endpoint_id, "GET", path, max_s=420, max_bytes=64 * 1024)
    rec.lb_stream_step("slow body 400", slow, "GET", path)
    rec.observe(
        "processing timeout",
        {
            "timeoutPatchStatus": status,
            "endedAfterHeadersMs": slow.elapsed_ms - slow.headers_ms
            if isinstance(slow, Capture)
            else None,
            "slowBodyCompleted": isinstance(slow, Capture)
            and not slow.cut_short
            and len(slow.lines) >= 2,
        },
    )


def lb_affinity_timeout(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Settles how long strict affinity waits for a busy worker, and what it answers."""
    run = _LbRun("lb_affinity_timeout", target, rec, ctx)
    endpoint_id = _lb_endpoint_id(
        run.lb_endpoint("create endpoint", run.lb_body(workers={"min": 1, "max": 1}))
    )
    run.wait_ready(endpoint_id)
    worker_id = _first_worker_id(run, endpoint_id, "whoami")
    busy: dict[str, object] = {"strictWaitedMs": None, "strictEndedBeforeHold": None}
    if worker_id:
        busy = _strict_to_busy_worker(run, endpoint_id, worker_id, hold_s=400, timeout_s=420)
    rec.observe("strict wait", {"responseHeaderPresent": worker_id is not None, **busy})


_LB_FREE = "free: workers.max 0, ~5 s wall clock"
_LB_WARM = "LB cold start (up to ~15 min wall clock, usually 1-3) + ~1 min CPU worker"

LB_SCENARIOS: dict[str, Scenario] = {
    s.name: s
    for s in (
        Scenario("lb_crud", "lb", lb_crud, _LB_FREE),
        Scenario("lb_requests", "lb", lb_requests, _LB_WARM),
        Scenario(
            "lb_health_url",
            "lb",
            lb_health_url,
            "3 LB cold starts in parallel (up to 30 min if none comes up), 1 CPU worker each",
        ),
        Scenario("lb_kind_mismatch", "lb", lb_kind_mismatch, _LB_WARM),
        Scenario("lb_paused", "lb", lb_paused, "free: workers.max 0, up to 30 s wall clock"),
        Scenario("lb_cold_start", "lb", lb_cold_start, "LB cold start + 1 min health polling"),
        Scenario(
            "lb_bad_gateway", "lb", lb_bad_gateway, "1 CPU worker, 3 requests up to 150 s each"
        ),
        Scenario("lb_stream", "lb", lb_stream, "LB cold start + 30 s streaming on 1 CPU worker"),
        Scenario("lb_payload", "lb", lb_payload, "LB cold start + 151 MiB across 5 requests"),
        Scenario("lb_websocket", "lb", lb_websocket, "LB cold start + 90 s idle on 1 CPU worker"),
        Scenario("lb_affinity", "lb", lb_affinity, "2 CPU workers + a 20 s busy-worker trial"),
        Scenario(
            "lb_no_workers",
            "lb",
            lb_no_workers,
            "1 CPU worker that never turns healthy, up to 200 s wall clock",
            slow=True,
        ),
        Scenario(
            "lb_processing_timeout",
            "lb",
            lb_processing_timeout,
            f"{_LB_WARM} + up to ~16 min of held requests",
            slow=True,
        ),
        Scenario(
            "lb_affinity_timeout",
            "lb",
            lb_affinity_timeout,
            f"{_LB_WARM} + a 400 s busy-worker hold",
            slow=True,
        ),
    )
}

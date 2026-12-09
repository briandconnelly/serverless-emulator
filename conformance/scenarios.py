"""Conformance scenarios, the recorder that turns their responses into fixtures, and the
context they run in.

A scenario talks to a `Target` through a `_Run`, recording each response under a stable
step label. Checkpoints assert only what holds on both targets whatever the unknowns
turn out to be (documented outcomes, creates succeeding, a GET after DELETE being 404);
anything the probe is meant to discover is recorded as a step or an observation, never
checked. Management scenarios use `workers.max` 0, so nothing runs or bills. Inputs are
synthetic. See conformance/README.md for the scenario list.
"""

import json
import re
import secrets
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Literal

import httpx

from conformance.normalize import JOB_STATUSES, header_name, normalize, normalize_path, snapshot
from conformance.targets import (
    API_KEY,
    OMIT,
    Api,
    Capture,
    Target,
    TransportFailure,
    WsCapture,
)

TERMINAL = frozenset({"COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"})
LIST_KEYS = ("templates", "endpoints")
MASKED = "<masked>"
# Response headers an LB step counts: repeats (`set-cookie`) and the platform's worker id.
HEADER_COUNTS = ("set-cookie", "x-runpod-worker-id")
# Upper snake case (`IN_QUEUE`) or lower snake case with an underscore (`not_found`).
ENUM_LIKE = re.compile(r"^(?:[A-Z][A-Z0-9_]*|[a-z]+(?:_[a-z]+)+)$")
_SSE_LITERALS = frozenset({"[DONE]"})
_SSE_FIELDS = frozenset({"event", "id", "retry"})
DEFAULT_VLLM_IMAGE = "conformance-vllm:dev"
DEFAULT_VLLM_MODEL = "Qwen/Qwen2.5-0.5B-Instruct"
DEFAULT_LB_HANDLER_IMAGE = "conformance-lb-handler:dev"


class CheckpointError(Exception):
    """A scenario's assertion about its own observations failed; the run fails."""


@dataclass
class RawStep:
    """One recorded response, unnormalized. Held in memory only, never written."""

    label: str
    method: str
    path: str
    # None when the request never got an HTTP status (`transport` says why).
    status: int | None
    content_type: str | None
    body: object
    elapsed_ms: int
    request_ms: int | None = None
    capture: Capture | None = None
    # LB steps: the transport failure kind, response header names (never values), and
    # counts of headers that may repeat or carry ids.
    transport: str | None = None
    header_names: list[str] | None = None
    header_counts: dict[str, int] | None = None
    # `body` holds facts the scenario already reduced: exported with `snapshot`, so
    # booleans and numbers keep their values.
    facts: bool = False
    message_ms: list[int] | None = None


class Recorder:
    """Records a scenario's responses and reduces them to a fixture.

    Normalization happens in `fixture()`, once every created id is known: list steps keep
    only items the scenario created (ids registered with `register_id`) and mask their
    `pagination`, so fixtures do not depend on other resources in the account.
    """

    def __init__(
        self,
        allowed_keys: frozenset[str],
        literals: Mapping[str, frozenset[str]],
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._allowed_keys = allowed_keys
        self._literals = literals
        self._clock = clock
        self._start = clock()
        self.ids: set[str] = set()
        self.steps: list[RawStep] = []
        self._observations: dict[str, dict[str, object]] = {}

    def register_id(self, resource_id: str) -> None:
        self.ids.add(resource_id)

    def _check_label(self, label: str) -> None:
        if any(s.label == label for s in self.steps):
            raise ValueError(f"duplicate step label {label!r}")

    def step(self, label: str, response: httpx.Response, method: str, path: str) -> dict:
        """Record `response`, including arrays. Return its JSON object body, or `{}`."""
        self._check_label(label)
        body: object = None
        if response.content:
            try:
                body = response.json()
            except ValueError:
                body = "<non-json>"
        content_type = response.headers.get("content-type")
        try:
            request_ms = round(response.elapsed.total_seconds() * 1000)
        except RuntimeError:
            # Responses constructed directly by a fake do not have HTTPX timings.
            request_ms = None
        self.steps.append(
            RawStep(
                label=label,
                method=method,
                path=path,
                status=response.status_code,
                content_type=content_type.split(";")[0].strip() if content_type else None,
                body=body,
                elapsed_ms=self._elapsed_ms(),
                request_ms=request_ms,
            )
        )
        return body if isinstance(body, dict) else {}

    def stream_step(self, label: str, capture: Capture, method: str, path: str) -> None:
        """Record an SSE capture, or its JSON body when the server answered with JSON.

        SSE blocks become the fixture step's `body`. `timings` keeps the request-relative
        header and line times. Raw lines stay in memory, just like an ordinary raw body.
        """
        self._check_label(label)
        body: object = None
        if capture.content_type != "text/event-stream" and capture.lines:
            try:
                body = json.loads("\n".join(line for _, line in capture.lines))
            except ValueError:
                body = "<non-json>"
        self.steps.append(
            RawStep(
                label=label,
                method=method,
                path=path,
                status=capture.status,
                content_type=capture.content_type,
                body=body,
                elapsed_ms=self._elapsed_ms(),
                request_ms=capture.elapsed_ms,
                capture=capture,
            )
        )

    def lb_step(
        self,
        label: str,
        outcome: httpx.Response | TransportFailure,
        method: str,
        path: str,
        *,
        facts: Mapping[str, object] | None = None,
    ) -> dict:
        """Record an LB response or transport failure. Return its JSON object body, or `{}`.

        Header values are never kept: only names (see `header_name`) and the counts of
        `HEADER_COUNTS`. With `facts`, the step's body is those facts (the scenario's
        reduction of the raw body, e.g. booleans instead of hashes) instead of the
        allowlisted raw body.
        """
        if isinstance(outcome, TransportFailure):
            self._check_label(label)
            self.steps.append(
                RawStep(
                    label=label,
                    method=method,
                    path=path,
                    status=None,
                    content_type=None,
                    body=None,
                    elapsed_ms=self._elapsed_ms(),
                    transport=outcome.kind,
                )
            )
            return {}
        body = self.step(label, outcome, method, path)
        raw = self.steps[-1]
        names = [name.lower() for name, _ in outcome.headers.multi_items()]
        raw.header_names = sorted({header_name(name) for name in names})
        raw.header_counts = {name: names.count(name) for name in HEADER_COUNTS}
        if facts is not None:
            raw.body = dict(facts)
            raw.facts = True
        return body

    def lb_stream_step(
        self, label: str, capture: Capture | TransportFailure, method: str, path: str
    ) -> None:
        """`stream_step` for an LB stream, or the transport failure that prevented one."""
        if isinstance(capture, TransportFailure):
            self.lb_step(label, capture, method, path)
        else:
            self.stream_step(label, capture, method, path)

    def ws_step(self, label: str, capture: WsCapture, path: str) -> None:
        """Record a WebSocket session as a summary: types and lengths, never contents."""
        self._check_label(label)
        self.steps.append(
            RawStep(
                label=label,
                method="WEBSOCKET",
                path=path,
                status=101 if capture.accepted else capture.handshake_status,
                content_type=None,
                body={
                    "accepted": capture.accepted,
                    "handshakeStatus": capture.handshake_status,
                    "subprotocolSelected": capture.subprotocol is not None,
                    "received": [[kind, length] for _, kind, length in capture.received],
                    "closeCode": capture.close_code,
                    "closedBy": capture.closed_by,
                },
                elapsed_ms=self._elapsed_ms(),
                request_ms=capture.elapsed_ms,
                facts=True,
                message_ms=[ms for ms, _, _ in capture.received],
                transport=capture.transport,
            )
        )

    def _elapsed_ms(self) -> int:
        return round((self._clock() - self._start) * 1000)

    def observe(self, label: str, facts: dict[str, object]) -> None:
        """Record facts the scenario derived (e.g. a returned default, a visibility flag).

        Fact names are kept; values are reduced with `snapshot`, so numbers, booleans and
        `""` survive but other strings are masked unless literal.
        """
        self._observations.setdefault(label, {}).update(facts)

    def unlisted_literals(self) -> set[tuple[str, str]]:
        """Label-like `(key, value)` pairs whose key has a closed set that lacks the value
        (e.g. a job status the design does not list).

        Normalization masks these; the CLI prints them (never writes them) so the closed
        set can be extended. Only `ENUM_LIKE` values qualify, so URLs, ids and free text
        that share a key name (`requestUrls.status`) are never shown.
        """
        found: set[tuple[str, str]] = set()

        def walk(value: object, key: str | None) -> None:
            if isinstance(value, dict):
                for name, item in value.items():
                    walk(item, name)
            elif isinstance(value, list):
                for item in value:
                    walk(item, key)
            elif isinstance(value, str) and key is not None and key in self._literals:
                if value not in self._literals[key] and ENUM_LIKE.match(value):
                    found.add((key, value))

        for raw in self.steps:
            walk(raw.body, None)
        return found

    def _body(self, body: object) -> object:
        if body == "<non-json>":
            return body
        if isinstance(body, dict) and "pagination" in body:
            body = {
                **body,
                **{
                    key: [i for i in body[key] if isinstance(i, dict) and i.get("id") in self.ids]
                    for key in LIST_KEYS
                    if isinstance(body.get(key), list)
                },
            }
        out = normalize(body, self._allowed_keys, self._literals, ids=self.ids)
        if isinstance(out, dict) and isinstance(out.get("pagination"), dict):
            out["pagination"] = {key: MASKED for key in out["pagination"]}
        return out

    def _sse_events(self, capture: Capture) -> list[dict[str, object]]:
        events: list[dict[str, object]] = []
        fields: list[str] = []
        data: list[str] = []

        def add_block() -> None:
            event: dict[str, object] = {"fields": fields.copy()}
            if data:
                payload = "\n".join(data)
                try:
                    event["data"] = self._body(json.loads(payload))
                except ValueError:
                    event["data"] = payload if payload in _SSE_LITERALS else "<non-json>"
            events.append(event)
            fields.clear()
            data.clear()

        for _, line in capture.lines:
            if not line:
                add_block()
                continue
            name, _, value = line.partition(":")
            if name == "data":
                fields.append(name)
                data.append(value.removeprefix(" "))
            elif name in _SSE_FIELDS:
                fields.append(name)
            else:
                fields.append("comment" if line.startswith(":") else "<unknown>")
        if fields:
            add_block()
            events[-1]["terminated"] = False
        return events

    def fixture(self, scenario: str, source: str = "public Runpod API") -> dict:
        steps = []
        for raw in self.steps:
            body = (
                snapshot(raw.body, self._allowed_keys, self._literals, ids=self.ids)
                if raw.facts
                else self._body(raw.body)
            )
            step: dict[str, Any] = {
                "label": raw.label,
                "method": raw.method,
                "path": normalize_path(raw.path, self.ids),
                "status": raw.status,
                "contentType": raw.content_type,
                "body": body,
                # Evidence for the probe, not contract: comparisons ignore these.
                "elapsedMs": raw.elapsed_ms,
            }
            if raw.transport is not None:
                step["transport"] = raw.transport
            if raw.header_names is not None:
                step["headerNames"] = raw.header_names
                step["headerCounts"] = raw.header_counts
            timings: dict[str, object] = {}
            if raw.message_ms is not None:
                timings["messageMs"] = raw.message_ms
            if raw.request_ms is not None:
                timings["requestMs"] = raw.request_ms
            if isinstance(raw.body, dict):
                timings.update(
                    {
                        key: raw.body[key]
                        for key in ("delayTime", "executionTime")
                        if isinstance(raw.body.get(key), int | float)
                        and not isinstance(raw.body.get(key), bool)
                    }
                )
            if raw.capture is not None:
                step["cutShort"] = raw.capture.cut_short
                timings["headersMs"] = raw.capture.headers_ms
                timings["lineMs"] = [ms for ms, _ in raw.capture.lines]
                if raw.content_type == "text/event-stream":
                    step["body"] = self._sse_events(raw.capture)
            if timings:
                step["timings"] = timings
            steps.append(step)
        observations = {
            label: {
                name: snapshot(value, self._allowed_keys, self._literals, ids=self.ids)
                for name, value in facts.items()
            }
            for label, facts in self._observations.items()
        }
        return {
            "scenario": scenario,
            "observedOn": date.today().isoformat(),
            "source": source,
            "steps": steps,
            "observations": observations,
        }


@dataclass
class ScenarioContext:
    handler_image: str
    # (kind, id) of every created resource, kind "endpoint" or "template", for cleanup.
    created: list[tuple[str, str]] = field(default_factory=list)
    # Synthetic name for each created id: reports show these, never real ids.
    names: dict[str, str] = field(default_factory=dict)
    # (kind, name) of every create sent, for cleanup's sweep by name.
    attempted: list[tuple[str, str]] = field(default_factory=list)
    # (kind, name) of creates that may exist without a tracked id: a 2xx without an id,
    # or a request that failed after it was sent (e.g. a client timeout).
    untracked: list[tuple[str, str]] = field(default_factory=list)
    checkpoints: list[tuple[str, bool]] = field(default_factory=list)
    # Per-run token in every name this run sends: the real API keeps a deleted endpoint's
    # name reserved, so a repeated name fails the next run's create. Recorded fixtures
    # mask names, so the token never reaches them.
    token: str = field(default_factory=lambda: secrets.token_hex(4))
    sleep: Callable[[float], None] = time.sleep
    clock: Callable[[], float] = time.monotonic
    vllm_image: str = DEFAULT_VLLM_IMAGE
    vllm_model: str = DEFAULT_VLLM_MODEL
    lb_handler_image: str = DEFAULT_LB_HANDLER_IMAGE

    def wait(self, seconds: float) -> None:
        self.sleep(seconds)

    def checkpoint(self, description: str, ok: bool) -> None:
        self.checkpoints.append((description, ok))
        if not ok:
            raise CheckpointError(description)

    def poll[T](
        self,
        fn: Callable[[], T],
        until: Callable[[T], bool],
        timeout_s: float = 120,
        interval_s: float = 0.5,
    ) -> T:
        """Call `fn` every `interval_s` until `until(result)`; a timeout fails the run."""
        deadline = self.clock() + timeout_s
        while True:
            result = fn()
            if until(result):
                return result
            if self.clock() >= deadline:
                self.checkpoint(f"condition reached within {timeout_s:g} s", False)
            self.sleep(interval_s)


@dataclass
class Scenario:
    name: str
    surface: Literal["management", "jobs", "lb"]
    run: Callable[[Target, Recorder, ScenarioContext], None]
    live_cost: str
    # Excluded unless the CLI gets --include-slow.
    slow: bool = False
    # Excluded unless the CLI gets --include-gpu.
    gpu: bool = False


# --- helpers ---------------------------------------------------------------------------

QUEUE_DELAY = {"type": "QUEUE_DELAY", "queueDelay": 4}
REQUEST_COUNT = {"type": "REQUEST_COUNT", "requestCount": 2}
NO_WORKERS = {"min": 0, "max": 0}
CPU = [{"id": "cpu3c", "vcpuCount": 2}]
GPU = {"pools": ["ADA_24"]}  # the spec's example pool
UNKNOWN_ID = "conformancenoid"
_CREATED_AT = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


def _ok(status: int) -> bool:
    return 200 <= status < 300


def _rejected(status: int) -> bool:
    return 400 <= status < 500


class _Run:
    """One scenario run: the target, recorder and context, plus request helpers."""

    def __init__(self, name: str, target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
        self.name = name
        self.target = target
        self.rec = rec
        self.ctx = ctx

    def resource_name(self, suffix: str = "") -> str:
        """`conformance-<scenario>-<token>[-<suffix>]`, unique to this run."""
        return f"conformance-{self.name}-{self.ctx.token}{'-' + suffix if suffix else ''}"

    def call(
        self,
        label: str,
        api: Api,
        method: str,
        path: str,
        *,
        json: object | None = None,
        headers: dict[str, str] | None = None,
        raw_body: bytes | None = None,
    ) -> tuple[int, dict]:
        response = self.target.request(
            api, method, path, json=json, headers=headers, raw_body=raw_body
        )
        return response.status_code, self.rec.step(label, response, method, path)

    def mgmt(self, label: str, method: str, path: str, **kwargs: Any) -> tuple[int, dict]:
        return self.call(label, "management", method, path, **kwargs)

    def track(self, kind: str, resource_id: str, name: str) -> None:
        """Track a created resource for cleanup; `name` is synthetic (shown in reports)."""
        self.rec.register_id(resource_id)
        self.ctx.created.append((kind, resource_id))
        self.ctx.names[resource_id] = name

    def create(self, label: str, kind: str, body: object, **kwargs: Any) -> tuple[int, dict]:
        """POST a template or endpoint, tracking it for cleanup whenever it was created."""
        path = "/v2/templates" if kind == "template" else "/v2/serverless"
        name = body.get("name") if isinstance(body, dict) else None
        name = name if isinstance(name, str) else f"(unnamed {kind} from step {label!r})"
        self.ctx.attempted.append((kind, name))
        try:
            status, created = self.mgmt(label, "POST", path, json=body, **kwargs)
        except httpx.HTTPError:
            self.ctx.untracked.append((kind, name))  # the server may have created it
            raise
        if _ok(status):
            if isinstance(created.get("id"), str):
                self.track(kind, created["id"], name)
            else:
                self.ctx.untracked.append((kind, name))
        return status, created

    def checkpoint(self, description: str, ok: bool) -> None:
        self.ctx.checkpoint(description, ok)

    def template(self, label: str, **extra: Any) -> str:
        body = {"name": self.resource_name(), "image": self.ctx.handler_image, **extra}
        status, created = self.create(label, "template", body)
        self.checkpoint(f"{label}: 2xx", _ok(status))
        return created["id"]

    def endpoint_body(self, suffix: str = "", **extra: Any) -> dict:
        body: dict[str, Any] = {
            "name": self.resource_name(suffix),
            "type": "QUEUE",
            "workers": dict(NO_WORKERS),
            "scaling": QUEUE_DELAY,
        }
        if "templateId" not in extra:
            body["image"] = self.ctx.handler_image
        if "gpu" not in extra:
            body["cpu"] = CPU
        body.update(extra)
        return body

    def endpoint(self, label: str, body: dict) -> dict:
        status, created = self.create(label, "endpoint", body)
        self.checkpoint(f"{label}: 2xx", _ok(status))
        return created

    def reject(self, label: str, kind: str, body: object) -> None:
        """A create the spec says is rejected: checkpoint a 4xx."""
        status, _ = self.create(label, kind, body)
        self.checkpoint(f"{label}: rejected with a 4xx", _rejected(status))


# --- management scenarios --------------------------------------------------------------


def template_crud(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _Run("template_crud", target, rec, ctx)
    # Minimal create: everything else is a default (Template mapping table).
    status, created = run.create(
        "create template", "template", {"name": run.resource_name(), "image": ctx.handler_image}
    )
    run.checkpoint("create template: 2xx", _ok(status))
    template_id = created["id"]
    rec.observe("template defaults", {"resource": created})
    path = f"/v2/templates/{template_id}"

    status, _ = run.mgmt("get template", "GET", path)
    run.checkpoint("get template: 200", status == 200)
    status, listed = run.mgmt("list templates", "GET", "/v2/templates")
    run.checkpoint("list templates: 200", status == 200)
    run.checkpoint(
        "list templates includes the created template",
        any(t.get("id") == template_id for t in listed.get("templates", [])),
    )

    status, _ = run.mgmt(
        "patch template name and env",
        "PATCH",
        path,
        json={"name": run.resource_name("renamed"), "env": {"CONFORMANCE": "1"}},
    )
    run.checkpoint("patch template name and env: 200", status == 200)

    # Command encoding (Template mapping table: `args`, `entrypoint`, `cmd`).
    entrypoint, cmd = ["python", "-u"], ["handler.py"]
    status, patched = run.mgmt(
        "patch template entrypoint and cmd",
        "PATCH",
        path,
        json={"entrypoint": entrypoint, "cmd": cmd},
    )
    run.checkpoint("patch template entrypoint and cmd: 200", status == 200)
    args = patched.get("args")
    rec.observe(
        "command encoding",
        {
            "argsIsCompactJsonObject": args
            == json.dumps({"entrypoint": entrypoint, "cmd": cmd}, separators=(",", ":")),
            "argsIsJsonObject": isinstance(args, str) and _is_json_object(args),
            "entrypointEchoed": patched.get("entrypoint") == entrypoint,
            "cmdEchoed": patched.get("cmd") == cmd,
        },
    )
    status, patched = run.mgmt(
        "patch template args shell string", "PATCH", path, json={"args": "python -u handler.py"}
    )
    run.checkpoint("patch template args shell string: 200", status == 200)
    rec.observe(
        "shell args",
        {
            "cmdIsShellSplit": patched.get("cmd") == ["python", "-u", "handler.py"],
            "entrypoint": patched.get("entrypoint"),
        },
    )
    status, patched = run.mgmt("patch template clear args", "PATCH", path, json={"args": ""})
    run.checkpoint("patch template clear args: 200", status == 200)
    rec.observe(
        "cleared args",
        {
            "args": patched.get("args"),
            "entrypoint": patched.get("entrypoint"),
            "cmd": patched.get("cmd"),
        },
    )

    status, _ = run.mgmt("delete template", "DELETE", path)
    run.checkpoint("delete template: 2xx", _ok(status))
    status, _ = run.mgmt("get template after delete", "GET", path)
    run.checkpoint("get template after delete: 404", status == 404)


def _is_json_object(text: str) -> bool:
    try:
        return isinstance(json.loads(text), dict)
    except ValueError:
        return False


def _endpoint_facts(resource: dict) -> dict[str, object]:
    created_at = resource.get("createdAt")
    return {
        "resource": resource,
        "createdAtSecondPrecisionUtc": isinstance(created_at, str)
        and bool(_CREATED_AT.match(created_at)),
    }


def endpoint_crud_queue(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _Run("endpoint_crud_queue", target, rec, ctx)
    template_id = run.template("create template", serverless=True)
    created = run.endpoint(
        "create endpoint from template",
        # An explicit idleTimeout shows whether a scaler switch keeps it.
        run.endpoint_body(templateId=template_id, workers={**NO_WORKERS, "idleTimeout": 7}),
    )
    endpoint_id = created["id"]
    rec.observe("endpoint from template", _endpoint_facts(created))
    path = f"/v2/serverless/{endpoint_id}"

    # Endpoint defaults without a template, on the flavor the spec's CPU example uses
    # (its memory settles the docs-vs-spec disagreement in the mapping table). The create
    # is an observation, not a checkpoint: the flavor may not be offered.
    status, minimal = run.create(
        "create minimal endpoint from image",
        "endpoint",
        run.endpoint_body("minimal", cpu=[{"id": "cpu5c", "vcpuCount": 4}]),
    )
    if _ok(status):
        rec.observe("minimal endpoint", _endpoint_facts(minimal))

    status, _ = run.mgmt("get endpoint", "GET", path)
    run.checkpoint("get endpoint: 200", status == 200)
    status, listed = run.mgmt("list endpoints", "GET", "/v2/serverless")
    run.checkpoint("list endpoints: 200", status == 200)
    run.checkpoint(
        "list endpoints includes the created endpoint",
        any(e.get("id") == endpoint_id for e in listed.get("endpoints", [])),
    )

    status, _ = run.mgmt(
        "patch endpoint name", "PATCH", path, json={"name": run.resource_name("renamed")}
    )
    run.checkpoint("patch endpoint name: 200", status == 200)

    # idleTimeout visibility across a scaler switch (Endpoint mapping table).
    status, patched = run.mgmt(
        "patch scaling to REQUEST_COUNT", "PATCH", path, json={"scaling": REQUEST_COUNT}
    )
    run.checkpoint("patch scaling to REQUEST_COUNT: 200", status == 200)
    workers = patched.get("workers", {})
    rec.observe(
        "idleTimeout under REQUEST_COUNT",
        {"idleTimeoutShown": "idleTimeout" in workers, "idleTimeout": workers.get("idleTimeout")},
    )
    status, patched = run.mgmt(
        "patch scaling back to QUEUE_DELAY", "PATCH", path, json={"scaling": QUEUE_DELAY}
    )
    run.checkpoint("patch scaling back to QUEUE_DELAY: 200", status == 200)
    workers = patched.get("workers", {})
    rec.observe(
        "idleTimeout back under QUEUE_DELAY",
        {"idleTimeoutShown": "idleTimeout" in workers, "idleTimeout": workers.get("idleTimeout")},
    )

    status, _ = run.mgmt("delete endpoint", "DELETE", path)
    run.checkpoint("delete endpoint: 2xx", _ok(status))
    status, _ = run.mgmt("get endpoint after delete", "GET", path)
    run.checkpoint("get endpoint after delete: 404", status == 404)


def management_errors(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _Run("management_errors", target, rec, ctx)
    no_auth = {"Authorization": OMIT}
    status, _ = run.mgmt("list templates without auth", "GET", "/v2/templates", headers=no_auth)
    run.checkpoint("list templates without auth: 401", status == 401)
    status, _ = run.mgmt("list endpoints without auth", "GET", "/v2/serverless", headers=no_auth)
    run.checkpoint("list endpoints without auth: 401", status == 401)

    for label, raw in (
        ("create template with malformed JSON", b'{"name": '),
        ("create template with a JSON array body", b"[]"),
    ):
        status, _ = run.create(label, "template", None, raw_body=raw)
        run.checkpoint(f"{label}: rejected with a 4xx", _rejected(status))
    run.reject(
        "create template with unknown field",
        "template",
        {"name": run.resource_name(), "image": ctx.handler_image, "bogus": True},
    )

    for label, path in (
        ("get unknown template", f"/v2/templates/{UNKNOWN_ID}"),
        ("get unknown endpoint", f"/v2/serverless/{UNKNOWN_ID}"),
    ):
        status, _ = run.mgmt(label, "GET", path)
        run.checkpoint(f"{label}: rejected with a 4xx", _rejected(status))
    status, _ = run.mgmt("delete unknown endpoint", "DELETE", f"/v2/serverless/{UNKNOWN_ID}")
    run.checkpoint("delete unknown endpoint: rejected with a 4xx", _rejected(status))


def management_rules(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """One step per supported spec `management.rule.*` row (`endpoint-name-reserved` is in
    `endpoint_name_reserved`), plus the removed `args-shape` row's step, kept as evidence
    for template creates. Rules the spec states are checkpointed as 4xx."""
    run = _Run("management_rules", target, rec, ctx)
    cpu_endpoint = run.endpoint("create cpu endpoint", run.endpoint_body())

    run.reject(
        "rule compute-exactly-one: create with gpu and cpu",
        "endpoint",
        run.endpoint_body("both", gpu=GPU, cpu=CPU),
    )
    neither = run.endpoint_body("neither")
    del neither["cpu"]
    run.reject("rule compute-exactly-one: create with neither gpu nor cpu", "endpoint", neither)

    status, _ = run.mgmt(
        "rule compute-family-immutable: patch cpu endpoint with gpu",
        "PATCH",
        f"/v2/serverless/{cpu_endpoint['id']}",
        json={"gpu": {"count": 1}},
    )
    run.checkpoint(
        "rule compute-family-immutable: patch cpu endpoint with gpu: rejected with a 4xx",
        _rejected(status),
    )

    run.reject(
        "rule cuda-exclusive: create with allowedCudaVersions and minCudaVersion",
        "endpoint",
        run.endpoint_body(
            "cuda", gpu={**GPU, "allowedCudaVersions": ["12.8"], "minCudaVersion": "12.4"}
        ),
    )
    run.reject(
        "rule idle-timeout-request-count: create with idleTimeout on REQUEST_COUNT",
        "endpoint",
        run.endpoint_body("idle", scaling=REQUEST_COUNT, workers={**NO_WORKERS, "idleTimeout": 5}),
    )
    run.reject(
        "rule cpu-vcpu-power-of-two: create with vcpuCount 6",
        "endpoint",
        run.endpoint_body("vcpu", cpu=[{"id": "cpu3c", "vcpuCount": 6}]),
    )
    run.reject(
        "rule mounts-one-kind: create with network and global volumes",
        "endpoint",
        run.endpoint_body(
            "mounts",
            mounts={
                "network": [{"volumeId": "conformancevol1"}],
                "global": [{"volumeId": "conformancevol2"}],
            },
        ),
    )
    run.reject(
        "rule network-volumes-agree: create with disagreeing networkVolumes",
        "endpoint",
        run.endpoint_body(
            "volumes",
            networkVolumes=["conformancevol1"],
            mounts={"network": [{"volumeId": "conformancevol2"}]},
        ),
    )
    # Probed: no args-shape rule exists, and args of neither shape is a 201 (design,
    # Template mapping `args`). The registry cites this step for templates.create.
    run.create(
        "rule args-shape: create template with args of neither shape",
        "template",
        {"name": run.resource_name("args"), "image": ctx.handler_image, "args": '{"foo": 1}'},
    )
    run.reject(
        "rule args-command-agree: create template with args disagreeing with cmd",
        "template",
        {
            "name": run.resource_name("agree"),
            "image": ctx.handler_image,
            "args": "python -u handler.py",
            "cmd": ["python", "other.py"],
        },
    )


def endpoint_name_reserved(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """`management.rule.endpoint-name-reserved` (design, "Probed rules"): a deleted
    endpoint's name stays reserved. Its own scenario, so adding it did not change the
    committed `management_rules` fixture. The second create goes through `create`, so it is
    deleted at cleanup if accepted."""
    run = _Run("endpoint_name_reserved", target, rec, ctx)
    body = run.endpoint_body()
    created = run.endpoint("create endpoint", body)
    status, _ = run.mgmt("delete endpoint", "DELETE", f"/v2/serverless/{created['id']}")
    run.checkpoint("delete endpoint: 2xx", _ok(status))
    run.reject(
        "rule endpoint-name-reserved: create endpoint with a deleted endpoint's name",
        "endpoint",
        dict(body),
    )


def cuda_patch_conflict(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _Run("cuda_patch_conflict", target, rec, ctx)
    created = run.endpoint(
        "create gpu endpoint with minCudaVersion",
        run.endpoint_body(gpu={**GPU, "minCudaVersion": "12.4"}),
    )
    path = f"/v2/serverless/{created['id']}"
    rec.observe("gpu endpoint", {"gpu": created.get("gpu")})
    status, _ = run.mgmt(
        "patch allowedCudaVersions without clearing minCudaVersion",
        "PATCH",
        path,
        json={"gpu": {"allowedCudaVersions": ["12.8"]}},
    )
    run.checkpoint(
        "patch allowedCudaVersions without clearing minCudaVersion: rejected with a 4xx",
        _rejected(status),
    )
    status, patched = run.mgmt(
        "patch allowedCudaVersions clearing minCudaVersion",
        "PATCH",
        path,
        json={"gpu": {"allowedCudaVersions": ["12.8"], "minCudaVersion": ""}},
    )
    run.checkpoint("patch allowedCudaVersions clearing minCudaVersion: 200", status == 200)
    rec.observe("after clearing minCudaVersion", {"gpu": patched.get("gpu")})
    status, _ = run.mgmt("get gpu endpoint after patch", "GET", path)
    run.checkpoint("get gpu endpoint after patch: 200", status == 200)
    status, _ = run.mgmt("delete gpu endpoint", "DELETE", path)
    run.checkpoint("delete gpu endpoint: 2xx", _ok(status))


def template_delete_bound(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Discover which template deleteEndpoint's "bound template" is, and whether DELETE
    of a referenced template is rejected. The probe found the bound template hidden and
    the DELETE a 204 (design: "Bound template")."""
    run = _Run("template_delete_bound", target, rec, ctx)

    def list_templates(label: str) -> list[dict]:
        status, listed = run.mgmt(label, "GET", "/v2/templates")
        run.checkpoint(f"{label}: 200", status == 200)
        return [t for t in listed.get("templates", []) if isinstance(t, dict)]

    def appeared(before: list[dict], after: list[dict], endpoint: dict, label: str) -> list[dict]:
        """Templates new since `before`. Only those whose name carries the endpoint's name
        or id are tracked (and so deleted at cleanup), so a template someone else creates
        meanwhile is never touched."""
        known = {t.get("id") for t in before}
        new = [t for t in after if t.get("id") not in known and t.get("id") not in rec.ids]
        bound = [t for t in new if _names_endpoint(t, endpoint)]
        for template in bound:
            # Its own name may carry the real endpoint id, so report a synthetic one.
            run.track("template", template["id"], f"bound template of {endpoint.get('name')}")
        rec.observe(label, {"newTemplates": len(new), "newTemplatesNamingEndpoint": len(bound)})
        return bound

    before = list_templates("list templates before")
    source_id = run.template("create source template", serverless=True)
    from_template = run.endpoint(
        "create endpoint from template", run.endpoint_body("a", templateId=source_id)
    )
    after_a = list_templates("list templates after endpoint from template")
    bound = appeared(
        before + [{"id": source_id}], after_a, from_template, "templates after endpoint a"
    )
    rec.observe(
        "endpoint from template",
        {
            "sourceTemplateListed": any(t.get("id") == source_id for t in after_a),
            "boundNameHasEndpointId": any(
                from_template.get("id", "") in t.get("name", "") for t in bound
            ),
            "bound": [{"serverless": t.get("serverless"), "disk": t.get("disk")} for t in bound],
        },
    )
    if bound:
        status, _ = run.mgmt("get bound template", "GET", f"/v2/templates/{bound[0]['id']}")
        run.checkpoint("get bound template: 200", status == 200)

    renamed = run.resource_name("a-renamed")
    status, _ = run.mgmt(
        "rename endpoint from template",
        "PATCH",
        f"/v2/serverless/{from_template['id']}",
        json={"name": renamed},
    )
    run.checkpoint("rename endpoint from template: 200", status == 200)
    after_rename = list_templates("list templates after rename")
    bound_ids = {t["id"] for t in bound}
    rec.observe(
        "after rename",
        {
            "boundNameFollowsRename": any(
                renamed in t.get("name", "") for t in after_rename if t.get("id") in bound_ids
            )
        },
    )

    without = run.endpoint("create endpoint without template", run.endpoint_body("b"))
    after_b = list_templates("list templates after endpoint without template")
    bound_b = appeared(after_rename, after_b, without, "templates after endpoint b")

    # deleteTemplate: the spec says it is rejected while "bound to a serverless endpoint".
    # Recorded, not checked: which template is bound is what this scenario discovers. The
    # source-template step always runs, so the registry cites it for templates.delete.
    if bound:
        run.mgmt(
            "delete bound template while endpoint exists",
            "DELETE",
            f"/v2/templates/{bound[0]['id']}",
        )
    run.mgmt(
        "delete referenced source template while endpoint exists",
        "DELETE",
        f"/v2/templates/{source_id}",
    )

    for label, endpoint in (
        ("delete endpoint from template", from_template),
        ("delete endpoint without template", without),
    ):
        status, _ = run.mgmt(label, "DELETE", f"/v2/serverless/{endpoint['id']}")
        run.checkpoint(f"{label}: 2xx", _ok(status))
    after_delete = list_templates("list templates after endpoint deletes")
    remaining = {t.get("id") for t in after_delete}
    rec.observe(
        "after endpoint deletes",
        {
            "boundTemplatesRemaining": len({t["id"] for t in bound + bound_b} & remaining),
            "sourceTemplateListed": source_id in remaining,
        },
    )


def _names_endpoint(template: dict, endpoint: dict) -> bool:
    name = template.get("name", "")
    return isinstance(name, str) and any(
        isinstance(value, str) and value and value in name
        for value in (endpoint.get("name"), endpoint.get("id"))
    )


# --- job scenarios ---------------------------------------------------------------------
# Implemented against the documented job API for the live probe; the emulator now
# implements these routes (Plan 2), and its tests replay the recorded fixtures.
# CPU endpoints, `workers.max` 1 unless stated, the handler image from
# CONFORMANCE_HANDLER_IMAGE (conformance/handler).

COLD_START_TIMEOUT_S = 900
# How long the occupying job sleeps: longer than the waits of the scenarios that use it.
OCCUPY_S = 90
# The live API answers a job submitted to a `workers.max` 0 endpoint with this 409, before
# validating the input, so scenarios that probe validation or queueing use `workers.max` 1.
PAUSED_CODE = "ENDPOINT_PAUSED"


class _JobRun(_Run):
    endpoint_id: str = ""
    template_id: str = ""

    def __init__(self, name: str, target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
        super().__init__(name, target, rec, ctx)
        # The last status body `follow` polled.
        self.last_body: dict[str, Any] = {}
        # The create endpoint response.
        self.created_endpoint: dict[str, Any] = {}

    def setup(
        self,
        *,
        workers_max: int = 1,
        warm: bool = True,
        idle_timeout: int = 30,
        suffix: str = "",
        template_env: dict[str, str] | None = None,
        image: str | None = None,
        **endpoint: Any,
    ) -> str:
        """Create the scenario's template and endpoint (`endpoint` adds body fields);
        optionally wait out a cold start."""
        qualifier = f"{suffix} " if suffix else ""
        template_fields = {} if template_env is None else {"env": template_env}
        self.template_id = self.template(
            f"create {qualifier}template",
            name=self.resource_name(suffix),
            image=image or self.ctx.handler_image,
            serverless=True,
            **template_fields,
        )
        created = self.endpoint(
            f"create {qualifier}endpoint",
            self.endpoint_body(
                suffix,
                templateId=self.template_id,
                # A longer idle timeout keeps the warmed worker for the whole scenario.
                workers={"min": 0, "max": workers_max, "idleTimeout": idle_timeout},
                **endpoint,
            ),
        )
        self.created_endpoint = created
        self.endpoint_id = created["id"]
        if warm:
            self.warm_up()
        return self.endpoint_id

    def jobs(self, label: str, method: str, suffix: str, **kwargs: Any) -> tuple[int, dict]:
        return self.call(label, "jobs", method, f"/v2/{self.endpoint_id}/{suffix}", **kwargs)

    def submit(
        self,
        label: str,
        job_input: object,
        *,
        sync: bool = False,
        query: str = "",
        policy: dict | None = None,
    ) -> tuple[int, dict]:
        body: dict[str, object] = {"input": job_input}
        if policy is not None:
            body["policy"] = policy
        status, response = self.jobs(
            label, "POST", ("runsync" if sync else "run") + query, json=body
        )
        if isinstance(response.get("id"), str):
            self.rec.register_id(response["id"])
        return status, response

    def warm_up(self) -> None:
        """Run one unrecorded echo job, so later timings exclude the image pull."""
        path = f"/v2/{self.endpoint_id}/run"
        response = self.target.request(
            "jobs", "POST", path, json={"input": {"mode": "echo", "value": "warm"}}
        )
        job_id = response.json().get("id") if _ok(response.status_code) else None
        self.checkpoint("warm-up job accepted", isinstance(job_id, str))
        final = self.ctx.poll(
            lambda: self._raw_status(str(job_id)),
            lambda s: s in TERMINAL or s is None,
            timeout_s=COLD_START_TIMEOUT_S,
            interval_s=2,
        )
        self.checkpoint("warm-up job completed", final == "COMPLETED")

    def occupy(self) -> str:
        """Hold the single warmed worker with a long sleep job, so jobs submitted after it
        stay IN_QUEUE. Returns its id; pair with `release`."""
        status, response = self.submit("run occupying sleep", _sleep(OCCUPY_S))
        job_id = _job_id(self, "run occupying sleep", status, response)
        seen = self.follow("occupier", job_id, until=frozenset({"IN_PROGRESS"}) | TERMINAL)
        self.checkpoint("occupying job reached IN_PROGRESS", seen[-1:] == ["IN_PROGRESS"])
        return job_id

    def release(self, job_id: str) -> None:
        """Cancel the occupying job so no worker keeps running."""
        status, _ = self.jobs("cancel occupying job", "POST", f"cancel/{job_id}")
        self.checkpoint("cancel occupying job: 2xx", _ok(status))

    def not_paused(self, label: str, status: int, response: dict) -> None:
        """Checkpoint that a submission was judged on its merits, not refused as paused."""
        self.checkpoint(
            f"{label}: not the {PAUSED_CODE} pause",
            not (status == 409 and response.get("code") == PAUSED_CODE),
        )

    def _raw_status(self, job_id: str) -> str | None:
        response = self.target.request("jobs", "GET", f"/v2/{self.endpoint_id}/status/{job_id}")
        if not _ok(response.status_code):
            return None
        return response.json().get("status")

    def follow(
        self,
        prefix: str,
        job_id: str,
        *,
        until: frozenset[str] = TERMINAL,
        timeout_s: float = 120,
        required: bool = True,
    ) -> list[str | None]:
        """Poll status every 0.5 s, recording a step each time the status changes, until a
        status in `until` or a non-2xx response. Returns the distinct statuses seen (None
        for a body without one) and leaves the last body polled in `last_body`.

        Running out of `timeout_s` fails the run, unless `required` is False: then it
        returns what it saw so far (for a gate whose miss makes a trial inconclusive)."""
        path = f"/v2/{self.endpoint_id}/status/{job_id}"
        seen: list[str | None] = []
        last: tuple[int, object] | None = None
        deadline = self.ctx.clock() + timeout_s
        while True:
            response = self.target.request("jobs", "GET", path)
            body = response.json() if response.content and _is_json(response) else {}
            self.last_body = body if isinstance(body, dict) else {}
            # An error body's `status` is the HTTP status, not a job status.
            raw = self.last_body.get("status") if _ok(response.status_code) else None
            status = raw if isinstance(raw, str) else None
            key = (response.status_code, status)
            if key != last:
                last = key
                shown = status if status in JOB_STATUSES else "other"
                label = f"{prefix} status {len(seen) + 1} {shown}"
                if not _ok(response.status_code):
                    label = f"{prefix} status {len(seen) + 1} http {response.status_code}"
                self.rec.step(label, response, "GET", path)
                seen.append(status)
            if status in until or not _ok(response.status_code):
                return seen
            if self.ctx.clock() >= deadline:
                if not required:
                    return seen
                self.checkpoint(f"condition reached within {timeout_s:g} s", False)
            self.ctx.sleep(0.5)


def _is_json(response: httpx.Response) -> bool:
    try:
        response.json()
    except ValueError:
        return False
    return True


def _echo(value: object = "conformance") -> dict:
    return {"mode": "echo", "value": value}


def _sleep(seconds: float) -> dict:
    return {"mode": "sleep", "seconds": seconds, "value": "conformance"}


def _job_id(run: _JobRun, label: str, status: int, response: dict) -> str:
    run.checkpoint(f"{label}: 2xx with a job id", _ok(status) and "id" in response)
    return response["id"]


def run_status_lifecycle(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _JobRun("run_status_lifecycle", target, rec, ctx)
    run.setup()
    status, response = run.submit("run sleep 5", _sleep(5))
    job_id = _job_id(run, "run sleep 5", status, response)
    seen = run.follow("lifecycle", job_id)
    run.checkpoint(
        "lifecycle includes IN_PROGRESS then COMPLETED",
        "IN_PROGRESS" in seen and seen[-1] == "COMPLETED",
    )


def runsync_wait_expiry(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _JobRun("runsync_wait_expiry", target, rec, ctx)
    run.setup()
    # What `/runsync` answers when `wait` expires first is the unknown being probed.
    _, response = run.submit(
        "runsync sleep 10 wait 2000", _sleep(10), sync=True, query="?wait=2000"
    )
    if isinstance(response.get("id"), str):
        seen = run.follow("after runsync", response["id"])
        run.checkpoint("job eventually COMPLETED", seen[-1:] == ["COMPLETED"])


def runsync_retention(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _JobRun("runsync_retention", target, rec, ctx)
    run.setup()
    status, response = run.submit("runsync echo", _echo(), sync=True)
    run.checkpoint("runsync echo: COMPLETED", _ok(status) and response.get("status") == "COMPLETED")
    ctx.wait(70)
    run.jobs("status after 70 s", "GET", f"status/{response['id']}")


def ttl_expiry_in_queue(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _JobRun("ttl_expiry_in_queue", target, rec, ctx)
    run.setup()  # workers.max 1, warmed
    occupier = run.occupy()  # the job below stays queued behind it
    status, response = run.submit("run with ttl 10000", _echo(), policy={"ttl": 10000})
    job_id = _job_id(run, "run with ttl 10000", status, response)
    before, body = run.jobs("status before ttl", "GET", f"status/{job_id}")
    run.checkpoint(
        "job is still IN_QUEUE before its ttl", _ok(before) and body.get("status") == "IN_QUEUE"
    )
    ctx.wait(15)
    run.jobs("status after ttl", "GET", f"status/{job_id}")
    run.release(occupier)


# Timeout trials: limits of 10 s against a 60 s job leave a wide margin either way (the
# first probe's 5 s limits on a 10 s job were never enforced). A worker may keep running a
# timed-out job's handler, so the next trial first waits for the worker to be free.
# The re-probe found that a timed-out job ends FAILED, never TIMED_OUT (design, "Probed
# rules"), so the TIMED_OUT checks below never fired live: no worker wait ran, the retry
# took the policy-only trial, and the verdict booleans read false. Changing them would
# change the recorded steps, so they stay as recorded.
TIMEOUT_LIMIT_MS = 10_000
TIMEOUT_JOB_S = 60
# Each follow also covers a cold start, should the worker have scaled down meanwhile; it
# costs nothing otherwise, and `delayTime` shows one.
TIMEOUT_FOLLOW_S = COLD_START_TIMEOUT_S + 180
# Above the longest worker-free wait (a 60 s sleep's rest plus the margin), so the warmed
# worker does not scale down between trials.
TIMEOUT_IDLE_S = 120
# After POST /retry, how long the status may keep showing the first attempt's terminal
# status before the requeue shows.
RETRY_REQUEUE_S = 15
# Slack on top of a timed-out job's remaining sleep when waiting for a free worker.
FREE_WORKER_MARGIN_S = 5
ACTIVE = frozenset({"IN_QUEUE", "IN_PROGRESS"})


def _number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return value


def _set_endpoint_timeout(run: _JobRun, timeout_ms: int) -> None:
    """PATCH the endpoint `timeout` and record what the PATCH response and a GET show (a
    worker that kept the old value would look like an unenforced limit)."""
    label = f"patch endpoint timeout {timeout_ms}"
    path = f"/v2/serverless/{run.endpoint_id}"
    status, patched = run.mgmt(label, "PATCH", path, json={"timeout": timeout_ms})
    run.checkpoint(f"{label}: 200", status == 200)
    _, fetched = run.mgmt(f"get endpoint after timeout {timeout_ms}", "GET", path)
    run.rec.observe(
        "endpoint timeout settings",
        {
            f"patch{timeout_ms}ResponseTimeout": _number(patched.get("timeout")),
            f"patch{timeout_ms}GetTimeout": _number(fetched.get("timeout")),
        },
    )


@dataclass
class _Trial:
    """One timeout trial: its job and what the last status poll showed."""

    name: str
    job_id: str
    status: str | None
    body: dict[str, Any]

    def facts(self) -> dict[str, object]:
        """Terminal status and timings, for an observation."""
        return {
            "status": self.status,
            "delayTime": self.body.get("delayTime"),
            "executionTime": self.body.get("executionTime"),
        }


def _timeout_trial(run: _JobRun, name: str, seconds: float, policy: dict | None) -> _Trial:
    """Submit a sleep job and follow it to a terminal status (recorded steps, never a
    checkpoint on which one)."""
    status, response = run.submit(f"{name} run", _sleep(seconds), policy=policy)
    job_id = _job_id(run, f"{name} run", status, response)
    seen = run.follow(name, job_id, timeout_s=TIMEOUT_FOLLOW_S)
    return _Trial(name, job_id, seen[-1] if seen else None, run.last_body)


def _free_worker(run: _JobRun, trial: _Trial, key: str, job_seconds: float) -> None:
    """After a `TIMED_OUT` trial, poll `/health` every second until no job is in progress
    and no worker is running, bounded by the rest of the job's sleep (plus a margin): its
    handler may still be running. The last health answer is a recorded step and the wait
    an observation (`worker wait`); not reaching idle is evidence, not a failure."""
    if trial.status != "TIMED_OUT":
        return
    executed_ms = _number(trial.body.get("executionTime")) or 0
    bound_s = max(job_seconds - executed_ms / 1000, 0) + FREE_WORKER_MARGIN_S
    path = f"/v2/{run.endpoint_id}/health"
    start = run.ctx.clock()
    while True:
        response = run.target.request("jobs", "GET", path)
        body = response.json() if _ok(response.status_code) and _is_json(response) else {}
        body = body if isinstance(body, dict) else {}
        jobs, workers = body.get("jobs") or {}, body.get("workers") or {}
        # `running` may count a warm worker that is idle, so an idle worker also counts.
        idle = jobs.get("inProgress") == 0 and (
            workers.get("running") == 0 or (_number(workers.get("idle")) or 0) >= 1
        )
        waited_s = run.ctx.clock() - start
        if idle or waited_s >= bound_s:
            break
        run.ctx.sleep(1)
    run.rec.step(f"{trial.name} health after wait", response, "GET", path)
    run.rec.observe(
        "worker wait",
        {
            f"{key}Seconds": round(waited_s, 1),
            f"{key}BoundSeconds": round(bound_s, 1),
            f"{key}Idle": idle,
        },
    )


def execution_timeout_then_retry(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Is a 10 s execution timeout enforced on a 60 s job, set by the endpoint `timeout`
    alone (sent at create, so no PATCH is involved) or by `policy.executionTimeout` alone
    (after a PATCH to endpoint `timeout` 0)? Then retry a `TIMED_OUT` job with no body and
    follow the new attempt: its timings and status changes show where the deadline of a
    retried job starts."""
    run = _JobRun("execution_timeout_then_retry", target, rec, ctx)
    run.setup(timeout=TIMEOUT_LIMIT_MS, idle_timeout=TIMEOUT_IDLE_S)  # workers.max 1, warmed
    rec.observe(
        "endpoint timeout settings",
        {"createdTimeout": _number(run.created_endpoint.get("timeout"))},
    )
    endpoint_only = _timeout_trial(
        run, f"endpoint {TIMEOUT_LIMIT_MS} no policy", TIMEOUT_JOB_S, None
    )
    _free_worker(run, endpoint_only, "afterEndpointOnly", TIMEOUT_JOB_S)
    _set_endpoint_timeout(run, 0)
    policy_only = _timeout_trial(
        run,
        f"policy {TIMEOUT_LIMIT_MS} endpoint 0",
        TIMEOUT_JOB_S,
        {"executionTimeout": TIMEOUT_LIMIT_MS},
    )
    rec.observe(
        "execution timeout enforcement",
        {
            "jobSeconds": TIMEOUT_JOB_S,
            "limitMs": TIMEOUT_LIMIT_MS,
            "policyOnly": policy_only.facts(),
            "endpointOnly": endpoint_only.facts(),
            "policyOnlyTimedOut": policy_only.status == "TIMED_OUT",
            "endpointOnlyTimedOut": endpoint_only.status == "TIMED_OUT",
        },
    )

    # Prefer the policy-only job: its 10 s limit travels with the job. The endpoint-only
    # job needs the endpoint's 10 s timeout back first.
    timed_out = [t for t in (policy_only, endpoint_only) if t.status == "TIMED_OUT"]
    retried = timed_out[0] if timed_out else policy_only
    _free_worker(run, policy_only, "afterPolicyOnly", TIMEOUT_JOB_S)
    if retried is endpoint_only:
        _set_endpoint_timeout(run, TIMEOUT_LIMIT_MS)
    # With no TIMED_OUT job this meets a finished job: the response is recorded, not judged.
    retry_status, _ = run.jobs("retry", "POST", f"retry/{retried.job_id}")
    seen: list[str | None] = []
    requeued = False
    if _ok(retry_status):
        # The first polls may still show the first attempt's terminal status: wait (briefly,
        # not required) for the requeue, so that status is not read as the new attempt's.
        seen = run.follow(
            "after retry", retried.job_id, until=ACTIVE, timeout_s=RETRY_REQUEUE_S, required=False
        )
        requeued = seen[-1:] in (["IN_QUEUE"], ["IN_PROGRESS"])
        if requeued:
            rest = run.follow("retry attempt", retried.job_id, timeout_s=TIMEOUT_FOLLOW_S)
            seen += rest[1:] if rest[:1] == seen[-1:] else rest
    rec.observe(
        "retry after timeout",
        {
            "timedOutJobFound": bool(timed_out),
            "retriedPolicyOnlyTrial": retried is policy_only,
            "retryHttpStatus": retry_status,
            "nonTerminalSeenAfterRetry": requeued,
            "firstAttempt": retried.facts(),
            # The last poll's status and timings; without `nonTerminalSeenAfterRetry` they
            # may still be the first attempt's.
            "retryAttempt": _Trial(retried.name, retried.job_id, seen[-1], run.last_body).facts()
            if seen
            else None,
            "statusesAfterRetry": [{"status": s} for s in seen],
        },
    )


def endpoint_timeout_precedence(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Which limit wins when both are set? A 20 s job against endpoint `timeout` 10000 with
    `policy.executionTimeout` 30000, then endpoint 30000 with policy 10000: the job finishes
    only under the larger limit, so each terminal status names the limit that applied. The
    first endpoint timeout is sent at create; only the second trial follows a PATCH."""
    run = _JobRun("endpoint_timeout_precedence", target, rec, ctx)
    run.setup(timeout=10_000, idle_timeout=TIMEOUT_IDLE_S)  # workers.max 1, warmed
    rec.observe(
        "endpoint timeout settings",
        {"createdTimeout": _number(run.created_endpoint.get("timeout"))},
    )
    endpoint_shorter = _timeout_trial(
        run, "endpoint 10000 policy 30000", 20, {"executionTimeout": 30_000}
    )
    _free_worker(run, endpoint_shorter, "afterEndpoint10000", 20)
    _set_endpoint_timeout(run, 30_000)
    policy_shorter = _timeout_trial(
        run, "endpoint 30000 policy 10000", 20, {"executionTimeout": 10_000}
    )

    outcome = (endpoint_shorter.status, policy_shorter.status)
    t, c = "TIMED_OUT", "COMPLETED"
    rec.observe(
        "timeout precedence",
        {
            "endpoint10000Policy30000": endpoint_shorter.facts(),
            "endpoint30000Policy10000": policy_shorter.facts(),
            "jobPolicyWins": outcome == (c, t),
            "endpointWins": outcome == (t, c),
            "shorterWins": outcome == (t, t),
            # Also what no enforcement at all looks like: read it with
            # `execution_timeout_then_retry: execution timeout enforcement`.
            "longerWinsOrNoneEnforced": outcome == (c, c),
        },
    )


# ttl on a started job: the job must be IN_PROGRESS well before its ttl, then the status
# is read after the ttl but long before the job would finish.
STARTED_TTL_MS = 20_000
STARTED_TTL_JOB_S = 60
STARTED_TTL_READ_S = 30


def ttl_started_job(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """Does `policy.ttl` remove a job that has already started? A 60 s job with ttl 20000
    on a warm worker; the status at 30 s after submission is the answer. A job not yet
    IN_PROGRESS 20 s after submission makes the trial inconclusive (it would be the queued
    case `ttl_expiry_in_queue` covers), recorded in the observation, not a failure."""
    run = _JobRun("ttl_started_job", target, rec, ctx)
    run.setup()  # workers.max 1, warmed
    label = f"run sleep {STARTED_TTL_JOB_S} ttl {STARTED_TTL_MS}"
    submitted = ctx.clock()
    status, response = run.submit(label, _sleep(STARTED_TTL_JOB_S), policy={"ttl": STARTED_TTL_MS})
    job_id = _job_id(run, label, status, response)
    gate_s = STARTED_TTL_MS / 1000 - (ctx.clock() - submitted)
    seen = run.follow(
        "before ttl",
        job_id,
        until=frozenset({"IN_PROGRESS"}) | TERMINAL,
        timeout_s=max(gate_s, 0),
        required=False,
    )
    started_after_s = ctx.clock() - submitted
    started = seen[-1:] == ["IN_PROGRESS"] and started_after_s < STARTED_TTL_MS / 1000
    ctx.wait(max(STARTED_TTL_READ_S - (ctx.clock() - submitted), 0))
    after, body = run.jobs(f"status at {STARTED_TTL_READ_S} s", "GET", f"status/{job_id}")
    rec.observe(
        "ttl on a started job",
        {
            "ttlMs": STARTED_TTL_MS,
            "inProgressBeforeTtl": started,
            "inconclusive": not started,
            "secondsToInProgress": round(started_after_s, 1) if started else None,
            "httpStatusAtRead": after,
            # An error body's `status` is the HTTP status, not a job status.
            "atRead": {"status": body.get("status") if _ok(after) else None},
            "secondsAtRead": round(ctx.clock() - submitted, 1),
        },
    )
    # Stop the worker if the job is still running; a removed job answers an error instead.
    run.jobs("cancel job", "POST", f"cancel/{job_id}")


def cancel_in_progress(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _JobRun("cancel_in_progress", target, rec, ctx)
    run.setup()
    status, response = run.submit("run sleep 30", _sleep(30))
    job_id = _job_id(run, "run sleep 30", status, response)
    seen = run.follow("before cancel", job_id, until=frozenset({"IN_PROGRESS"}) | TERMINAL)
    run.checkpoint("job reached IN_PROGRESS", seen[-1:] == ["IN_PROGRESS"])
    status, _ = run.jobs("cancel", "POST", f"cancel/{job_id}")
    run.checkpoint("cancel: 2xx", _ok(status))
    run.follow("after cancel", job_id)


def _completed_job(run: _JobRun) -> str:
    status, response = run.submit("runsync echo", _echo(), sync=True)
    run.checkpoint("runsync echo: COMPLETED", _ok(status) and response.get("status") == "COMPLETED")
    return response["id"]


def cancel_completed(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _JobRun("cancel_completed", target, rec, ctx)
    run.setup()
    job_id = _completed_job(run)
    run.jobs("cancel completed job", "POST", f"cancel/{job_id}")
    run.jobs("status after cancel", "GET", f"status/{job_id}")


def retry_completed(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _JobRun("retry_completed", target, rec, ctx)
    run.setup()
    job_id = _completed_job(run)
    run.jobs("retry completed job", "POST", f"retry/{job_id}")
    run.jobs("status after retry", "GET", f"status/{job_id}")


def job_auth_forms(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _JobRun("job_auth_forms", target, rec, ctx)
    run.setup(workers_max=0, warm=False)  # no job needs to run
    bearer, _ = run.jobs("health with Bearer key", "GET", "health")
    bare, _ = run.jobs("health with bare key", "GET", "health", headers={"Authorization": API_KEY})
    run.jobs("health without auth", "GET", "health", headers={"Authorization": OMIT})
    run.checkpoint("health answers 200 to at least one auth form", 200 in (bearer, bare))


def missing_job_status(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _JobRun("missing_job_status", target, rec, ctx)
    run.setup(workers_max=0, warm=False)  # no job needs to run
    run.jobs("status of unknown job", "GET", "status/conformance-missing-job")


def run_without_input(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _JobRun("run_without_input", target, rec, ctx)
    # workers.max 1, not warmed: a max-0 endpoint answers 409 before validating anything.
    run.setup(warm=False)
    for label, suffix in (("run without input", "run"), ("runsync without input", "runsync")):
        status, response = run.jobs(label, "POST", suffix, json={})
        run.not_paused(label, status, response)
        # Accepted after all: track the job (a cold-starting worker may then run it).
        if isinstance(response.get("id"), str):
            rec.register_id(response["id"])


def run_oversized(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _JobRun("run_oversized", target, rec, ctx)
    run.setup(warm=False)  # workers.max 1: a max-0 endpoint answers 409 before the size check
    # 11 MB of input against the documented 10 MB `/run` limit.
    body = json.dumps({"input": _echo("a" * (11 * 1024 * 1024))}).encode()
    status, response = run.jobs("run with 11 MB body", "POST", "run", raw_body=body)
    run.not_paused("run with 11 MB body", status, response)
    if isinstance(response.get("id"), str):  # accepted after all: track the job
        rec.register_id(response["id"])


def purge_queue(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _JobRun("purge_queue", target, rec, ctx)
    run.setup()  # workers.max 1, warmed
    occupier = run.occupy()  # the jobs below stay queued behind it
    job_ids = []
    for n in (1, 2, 3):
        status, response = run.submit(f"run {n}", _echo(n))
        job_ids.append(_job_id(run, f"run {n}", status, response))
    run.jobs("purge-queue", "POST", "purge-queue")
    run.jobs("status of purged job", "GET", f"status/{job_ids[0]}")
    run.jobs("health after purge", "GET", "health")
    run.release(occupier)


def health_shape(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _JobRun("health_shape", target, rec, ctx)
    run.setup(workers_max=0, warm=False)  # no job needs to run
    run.jobs("health", "GET", "health")
    # Observed live (2026-12-05): a job for a workers.max 0 endpoint is refused as paused.
    status, response = run.submit("run on a paused endpoint", _echo())
    run.checkpoint(
        f"run on a paused endpoint: 409 {PAUSED_CODE}",
        status == 409 and response.get("code") == PAUSED_CODE,
    )


def fail_status(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _JobRun("fail_status", target, rec, ctx)
    run.setup()
    status, response = run.submit("run mode fail", {"mode": "fail"})
    job_id = _job_id(run, "run mode fail", status, response)
    seen = run.follow("fail", job_id)
    run.checkpoint("failing handler ends FAILED", seen[-1:] == ["FAILED"])


def run_retention(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _JobRun("run_retention", target, rec, ctx)
    run.setup()
    status, response = run.submit("run echo", _echo())
    job_id = _job_id(run, "run echo", status, response)
    seen = run.follow("run", job_id)
    run.checkpoint("job COMPLETED", seen[-1:] == ["COMPLETED"])
    ctx.wait(31 * 60)
    run.jobs("status after 31 min", "GET", f"status/{job_id}")


class _StreamRun(_JobRun):
    def setup_stream(self, *, aggregate: bool = False, suffix: str = "") -> None:
        env = {"CONFORMANCE_PROFILE": "stream"}
        if aggregate:
            env["RETURN_AGGREGATE_STREAM"] = "1"
        self.setup(template_env=env, suffix=suffix)

    def submit_stream(
        self,
        marker: str,
        count: int,
        seconds: float = 2,
        *,
        fail_after: int | None = None,
        sync: bool = False,
        policy: dict | None = None,
    ) -> tuple[int, dict]:
        job_input = {"mode": "stream", "count": count, "seconds": seconds, "marker": marker}
        if fail_after is not None:
            job_input["failAfter"] = fail_after
        label = f"{'runsync' if sync else 'run'} {marker}"
        return self.submit(label, job_input, sync=sync, policy=policy)

    def read(self, label: str, job_id: str) -> list[int] | None:
        status, body = self.jobs(label, "GET", f"stream/{job_id}")
        # The recorder preserves a top-level array even when jobs() returns an empty dict.
        raw = self.rec.steps[-1].body
        chunks = raw if isinstance(raw, list) else body.get("stream")
        ordinals = None
        if _ok(status) and isinstance(chunks, list):
            ordinals = []
            for chunk in chunks:
                output = chunk.get("output") if isinstance(chunk, dict) else None
                ordinal = output.get("i") if isinstance(output, dict) else None
                if type(ordinal) is int:
                    ordinals.append(ordinal)
        self.rec.observe("stream ordinals by read", {label: ordinals})
        return ordinals

    def read_again(self, label: str, job_id: str, first: list[int] | None) -> None:
        second = self.read(label, job_id)
        self.rec.observe(
            "stream reader saw same ordinals",
            {label: first == second if first is not None and second is not None else None},
        )

    def reads(
        self, prefix: str, job_id: str, *, two_readers: bool = False
    ) -> Iterator[tuple[list[int] | None, str | None]]:
        # Poll /status separately because a /stream array has no job status.
        deadline = self.ctx.clock() + 120
        for number in range(1, 122):
            started = self.ctx.clock()
            ordinals = self.read(f"{prefix} reader A read {number}", job_id)
            if two_readers and number % 2 == 0:
                self.read_again(f"{prefix} reader B read {number // 2}", job_id, ordinals)
            http_status, body = self.jobs(f"{prefix} status {number}", "GET", f"status/{job_id}")
            raw_status = body.get("status")
            status = raw_status if _ok(http_status) and isinstance(raw_status, str) else None
            yield ordinals, status
            if not _ok(http_status) or status in TERMINAL or self.ctx.clock() >= deadline:
                return
            self.ctx.wait(max(started + 1 - self.ctx.clock(), 0))


def stream_lifecycle(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _StreamRun("stream_lifecycle", target, rec, ctx)
    run.setup_stream()
    occupy_http, body = run.submit_stream("occupier", 2, seconds=8)
    occupier = body.get("id")
    if not _ok(occupy_http) or not isinstance(occupier, str):
        occupier = None
    occupier_started = False
    if occupier is not None:
        seen = run.follow(
            "occupier",
            occupier,
            until=frozenset({"IN_PROGRESS"}) | TERMINAL,
            timeout_s=15,
            required=False,
        )
        occupier_started = seen[-1:] == ["IN_PROGRESS"]
    job_id = _job_id(run, "run lifecycle", *run.submit_stream("lifecycle", 5))
    queued_http, queued = run.jobs("status before queued read", "GET", f"status/{job_id}")
    run.read("queued reader A read 1", job_id)
    rec.observe(
        "queued stream read",
        {
            "occupierStarted": occupier_started,
            "queuedBeforeRead": _ok(queued_http) and queued.get("status") == "IN_QUEUE",
        },
    )
    if occupier is not None:
        run.jobs("cancel stream occupier", "POST", f"cancel/{occupier}")

    completed = False
    for _, status in run.reads("lifecycle", job_id, two_readers=True):
        if status == "COMPLETED":
            completed = True
            first = run.read("completed reader A read 1", job_id)
            run.read_again("completed reader B read 1", job_id, first)
    rec.observe("post-completion stream reads", {"exercised": completed})
    run.jobs("final status", "GET", f"status/{job_id}")


def stream_late_reader(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _StreamRun("stream_late_reader", target, rec, ctx)
    run.setup_stream()
    job_id = _job_id(run, "run late reader", *run.submit_stream("late reader", 3))
    seen = run.follow("late reader", job_id, required=False)
    completed = seen[-1:] == ["COMPLETED"]
    rec.observe("late stream reads", {"exercised": completed})
    if completed:
        ctx.wait(5)
        first = run.read("late reader A read 1", job_id)
        run.read_again("late reader B read 1", job_id, first)
        run.jobs("status after late reads", "GET", f"status/{job_id}")


def stream_aggregate(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _StreamRun("stream_aggregate", target, rec, ctx)
    run.setup_stream(aggregate=True, suffix="aggregate")
    status, body = run.submit_stream("aggregate on", 3)
    job_id = body.get("id")
    if _ok(status) and isinstance(job_id, str):
        run.follow("aggregate on", job_id, required=False)
    run.submit_stream("aggregate on", 3, sync=True)
    run.setup_stream(suffix="unaggregated")
    run.submit_stream("aggregate off", 3, sync=True)


def stream_failure_retry(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _StreamRun("stream_failure_retry", target, rec, ctx)
    run.setup_stream()
    job_id = _job_id(run, "run failure", *run.submit_stream("failure", 4, fail_after=2))
    first_ordinals = []
    for ordinals, status in run.reads("first attempt", job_id):
        first_ordinals.extend(ordinals or [])
        if status in TERMINAL:
            first_ordinals.extend(run.read("first attempt terminal reader A read 1", job_id) or [])
    retry_http, _ = run.jobs("retry stream job", "POST", f"retry/{job_id}")
    immediate = None
    requeued = False
    retry_ordinals = []
    if _ok(retry_http):
        immediate = run.read("after retry reader A read 1", job_id)
        seen = run.follow(
            "after retry", job_id, until=ACTIVE, timeout_s=RETRY_REQUEUE_S, required=False
        )
        requeued = bool(seen) and seen[-1] in ACTIVE
        if requeued:
            for ordinals, status in run.reads("retry attempt", job_id):
                retry_ordinals.extend(ordinals or [])
                if status in TERMINAL:
                    retry_ordinals.extend(run.read("retry terminal reader A read 1", job_id) or [])
    rec.observe(
        "stream retry",
        stream_retry_summary(first_ordinals, retry_http, requeued, immediate, retry_ordinals),
    )


def stream_retry_summary(
    first: list[int],
    retry_http: int,
    requeued: bool,
    immediate: list[int] | None,
    retry: list[int],
) -> dict[str, object]:
    """Summarize a stream retry. `immediate` is the read right after `/retry`; it waits
    for the new attempt's first chunk, so once a requeue is seen its ordinals belong to
    the retry attempt."""
    retry_all = [*(immediate or []), *retry]
    return {
        "firstAttemptOrdinals": first,
        "retryHttpStatus": retry_http,
        "requeueObserved": requeued,
        "immediateOrdinalOverlap": sorted(set(immediate) & set(first))
        if immediate is not None
        else None,
        "retryAttemptOrdinals": retry_all if requeued else None,
        "retryReadStartedAtZero": retry_all[0] == 0 if requeued and retry_all else None,
    }


def stream_cancel_timeout(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _StreamRun("stream_cancel_timeout", target, rec, ctx)
    run.setup_stream()
    job_id = _job_id(run, "run cancel trial", *run.submit_stream("cancel trial", 5))
    cancel_http = None
    for ordinals, status in run.reads("cancel trial", job_id):
        if ordinals and status == "IN_PROGRESS":
            cancel_http, _ = run.jobs("cancel stream job", "POST", f"cancel/{job_id}")
            first = run.read("after cancel reader A read 1", job_id)
            run.read_again("after cancel reader B read 1", job_id, first)
            run.jobs("status after cancel", "GET", f"status/{job_id}")
            break
    rec.observe(
        "mid-stream cancel", {"exercised": cancel_http is not None, "httpStatus": cancel_http}
    )

    status, body = run.submit_stream("timeout trial", 10, policy={"executionTimeout": 5000})
    job_id = _job_id(run, "run timeout trial", status, body)
    for _, job_status in run.reads("timeout trial", job_id):
        if job_status in TERMINAL:
            run.read("timeout terminal reader A read 1", job_id)


def stream_errors(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _StreamRun("stream_errors", target, rec, ctx)
    run.setup_stream()
    stream_endpoint = run.endpoint_id
    run.read("unknown job reader A read 1", UNKNOWN_ID)
    status, body = run.submit_stream("short ttl", 1, policy={"ttl": 10000})
    job_id = body.get("id")
    ttl_submitted = _ok(status) and isinstance(job_id, str)
    rec.observe("stream TTL trial", {"submitted": ttl_submitted})
    if ttl_submitted:
        run.follow("short ttl", job_id, required=False, timeout_s=10)
        run.read("before ttl reader A read 1", job_id)
        ctx.wait(12)
        run.jobs("status after ttl", "GET", f"status/{job_id}")
        run.read("after ttl reader A read 1", job_id)

    plain_endpoint = run.setup(suffix="plain")
    job_id = _job_id(run, "run plain echo", *run.submit("run plain echo", _echo()))
    seen = run.follow("plain echo", job_id, required=False)
    rec.observe("non-generator stream read", {"completedBeforeRead": seen[-1:] == ["COMPLETED"]})
    run.endpoint_id = stream_endpoint
    run.read("other endpoint reader A read 1", job_id)
    run.endpoint_id = plain_endpoint
    run.read("plain job reader A read 1", job_id)


class _OpenAIRun(_JobRun):
    def _health(self, label: str) -> tuple[int, dict[str, dict[str, int]]]:
        status, body = self.jobs(label, "GET", "health")
        counts = {}
        for group, keys in (
            ("jobs", ("completed", "failed", "inProgress", "inQueue", "retried")),
            ("workers", ("idle", "running")),
        ):
            values = body.get(group)
            if _ok(status) and isinstance(values, dict):
                counts[group] = {key: values[key] for key in keys if type(values.get(key)) is int}
        return status, counts

    def _health_after(self, label: str, before: tuple[int, dict[str, dict[str, int]]]) -> None:
        before_http, before_counts = before
        after_http, after_counts = self._health(f"{label} health after")
        self.rec.observe(
            f"{label} health delta",
            {
                "beforeHttpStatus": before_http,
                "afterHttpStatus": after_http,
                **{
                    group: {key: after[key] - old[key] for key in after.keys() & old.keys()}
                    for group, after in after_counts.items()
                    if (old := before_counts.get(group)) is not None
                },
            },
        )

    def openai(
        self,
        label: str,
        method: str,
        route: str,
        *,
        body: dict | None = None,
        auth: str = f"Bearer {API_KEY}",
        disconnect: bool = False,
    ) -> Capture | None:
        before = self._health(f"{label} health before")
        path = f"/v2/{self.endpoint_id}/openai/v1/{route}"
        capture = None
        try:
            capture = self.target.stream(
                "jobs",
                method,
                path,
                json=body,
                headers={"Authorization": auth},
                max_s=90,
                max_bytes=64 * 1024,
                stop_after_first_event=disconnect,
            )
        except httpx.TimeoutException:
            self.rec.observe(label, {"timedOutBeforeHeaders": True})
        else:
            self.rec.stream_step(label, capture, method, path)
        self._health_after(label, before)
        if disconnect:
            self.ctx.wait(1)
            self._health_after(f"{label} after 1 s", before)
            self.ctx.wait(4)
            self._health_after(f"{label} after 5 s", before)
        return capture

    def warm_vllm(self) -> None:
        """Poll `GET openai/v1/models`, unrecorded like `warm_up`, until the worker serves
        it, so later steps and timings exclude the cold start and model download."""
        path = f"/v2/{self.endpoint_id}/openai/v1/models"

        def models() -> int | None:
            try:
                return self.target.request("jobs", "GET", path).status_code
            except httpx.HTTPError:
                return None

        final = self.ctx.poll(
            models, lambda status: status == 200, timeout_s=COLD_START_TIMEOUT_S, interval_s=5
        )
        self.checkpoint("vLLM worker serves openai/v1/models", final == 200)


def _openai_requests(run: _OpenAIRun, model: str, *, vllm: bool = False) -> None:
    chat = "chat/completions"
    limits = {"model": model, "max_tokens": 16}
    body = {**limits, "messages": [{"role": "user", "content": "Say hi."}]}
    run.openai("chat stream omitted", "POST", chat, body=body)
    run.openai("chat stream false", "POST", chat, body={**body, "stream": False})
    run.openai("chat stream true", "POST", chat, body={**body, "stream": True})
    run.openai("completions", "POST", "completions", body={**limits, "prompt": "Say hi."})
    run.openai("models", "GET", "models")
    run.openai("chat bare auth", "POST", chat, body=body, auth=API_KEY)
    run.openai("chat without auth", "POST", chat, body=body, auth=OMIT)
    if vllm:
        run.openai(
            "chat unknown model", "POST", chat, body={**body, "model": "conformance-unknown"}
        )
        run.openai("chat missing messages", "POST", chat, body=limits)
        run.openai("chat disconnect", "POST", chat, body={**body, "stream": True}, disconnect=True)

    run.endpoint_id = UNKNOWN_ID
    run.openai("chat unknown endpoint", "POST", chat, body=body)
    run.endpoint_id = run.endpoint(
        "create paused endpoint",
        run.endpoint_body("paused", templateId=run.template_id, **({"gpu": GPU} if vllm else {})),
    )["id"]
    run.openai("chat paused endpoint", "POST", chat, body=body)


def openai_custom_worker(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _OpenAIRun("openai_custom_worker", target, rec, ctx)
    run.setup()
    _openai_requests(run, "conformance-model")


def openai_shaped_worker(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    """The custom-worker calls again, on a handler whose output is OpenAI-shaped and
    carries `inputShape`, so the job input the route builds reaches the fixture."""
    run = _OpenAIRun("openai_shaped_worker", target, rec, ctx)
    run.setup(template_env={"CONFORMANCE_PROFILE": "openai"})
    _openai_requests(run, "conformance-model")


def openai_vllm(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
    run = _OpenAIRun("openai_vllm", target, rec, ctx)
    # MODEL_NAME and MAX_MODEL_LEN as named in
    # docs.runpod.io/serverless/vllm/environment-variables (read 2026-12-06); a short
    # context keeps the KV cache small enough for the smallest GPU pools.
    run.setup(
        warm=False,
        gpu=GPU,
        image=ctx.vllm_image,
        template_env={"MODEL_NAME": ctx.vllm_model, "MAX_MODEL_LEN": "2048"},
    )
    run.warm_vllm()
    _openai_requests(run, ctx.vllm_model, vllm=True)


_FREE = "free: workers.max 0, ~5 s wall clock"
_WARM = "cold start (up to ~15 min wall clock, usually 1-3)"

SCENARIOS: dict[str, Scenario] = {
    s.name: s
    for s in (
        Scenario("template_crud", "management", template_crud, _FREE),
        Scenario("endpoint_crud_queue", "management", endpoint_crud_queue, _FREE),
        Scenario("management_errors", "management", management_errors, _FREE),
        Scenario("management_rules", "management", management_rules, _FREE),
        Scenario("endpoint_name_reserved", "management", endpoint_name_reserved, _FREE),
        Scenario(
            "cuda_patch_conflict", "management", cuda_patch_conflict, "free: GPU, workers.max 0"
        ),
        Scenario("template_delete_bound", "management", template_delete_bound, _FREE),
        Scenario(
            "run_status_lifecycle", "jobs", run_status_lifecycle, f"{_WARM} + ~10 s CPU worker"
        ),
        Scenario("runsync_wait_expiry", "jobs", runsync_wait_expiry, f"{_WARM} + ~15 s CPU worker"),
        Scenario(
            "runsync_retention", "jobs", runsync_retention, f"{_WARM} + 70 s wait, ~5 s CPU worker"
        ),
        Scenario(
            "ttl_expiry_in_queue",
            "jobs",
            ttl_expiry_in_queue,
            f"{_WARM} + ~30 s CPU worker, occupying job cancelled",
        ),
        Scenario(
            "execution_timeout_then_retry",
            "jobs",
            execution_timeout_then_retry,
            f"{_WARM} + ~40 s CPU worker if timeouts are enforced and stop the handler,"
            " up to ~3.5 min if not; idleTimeout 120",
        ),
        Scenario(
            "endpoint_timeout_precedence",
            "jobs",
            endpoint_timeout_precedence,
            f"{_WARM} + ~30-50 s CPU worker; idleTimeout 120",
        ),
        Scenario(
            "ttl_started_job",
            "jobs",
            ttl_started_job,
            f"{_WARM} + ~30 s CPU worker, job cancelled",
        ),
        Scenario("cancel_in_progress", "jobs", cancel_in_progress, f"{_WARM} + ~15 s CPU worker"),
        Scenario("cancel_completed", "jobs", cancel_completed, f"{_WARM} + ~5 s CPU worker"),
        Scenario("retry_completed", "jobs", retry_completed, f"{_WARM} + ~5 s CPU worker"),
        Scenario("job_auth_forms", "jobs", job_auth_forms, "free: no job runs, ~5 s"),
        Scenario("missing_job_status", "jobs", missing_job_status, "free: no job runs, ~5 s"),
        Scenario(
            "run_without_input",
            "jobs",
            run_without_input,
            "free if rejected: workers.max 1, no warm-up, no job runs, ~5 s",
        ),
        Scenario(
            "run_oversized",
            "jobs",
            run_oversized,
            "free if rejected: workers.max 1, no warm-up, 11 MB upload",
        ),
        Scenario(
            "purge_queue",
            "jobs",
            purge_queue,
            f"{_WARM} + ~15 s CPU worker, occupying job cancelled",
        ),
        Scenario("health_shape", "jobs", health_shape, "free: no job runs, ~5 s"),
        Scenario("fail_status", "jobs", fail_status, f"{_WARM} + ~5 s CPU worker"),
        Scenario(
            "run_retention",
            "jobs",
            run_retention,
            "31 min wall clock",
            slow=True,
        ),
        Scenario(
            "stream_lifecycle",
            "jobs",
            stream_lifecycle,
            "CPU cold start + ~10–30 s of worker time, including the occupying job",
        ),
        Scenario(
            "stream_late_reader",
            "jobs",
            stream_late_reader,
            "CPU cold start + ~15 s of worker time, including a 5 s wait",
        ),
        Scenario(
            "stream_aggregate",
            "jobs",
            stream_aggregate,
            "two CPU cold starts + ~20 s of worker time across both endpoints",
        ),
        Scenario(
            "stream_failure_retry",
            "jobs",
            stream_failure_retry,
            "CPU cold start + ~10–30 s of worker time, longer if retry needs another cold start",
        ),
        Scenario(
            "stream_cancel_timeout",
            "jobs",
            stream_cancel_timeout,
            "CPU cold start + ~10–35 s of worker time, depending on cancel and timeout",
        ),
        Scenario(
            "stream_errors",
            "jobs",
            stream_errors,
            "two CPU cold starts + ~20 s worker time, including a 12 s TTL wait",
        ),
        Scenario(
            "openai_custom_worker",
            "jobs",
            openai_custom_worker,
            "CPU cold start + time for up to nine OpenAI calls (90 s capture budget each)",
        ),
        Scenario(
            "openai_shaped_worker",
            "jobs",
            openai_shaped_worker,
            "CPU cold start + time for up to nine OpenAI calls (90 s capture budget each)",
        ),
        Scenario(
            "openai_vllm",
            "jobs",
            openai_vllm,
            "one GPU, up to ~15 min for cold start and model download, plus short inference calls",
            gpu=True,
        ),
    )
}

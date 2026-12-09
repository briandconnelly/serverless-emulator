"""Feature registry: what the emulator supports, ignores or rejects, and strict mode."""

from dataclasses import dataclass
from enum import StrEnum
from typing import Literal

from serverless_emulator.errors import ProblemError


class Status(StrEnum):
    SUPPORTED = "supported"
    UNSUPPORTED = "unsupported"
    IGNORED = "ignored"


@dataclass(frozen=True)
class Feature:
    id: str
    surface: Literal["management", "jobs", "lb"]
    description: str
    status: Status
    # References "<scenario>:<step label>" of conformance steps that exercise the feature.
    fixture_steps: tuple[str, ...] = ()
    # Rejected with 501 even when strict mode is off.
    blocking: bool = False
    # Supported by a rule the live probe did not settle (docs/design.md, "Probed rules").
    assumed: bool = False


def _crud(
    resource: str, noun: str, status: Status, steps: dict[str, tuple[str, ...]]
) -> tuple[Feature, ...]:
    verbs = {
        "create": "creating",
        "get": "getting",
        "list": "listing",
        "update": "updating",
        "delete": "deleting",
    }
    return tuple(
        Feature(f"management.{resource}.{op}", "management", f"{verb} {noun}", status, steps[op])
        for op, verb in verbs.items()
    )


# Fixture steps per CRUD operation (conformance/README.md, "Management registry coverage").
_TEMPLATE_STEPS = {
    "create": (
        "template_crud:create template",
        "management_rules:rule args-shape: create template with args of neither shape",
    ),
    "get": ("template_crud:get template", "template_crud:get template after delete"),
    "list": ("template_crud:list templates",),
    "update": (
        "template_crud:patch template name and env",
        "template_crud:patch template entrypoint and cmd",
        "template_crud:patch template args shell string",
        "template_crud:patch template clear args",
    ),
    "delete": (
        "template_crud:delete template",
        "template_delete_bound:delete referenced source template while endpoint exists",
    ),
}
_ENDPOINT_STEPS = {
    "create": ("endpoint_crud_queue:create endpoint from template",),
    "get": ("endpoint_crud_queue:get endpoint", "endpoint_crud_queue:get endpoint after delete"),
    "list": ("endpoint_crud_queue:list endpoints",),
    "update": (
        "endpoint_crud_queue:patch endpoint name",
        "endpoint_crud_queue:patch scaling to REQUEST_COUNT",
        "endpoint_crud_queue:patch scaling back to QUEUE_DELAY",
    ),
    "delete": ("endpoint_crud_queue:delete endpoint",),
}


# Job operations: (description, fixture steps, assumed). /retry stays assumed: a retry of
# a timed-out job is fixtured, but not a retry of a handler failure, nor the ttl reset on
# retry.
_JOB_OPERATIONS: dict[str, tuple[str, tuple[str, ...], bool]] = {
    "run": (
        "the /run operation",
        ("run_status_lifecycle:run sleep 5", "fail_status:run mode fail"),
        False,
    ),
    "runsync": (
        "the /runsync operation",
        ("retry_completed:runsync echo", "runsync_wait_expiry:runsync sleep 10 wait 2000"),
        False,
    ),
    "status": (
        "the /status operation",
        (
            "run_status_lifecycle:lifecycle status 2 COMPLETED",
            "missing_job_status:status of unknown job",
        ),
        False,
    ),
    "cancel": (
        "the /cancel operation",
        ("cancel_in_progress:cancel", "cancel_completed:cancel completed job"),
        False,
    ),
    "retry": (
        "the /retry operation",
        (
            "retry_completed:retry completed job",
            "execution_timeout_then_retry:retry",
            "execution_timeout_then_retry:retry attempt status 3 FAILED",
        ),
        True,
    ),
    "purge-queue": ("the /purge-queue operation", ("purge_queue:purge-queue",), False),
    "health": (
        "the endpoint /health operation",
        ("health_shape:health", "job_auth_forms:health with bare key"),
        False,
    ),
}

# Spec prose rules and observed rules (management/rules.py; docs/design.md "Management
# prose rules"), with the fixture steps of the supported ones. The ignored rows need
# Runpod's catalog or account state: the request is accepted with a warning, never
# rejected with 501, because only a check is skipped.
_MANAGEMENT_RULES: tuple[tuple[str, str, Status, tuple[str, ...]], ...] = (
    (
        "compute-exactly-one",
        "rejecting endpoint creates with both or neither of gpu and cpu",
        Status.SUPPORTED,
        (
            "management_rules:rule compute-exactly-one: create with gpu and cpu",
            "management_rules:rule compute-exactly-one: create with neither gpu nor cpu",
        ),
    ),
    (
        "compute-family-immutable",
        "rejecting a PATCH that changes an endpoint's compute family",
        Status.SUPPORTED,
        ("management_rules:rule compute-family-immutable: patch cpu endpoint with gpu",),
    ),
    (
        "cuda-exclusive",
        "rejecting allowedCudaVersions together with minCudaVersion",
        Status.SUPPORTED,
        (
            "management_rules:rule cuda-exclusive: create with allowedCudaVersions and "
            "minCudaVersion",
            "cuda_patch_conflict:patch allowedCudaVersions without clearing minCudaVersion",
        ),
    ),
    (
        "idle-timeout-request-count",
        "rejecting workers.idleTimeout on queue endpoints scaling on REQUEST_COUNT",
        Status.SUPPORTED,
        (
            "management_rules:rule idle-timeout-request-count: create with idleTimeout on "
            "REQUEST_COUNT",
        ),
    ),
    (
        "lb-scaling-request-count",
        "rejecting a PATCH that changes a load-balanced endpoint to QUEUE_DELAY scaling",
        Status.SUPPORTED,
        ("lb_crud:patch scaling to QUEUE_DELAY",),
    ),
    (
        "cpu-vcpu-power-of-two",
        "rejecting a vcpuCount that is not a power of two",
        Status.SUPPORTED,
        ("management_rules:rule cpu-vcpu-power-of-two: create with vcpuCount 6",),
    ),
    (
        "mounts-one-kind",
        "rejecting more than one kind of volume on an endpoint",
        Status.SUPPORTED,
        ("management_rules:rule mounts-one-kind: create with network and global volumes",),
    ),
    (
        "network-volumes-agree",
        "rejecting mounts.network that disagrees with networkVolumes",
        Status.SUPPORTED,
        ("management_rules:rule network-volumes-agree: create with disagreeing networkVolumes",),
    ),
    (
        "args-command-agree",
        "rejecting args that disagree with entrypoint or cmd",
        Status.SUPPORTED,
        (
            "management_rules:rule args-command-agree: create template with args disagreeing "
            "with cmd",
        ),
    ),
    # Observed live, not in the spec: a deleted endpoint's name stays reserved.
    (
        "endpoint-name-reserved",
        "rejecting an endpoint name that a deleted endpoint used",
        Status.SUPPORTED,
        (
            "endpoint_name_reserved:rule endpoint-name-reserved: create endpoint with a "
            "deleted endpoint's name",
        ),
    ),
    (
        "gpu-excluded-types-catalog",
        "checking gpu.excludedTypes against the GPU catalog",
        Status.IGNORED,
        (),
    ),
    (
        "cpu-vcpu-flavor",
        "checking each vcpuCount against its CPU flavor in the catalog",
        Status.IGNORED,
        (),
    ),
    (
        "cpu-disk-limit",
        "checking a CPU endpoint's disk against the catalog's per-vCPU limit",
        Status.IGNORED,
        (),
    ),
    (
        "network-volume-per-data-center",
        "checking that network volumes are at most one per data center",
        Status.IGNORED,
        (),
    ),
    (
        "ecr-delegation",
        "checking private Amazon ECR images against your ECR delegations",
        Status.IGNORED,
        (),
    ),
    ("flashboot-tier-limit", "FlashBoot usage-tier limits (409)", Status.IGNORED, ()),
)

FEATURES: tuple[Feature, ...] = (
    *_crud("templates", "templates", Status.SUPPORTED, _TEMPLATE_STEPS),
    *_crud("endpoints", "endpoints", Status.SUPPORTED, _ENDPOINT_STEPS),
    # Assumed: the `ports` projection `<port>/http` (the probe saw only one entry per
    # distinct `PORT`/`PORT_HEALTH`, values masked). It reads the endpoint's own `env`, not
    # the template's.
    Feature(
        "management.endpoints.type.LOAD_BALANCER",
        "management",
        "load-balanced endpoints",
        Status.SUPPORTED,
        ("lb_crud:create endpoint",),
        assumed=True,
    ),
    Feature(
        "management.endpoints.list.filters",
        "management",
        "the filters query parameter when listing endpoints",
        Status.UNSUPPORTED,
    ),
    Feature(
        "management.endpoints.catalog-ids",
        "management",
        "validating GPU, CPU flavor and data center ids",
        Status.IGNORED,
    ),
    *(
        Feature(f"management.rule.{slug}", "management", description, status, steps)
        for slug, description, status, steps in _MANAGEMENT_RULES
    ),
    *(
        Feature(f"jobs.{op}", "jobs", description, Status.SUPPORTED, steps, assumed=assumed)
        for op, (description, steps, assumed) in _JOB_OPERATIONS.items()
    ),
    # Load-balanced HTTP (docs/design-load-balanced.md, "Probed rules: load-balanced
    # endpoints"). Assumed, on `lb.http`: an unknown endpoint id on `/_lb/v1/<id>` answers 404
    # `endpoint not found`, and which ready worker is chosen (fewest in flight, then
    # earliest registered).
    Feature(
        "lb.http",
        "lb",
        "HTTP requests relayed to a load-balanced endpoint's worker",
        Status.SUPPORTED,
        (
            "lb_requests:echo bearer",
            "lb_requests:echo escaped path",
            "lb_requests:echo repeated query and headers",
            "lb_requests:status 418",
        ),
        assumed=True,
    ),
    Feature(
        "lb.auth",
        "lb",
        "API key forms on a load-balanced endpoint (Bearer, bare, none)",
        Status.SUPPORTED,
        ("lb_requests:echo bare key", "lb_requests:echo no auth"),
    ),
    Feature(
        "lb.methods",
        "lb",
        "PATCH, OPTIONS and HEAD refused with 403 on a load-balanced endpoint",
        Status.SUPPORTED,
        ("lb_requests:echo patch", "lb_requests:echo options", "lb_requests:echo head"),
    ),
    # Probed: /run, /runsync and the OpenAI routes answer 400, /health is served, and the LB
    # host of a queue endpoint answers 400. Assumed: the other queue routes answer 400.
    Feature(
        "lb.kind-mismatch",
        "lb",
        "queue routes on a load-balanced endpoint and the LB host of a queue endpoint",
        Status.SUPPORTED,
        ("lb_kind_mismatch:run on lb endpoint", "lb_kind_mismatch:lb host of queue endpoint"),
        assumed=True,
    ),
    Feature(
        "lb.paused",
        "lb",
        "a load-balanced endpoint with workers.max 0",
        Status.SUPPORTED,
        ("lb_paused:echo on paused endpoint",),
    ),
    Feature(
        "lb.health-url",
        "lb",
        "requestUrls.health reaching the worker",
        Status.SUPPORTED,
        ("lb_health_url:get health url split port default path",),
    ),
    Feature(
        "lb.cold-start",
        "lb",
        "holding the first request until a worker is ready, and serving a worker whose "
        "health regresses",
        Status.SUPPORTED,
        ("lb_cold_start:first request", "lb_cold_start:after ping failure"),
    ),
    Feature(
        "lb.stream",
        "lb",
        "streamed responses (SSE and slow bodies) relayed as they arrive",
        Status.SUPPORTED,
        ("lb_stream:sse", "lb_stream:slow body"),
    ),
    Feature(
        "lb.payload",
        "lb",
        "request and response bodies of 31 MiB, known-length and chunked",
        Status.SUPPORTED,
        ("lb_payload:upload 31 MiB chunked", "lb_payload:download 31 MiB"),
    ),
    Feature(
        "lb.bad-gateway",
        "lb",
        "502 when the worker's data port refuses connections",
        Status.SUPPORTED,
        ("lb_bad_gateway:echo with dead data port",),
    ),
    # Probed: the client got no answer in 200 s. Assumed: what happens after that (the
    # emulator holds the request until a worker is ready or the client leaves).
    Feature(
        "lb.no-workers",
        "lb",
        "requests held while no worker is ready",
        Status.SUPPORTED,
        ("lb_no_workers:request with no ready worker",),
        assumed=True,
    ),
    Feature(
        "lb.processing-timeout",
        "lb",
        "504 after 330 s without response headers, no limit after",
        Status.SUPPORTED,
        ("lb_processing_timeout:sleep 400 default timeout", "lb_processing_timeout:slow body 400"),
    ),
    # Probed: the 403 refusal, close code 4001, no deadline after the upgrade. Assumed: the
    # rest of the relay (docs/design-load-balanced.md, "WebSockets").
    Feature(
        "lb.websocket",
        "lb",
        "WebSocket upgrades on a load-balanced endpoint",
        Status.SUPPORTED,
        (
            "lb_websocket:ws echo",
            "lb_websocket:ws subprotocol",
            "lb_websocket:ws refused",
            "lb_websocket:ws server close 4001",
            "lb_websocket:ws client close",
            "lb_websocket:ws idle 90 s",
        ),
        assumed=True,
    ),
    # Assumed: the removed-worker cases and the 404 and 400 detail texts (the emulator's
    # wording). The strict-waiter timeout's 400 status and title are probed.
    Feature(
        "lb.affinity",
        "lb",
        "worker affinity through the X-Runpod-Worker-Id request header",
        Status.SUPPORTED,
        (
            "lb_affinity:soft to worker 1",
            "lb_affinity:strict to worker 2",
            "lb_affinity:strict to unknown",
            "lb_affinity:strict to busy worker",
            "lb_affinity:strict-resume to worker 2",
            "lb_affinity_timeout:strict to busy worker",
        ),
        assumed=True,
    ),
    # Enforced and winning over the endpoint `timeout` either way; a timeout ends FAILED.
    # Assumed: the 600 000 ms default (neither limit set) is not probed.
    Feature(
        "jobs.policy.executionTimeout",
        "jobs",
        "the policy.executionTimeout job field",
        Status.SUPPORTED,
        (
            "execution_timeout_then_retry:policy 10000 endpoint 0 status 3 FAILED",
            "endpoint_timeout_precedence:endpoint 10000 policy 30000 status 2 COMPLETED",
            "endpoint_timeout_precedence:endpoint 30000 policy 10000 status 2 FAILED",
        ),
        assumed=True,
    ),
    # Expiry of a queued and of a started job are probed. Assumed: the origin for a started
    # job (submission or start) and the ttl reset on retry (docs/design.md, "Probed rules").
    Feature(
        "jobs.policy.ttl",
        "jobs",
        "the policy.ttl job field",
        Status.SUPPORTED,
        ("ttl_expiry_in_queue:status after ttl", "ttl_started_job:status at 30 s"),
        assumed=True,
    ),
    # Only /runsync retention is probed; /run retention (30 min) is assumed from the docs.
    Feature(
        "jobs.retention",
        "jobs",
        "removing finished jobs after their retention period",
        Status.SUPPORTED,
        ("runsync_retention:status after 70 s",),
        assumed=True,
    ),
    # Probed: shapes, the shared cursor, waits, aggregation, retry and errors. Assumed:
    # that a retry discards unread chunks, and the read deadline as a fixed 10 s
    # (docs/design.md, "`/stream` and the OpenAI route").
    Feature(
        "jobs.stream",
        "jobs",
        "the /stream operation",
        Status.SUPPORTED,
        (
            "stream_lifecycle:queued reader A read 1",
            "stream_lifecycle:completed reader B read 1",
            "stream_late_reader:late reader B read 1",
            "stream_aggregate:aggregate on status 2 COMPLETED",
            "stream_failure_retry:first attempt reader A read 3",
            "stream_failure_retry:after retry reader A read 1",
            "stream_errors:unknown job reader A read 1",
            "stream_errors:other endpoint reader A read 1",
            "stream_errors:plain job reader A read 1",
        ),
        assumed=True,
    ),
    # One job per call, relayed; probed against a plain worker, an OpenAI-shaped worker
    # and vLLM. Assumed: first-chunk selection, body errors as on /run, the absence of a
    # route-level wait limit, and the error event's text.
    *(
        Feature(
            f"jobs.openai.{slug}",
            "jobs",
            f"the OpenAI-compatible {route} route",
            Status.SUPPORTED,
            tuple(
                f"{fixture}:{label}"
                for fixture in ("openai_custom_worker", "openai_shaped_worker", "openai_vllm")
                for label in labels
            ),
            assumed=True,
        )
        for slug, route, labels in (
            (
                "chat-completions",
                "/v1/chat/completions",
                ("chat stream omitted", "chat stream true", "chat paused endpoint"),
            ),
            ("completions", "/v1/completions", ("completions",)),
            ("models", "/v1/models", ("models",)),
        )
    ),
    Feature(
        "jobs.status-sync",
        "jobs",
        "the synchronous /status operation",
        Status.UNSUPPORTED,
        blocking=True,
    ),
    Feature(
        "jobs.openai.other",
        "jobs",
        "paths under the OpenAI route other than chat/completions, completions and models",
        Status.UNSUPPORTED,
        blocking=True,
    ),
    Feature("jobs.field.webhook", "jobs", "the webhook job field", Status.UNSUPPORTED),
    Feature("jobs.field.lowPriority", "jobs", "the lowPriority job field", Status.UNSUPPORTED),
    Feature("jobs.field.s3Config", "jobs", "the s3Config job field", Status.UNSUPPORTED),
)

_BY_ID: dict[str, Feature] = {feature.id: feature for feature in FEATURES}


def get_feature(feature_id: str) -> Feature:
    return _BY_ID[feature_id]


def check_feature(feature_id: str, strict: bool) -> str | None:
    """Gate a request on a feature row.

    Returns None when supported. For unsupported rows, raises a 501 problem when strict or
    blocking; otherwise (and for ignored rows) returns the text for `X-Emulator-Warning`.
    """
    feature = get_feature(feature_id)
    if feature.status is Status.SUPPORTED:
        return None
    if feature.status is Status.UNSUPPORTED and (strict or feature.blocking):
        raise ProblemError(
            501,
            "Not Implemented",
            f"The emulator does not support {feature.description} yet. "
            "See the compatibility matrix in the README.",
            code="emulator_unsupported",
        )
    action = "ignores" if feature.status is Status.IGNORED else "does not support"
    return f"The emulator {action} {feature.description}."


def render_matrix() -> str:
    rows = sorted(FEATURES, key=lambda f: (f.surface, f.id))
    lines = ["| Feature | Surface | Status |", "| --- | --- | --- |"]
    lines += [
        f"| `{f.id}` | {f.surface} | {f.status}{' (assumed)' if f.assumed else ''} |" for f in rows
    ]
    lines += [
        "",
        "*(assumed)*: supported by a rule the live probe did not settle; see "
        "[Probed rules](docs/design.md#probed-rules) and, for load-balanced endpoints, "
        "[Probed rules: load-balanced endpoints]"
        "(docs/design-load-balanced.md#probed-rules-load-balanced-endpoints).",
    ]
    return "\n".join(lines)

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
    surface: Literal["management", "jobs"]
    description: str
    status: Status
    # References "<scenario>:<step label>" of conformance steps that exercise the feature.
    fixture_steps: tuple[str, ...] = ()
    # Rejected with 501 even when strict mode is off.
    blocking: bool = False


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


_JOB_OPERATIONS = {
    "run": "the /run operation",
    "runsync": "the /runsync operation",
    "status": "the /status operation",
    "cancel": "the /cancel operation",
    "retry": "the /retry operation",
    "purge-queue": "the /purge-queue operation",
    "health": "the endpoint /health operation",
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
    # Observed live, not in the spec: a deleted endpoint's name stays reserved. No fixture
    # yet: the endpoint_name_reserved scenario records it on the next live run.
    (
        "endpoint-name-reserved",
        "rejecting an endpoint name that a deleted endpoint used",
        Status.SUPPORTED,
        (),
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
    Feature(
        "management.endpoints.type.LOAD_BALANCER",
        "management",
        "load-balanced endpoints",
        Status.UNSUPPORTED,
        blocking=True,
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
        Feature(f"jobs.{op}", "jobs", description, Status.UNSUPPORTED)
        for op, description in _JOB_OPERATIONS.items()
    ),
    Feature("jobs.stream", "jobs", "the /stream operation", Status.UNSUPPORTED, blocking=True),
    Feature(
        "jobs.status-sync",
        "jobs",
        "the synchronous /status operation",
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
    lines += [f"| `{f.id}` | {f.surface} | {f.status} |" for f in rows]
    return "\n".join(lines)

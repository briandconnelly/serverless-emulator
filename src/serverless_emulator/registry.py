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


def _crud(resource: str, noun: str, status: Status) -> tuple[Feature, ...]:
    verbs = {
        "create": "creating",
        "get": "getting",
        "list": "listing",
        "update": "updating",
        "delete": "deleting",
    }
    return tuple(
        Feature(f"management.{resource}.{op}", "management", f"{verb} {noun}", status)
        for op, verb in verbs.items()
    )


_JOB_OPERATIONS = {
    "run": "the /run operation",
    "runsync": "the /runsync operation",
    "status": "the /status operation",
    "cancel": "the /cancel operation",
    "retry": "the /retry operation",
    "purge-queue": "the /purge-queue operation",
    "health": "the endpoint /health operation",
}

FEATURES: tuple[Feature, ...] = (
    *_crud("templates", "templates", Status.SUPPORTED),
    *_crud("endpoints", "endpoints", Status.UNSUPPORTED),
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

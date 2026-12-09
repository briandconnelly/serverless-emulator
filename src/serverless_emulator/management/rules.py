"""Spec prose rules: request constraints the OpenAPI document states only in descriptions.

Each rule has a `management.rule.<slug>` registry row; docs/design.md "Management prose
rules" quotes the sentence each comes from. Supported rules have a `check`, run on the
resulting record after defaults, template resolution and the PATCH merge. Rules the
emulator cannot check (they need Runpod's catalog or account state) have a `trigger`
instead, which decides when the response carries the row's warning.

`check` and `trigger` take `(result, previous, body)`: the record about to be stored, the
stored record before a PATCH (None on create) and the raw request body.
"""

import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

from fastapi import Request, Response

from serverless_emulator.errors import ProblemError
from serverless_emulator.management.common import gate, parse_command
from serverless_emulator.registry import Status, get_feature

type Resource = Literal["template", "endpoint"]
type Check = Callable[[dict, dict | None, dict], str | None]
type Trigger = Callable[[dict, dict | None, dict], bool]

# management.rule.endpoint-name-reserved, checked by the endpoint routes (they need the
# store). The live API's detail, verbatim (observed live; the fixture masks it).
ENDPOINT_NAME_RESERVED_DETAIL = (
    "endpoint template names must be unique. check that you do not already have an "
    "endpoint with a similar template."
)

# Registry host of a private Amazon ECR image.
_ECR_IMAGE = re.compile(r"^\d{12}\.dkr\.ecr\.[a-z0-9-]+\.amazonaws\.com(\.cn)?/")


@dataclass(frozen=True)
class Rule:
    feature_id: str
    resource: Resource
    check: Check | None = None
    trigger: Trigger | None = None


def idle_timeout_not_applicable(record: dict) -> bool:
    """`EndpointWorkers.idleTimeout` does not apply to queue endpoints scaling on requests."""
    return record["type"] == "QUEUE" and record["scaling"]["type"] == "REQUEST_COUNT"


def _compute_exactly_one(result: dict, previous: dict | None, body: dict) -> str | None:
    if previous is None and ("gpu" in body) == ("cpu" in body):
        return "Specify exactly one of gpu or cpu."
    return None


def _compute_family_immutable(result: dict, previous: dict | None, body: dict) -> str | None:
    if previous is None:
        return None
    if any(field in body and field not in previous for field in ("gpu", "cpu")):
        return (
            "Endpoint compute family cannot be changed: send gpu only to a GPU endpoint and "
            "cpu only to a CPU endpoint, never both."
        )
    return None


def _cuda_exclusive(result: dict, previous: dict | None, body: dict) -> str | None:
    gpu = result.get("gpu", {})
    if gpu.get("allowedCudaVersions") and gpu.get("minCudaVersion"):
        return (
            "A non-empty gpu.allowedCudaVersions and gpu.minCudaVersion are mutually "
            "exclusive; on PATCH, clear the one the endpoint already carries in the same "
            "request."
        )
    return None


def _idle_timeout_request_count(result: dict, previous: dict | None, body: dict) -> str | None:
    # "rejected on create/update ... for that combination": only a value sent in this
    # request is rejected. A stored one is kept and omitted from responses.
    if idle_timeout_not_applicable(result) and "idleTimeout" in body.get("workers", {}):
        return "workers.idleTimeout does not apply to a QUEUE endpoint scaling on REQUEST_COUNT."
    return None


def _lb_scaling_request_count(result: dict, previous: dict | None, body: dict) -> str | None:
    # The create schema already requires REQUEST_COUNT; only PATCH needs this prose rule.
    if (
        previous is not None
        and result["type"] == "LOAD_BALANCER"
        and result["scaling"]["type"] != "REQUEST_COUNT"
    ):
        return "LOAD_BALANCER endpoints must scale on REQUEST_COUNT."
    return None


def _cpu_vcpu_power_of_two(result: dict, previous: dict | None, body: dict) -> str | None:
    counts = [cpu["vcpuCount"] for cpu in result.get("cpu", [])]
    if any(count & (count - 1) for count in counts):
        return "cpu[].vcpuCount must be a power of two."
    return None


def _mounts_one_kind(result: dict, previous: dict | None, body: dict) -> str | None:
    if sum(1 for volumes in result.get("mounts", {}).values() if volumes) > 1:
        return (
            "An endpoint can carry only one kind of volume (network, global or external); to "
            "switch kinds, send [] for the current kind and the new list in the same request."
        )
    return None


def _network_volumes_agree(result: dict, previous: dict | None, body: dict) -> str | None:
    network = body.get("mounts", {}).get("network")
    if network is None or "networkVolumes" not in body:
        return None
    if [mount["volumeId"] for mount in network] != body["networkVolumes"]:
        return (
            "mounts.network and the deprecated networkVolumes must agree exactly when sent "
            "together."
        )
    return None


def _args_command_agree(result: dict, previous: dict | None, body: dict) -> str | None:
    if "args" not in body:
        return None
    entrypoint, cmd = parse_command(body["args"])
    if body.get("entrypoint", entrypoint) != entrypoint or body.get("cmd", cmd) != cmd:
        return "args and entrypoint/cmd must describe the same command when sent together."
    return None


def _excluded_types_sent(result: dict, previous: dict | None, body: dict) -> bool:
    return "excludedTypes" in body.get("gpu", {})


def _cpu_sent(result: dict, previous: dict | None, body: dict) -> bool:
    return result["type"] != "LOAD_BALANCER" and "cpu" in body


def _cpu_disk_in_play(result: dict, previous: dict | None, body: dict) -> bool:
    # On create the bound applies to a defaulted disk too.
    changed = previous is None or bool({"disk", "cpu", "templateId"} & body.keys())
    return result["type"] != "LOAD_BALANCER" and "cpu" in result and changed


def _several_network_volumes_sent(result: dict, previous: dict | None, body: dict) -> bool:
    network = body.get("mounts", {}).get("network", body.get("networkVolumes", []))
    return len(network) > 1


def _ecr_without_credential(result: dict, previous: dict | None, body: dict) -> bool:
    # "a patch that changes neither `image` nor `registry` is not [checked]"
    changed = previous is None or bool({"image", "registry", "templateId"} & body.keys())
    image = result.get("image") or ""
    return changed and result.get("registry") is None and bool(_ECR_IMAGE.match(image))


def _turns_flashboot_on(result: dict, previous: dict | None, body: dict) -> bool:
    was_on = previous is not None and previous["flashboot"] != "OFF"
    return body.get("flashboot", "OFF") != "OFF" and not was_on


def _id(slug: str) -> str:
    return f"management.rule.{slug}"


RULES: tuple[Rule, ...] = (
    Rule(_id("compute-exactly-one"), "endpoint", check=_compute_exactly_one),
    Rule(_id("compute-family-immutable"), "endpoint", check=_compute_family_immutable),
    Rule(_id("cuda-exclusive"), "endpoint", check=_cuda_exclusive),
    Rule(_id("idle-timeout-request-count"), "endpoint", check=_idle_timeout_request_count),
    Rule(_id("lb-scaling-request-count"), "endpoint", check=_lb_scaling_request_count),
    Rule(_id("cpu-vcpu-power-of-two"), "endpoint", check=_cpu_vcpu_power_of_two),
    Rule(_id("mounts-one-kind"), "endpoint", check=_mounts_one_kind),
    Rule(_id("network-volumes-agree"), "endpoint", check=_network_volumes_agree),
    # `BaseContainerConfig` is shared, so its rule applies to both resources.
    Rule(_id("args-command-agree"), "template", check=_args_command_agree),
    Rule(_id("args-command-agree"), "endpoint", check=_args_command_agree),
    Rule(_id("gpu-excluded-types-catalog"), "endpoint", trigger=_excluded_types_sent),
    Rule(_id("cpu-vcpu-flavor"), "endpoint", trigger=_cpu_sent),
    Rule(_id("cpu-disk-limit"), "endpoint", trigger=_cpu_disk_in_play),
    Rule(_id("network-volume-per-data-center"), "endpoint", trigger=_several_network_volumes_sent),
    Rule(_id("ecr-delegation"), "endpoint", trigger=_ecr_without_credential),
    Rule(_id("flashboot-tier-limit"), "endpoint", trigger=_turns_flashboot_on),
)


def run_rules(resource: Resource, result: dict, previous: dict | None, body: dict) -> list[str]:
    """Check `resource`'s rules in order, raising a 400 problem on the first failure.

    Returns the feature ids of triggered rules the emulator does not check, for the caller
    to gate (warn, or 501 in strict mode for unsupported rows).
    """
    triggered: list[str] = []
    for rule in RULES:
        if rule.resource != resource:
            continue
        if rule.check is not None:
            detail = rule.check(result, previous, body)
            if detail is not None:
                raise ProblemError(400, "Bad Request", detail)
        elif rule.trigger is not None and rule.trigger(result, previous, body):
            assert get_feature(rule.feature_id).status is not Status.SUPPORTED
            triggered.append(rule.feature_id)
    return triggered


def enforce_rules(
    request: Request,
    response: Response,
    resource: Resource,
    result: dict,
    previous: dict | None,
    body: dict,
) -> None:
    """`run_rules`, attaching each triggered unchecked rule's warning to `response`."""
    for feature_id in run_rules(resource, result, previous, body):
        gate(request, response, feature_id)

"""`/v2/serverless`: create, list, get, update and delete serverless endpoints.

The resource returned for a stored endpoint follows the "Request-to-resource mapping:
Endpoint" table in docs/design.md.
"""

import copy
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, Query, Request, Response

from serverless_emulator.bodies import json_object_body
from serverless_emulator.errors import ProblemError
from serverless_emulator.ids import new_id
from serverless_emulator.kinds import KINDS, EndpointKind, base_url_for
from serverless_emulator.management import templates
from serverless_emulator.management.common import (
    add_warning,
    apply_command,
    ensure_valid_resource,
    gate,
    get_spec,
    get_store,
    parse_command,
    validate_request,
)
from serverless_emulator.management.merge import ENDPOINT_MERGE_TABLE, merge_patch
from serverless_emulator.management.rules import enforce_rules, idle_timeout_not_applicable
from serverless_emulator.pagination import MAX_LIMIT, paginate
from serverless_emulator.registry import check_feature
from serverless_emulator.spec import Spec
from serverless_emulator.store import Store

CREATE_REQUEST = "#/components/schemas/CreateEndpointRequest"
UPDATE_REQUEST = "#/components/schemas/UpdateEndpointRequest"
ENDPOINT = "#/components/schemas/Endpoint"

# Container settings a template supplies (CreateEndpointRequest.templateId).
TEMPLATE_FIELDS = ("image", "args", "disk", "ports", "env", "registry")
MOUNT_KINDS = ("network", "global", "external")
IDLE_TIMEOUT = "workers.idleTimeout"

# Mapping-table values for fields the spec gives no default for. All assumed.
_ASSUMED_DEFAULTS: dict[str, Any] = {
    "args": "",
    "disk": 20,
    "ports": [],
    "env": {},
    "registry": None,
    "dataCenterIds": [],
}

# GB of memory per vCPU, from https://docs.runpod.io/sdk/configuration/cpu-types.
CPU_MEMORY_GB_PER_VCPU = {"cpu3c": 2, "cpu3g": 4, "cpu5c": 2}
# For flavors missing from that table (assumed).
ASSUMED_MEMORY_GB_PER_VCPU = 4

router = APIRouter()


def _not_found() -> ProblemError:
    return ProblemError(404, "Not Found", "endpoint not found")


def _leaf_paths(value: dict, prefix: str = "") -> set[str]:
    """Dotted paths of the non-object values in `value`."""
    paths: set[str] = set()
    for key, child in value.items():
        if isinstance(child, dict):
            paths |= _leaf_paths(child, f"{prefix}{key}.")
        else:
            paths.add(f"{prefix}{key}")
    return paths


def _apply_conditional_defaults(spec: Spec, record: dict) -> None:
    """`workers.idleTimeout` exists only where it applies (mapping table).

    A defaulted value is dropped where it does not apply, and the default comes back
    when it applies again. An explicit value is left for the idle-timeout rule to reject.
    """
    workers = record["workers"]
    defaulted = record["defaulted_fields"]
    if idle_timeout_not_applicable(record):
        if IDLE_TIMEOUT in defaulted:
            workers.pop("idleTimeout", None)
    elif "idleTimeout" not in workers:
        default = spec.apply_defaults(CREATE_REQUEST, {"workers": {}})["workers"]["idleTimeout"]
        workers["idleTimeout"] = default
        defaulted.add(IDLE_TIMEOUT)


def _memory_gb(cpu: dict) -> int:
    per_vcpu = CPU_MEMORY_GB_PER_VCPU.get(cpu["id"], ASSUMED_MEMORY_GB_PER_VCPU)
    return cpu["vcpuCount"] * per_vcpu


def to_endpoint_resource(stored: dict, base_url: str) -> dict:
    """Project an internal endpoint record onto the `Endpoint` schema."""
    record = {**copy.deepcopy(_ASSUMED_DEFAULTS), **copy.deepcopy(stored)}
    kind = KINDS[record["type"]]
    entrypoint, cmd = parse_command(record["args"])
    stored_mounts = record.get("mounts", {})
    mounts = {name: stored_mounts.get(name, []) for name in MOUNT_KINDS}
    workers = {
        "min": record["workers"]["min"],
        "max": record["workers"]["max"],
        "initTimeout": record["workers"].get("initTimeout"),
    }
    if "idleTimeout" in record["workers"]:
        workers["idleTimeout"] = record["workers"]["idleTimeout"]
    resource: dict[str, Any] = {
        "id": record["id"],
        "name": record["name"],
        "type": record["type"],
        "requestUrls": kind.request_urls(base_url, record["id"]),
        **{field: record[field] for field in TEMPLATE_FIELDS if field in record},
        "entrypoint": entrypoint,
        "cmd": cmd,
        "workers": workers,
        "scaling": record["scaling"],
        "dataCenterIds": record["dataCenterIds"],
        "networkVolumes": [mount["volumeId"] for mount in mounts["network"]],
        "mounts": mounts,
        "timeout": record["timeout"],
        "flashboot": record["flashboot"],
        "createdAt": record["createdAt"],
    }
    if "gpu" in record:
        resource["gpu"] = {"allowedCudaVersions": [], "minCudaVersion": None, **record["gpu"]}
    if "cpu" in record:
        resource["cpu"] = [{**cpu, "memory": _memory_gb(cpu)} for cpu in record["cpu"]]
    return resource


def _resolve_kind(request: Request, endpoint_type: str) -> EndpointKind:
    kind = KINDS.get(endpoint_type)
    if kind is None:
        check_feature(f"management.endpoints.type.{endpoint_type}", request.app.state.config.strict)
        # Every endpoint type without a kind is registered as a blocking feature.
        raise RuntimeError(f"endpoint type {endpoint_type} has no kind")
    return kind


def _source_template(store: Store, template_id: str) -> dict:
    """The `Template` resource for `templateId`, which must be a serverless template."""
    template = templates.to_template_resource(templates.get_template_record(store, template_id))
    if not template["serverless"]:
        raise ProblemError(
            422, "Unprocessable Entity", f"template {template_id} is not a serverless template"
        )
    return template


def _apply_template(record: dict, body: dict, template: dict) -> None:
    """Fill container settings absent from `body` with the template's; merge `env`."""
    for field in TEMPLATE_FIELDS:
        if field not in body:
            record[field] = copy.deepcopy(template[field])
    record["env"] = {**template["env"], **body.get("env", {})}


def _apply_network_volumes(record: dict, body: dict) -> None:
    """Store the deprecated `networkVolumes` as `mounts.network` (see the mapping table).

    Reads `body`, since a PATCH clear (`[]`) has already removed the field from `record`.
    """
    record.pop("networkVolumes", None)
    volumes = body.get("networkVolumes")
    if volumes is not None and "network" not in body.get("mounts", {}):
        record.setdefault("mounts", {})["network"] = [{"volumeId": v} for v in volumes]


def _catalog_warnings(request: Request, response: Response, body: dict) -> None:
    gpu = body.get("gpu", {})
    cpus = body.get("cpu", [])
    if gpu.get("pools") or gpu.get("excludedTypes") or cpus or body.get("dataCenterIds"):
        gate(request, response, "management.endpoints.catalog-ids")
    for cpu in cpus:
        if cpu["id"] not in CPU_MEMORY_GB_PER_VCPU:
            add_warning(
                response,
                f"CPU flavor {cpu['id']} is not in the public CPU types table; the emulator "
                f"assumes {ASSUMED_MEMORY_GB_PER_VCPU} GB of memory per vCPU.",
            )


def _bound_template_name(record: dict) -> str:
    return f"{record['name']} (endpoint {record['id']})"


def _bound_template(spec: Spec, record: dict, template_id: str) -> dict:
    """The template bound to an endpoint, holding its container settings."""
    container = {
        field: copy.deepcopy(record[field]) for field in TEMPLATE_FIELDS if field in record
    }
    template = spec.apply_defaults(
        templates.CREATE_REQUEST,
        {"name": _bound_template_name(record), **container, "serverless": True},
    )
    template["id"] = template_id
    return template


def _sync_bound_template(store: Store, record: dict) -> None:
    """Keep the bound template's name and container settings in step with the endpoint."""
    bound = store.templates.get(record["bound_template_id"])
    if bound is None:
        return
    bound["name"] = _bound_template_name(record)
    for field in TEMPLATE_FIELDS:
        if field in record:
            bound[field] = copy.deepcopy(record[field])
        else:
            bound.pop(field, None)  # cleared on the endpoint


def _resource(request: Request, spec: Spec, record: dict) -> dict:
    base_url = base_url_for(request, request.app.state.config)
    return ensure_valid_resource(spec, ENDPOINT, to_endpoint_resource(record, base_url))


def _get_record(store: Store, endpoint_id: str) -> dict:
    record = store.endpoints.get(endpoint_id)
    if record is None:
        raise _not_found()
    return record


@router.post("/v2/serverless", status_code=201)
async def create_endpoint(request: Request, response: Response) -> dict:
    spec = get_spec(request)
    store = get_store(request)
    body = await json_object_body(request)
    validate_request(spec, CREATE_REQUEST, body)
    kind = _resolve_kind(request, body["type"])
    gate(request, response, kind.feature_id)

    # Child defaults of `workers` apply even when the object is omitted.
    record = spec.apply_defaults(CREATE_REQUEST, {"workers": {}, **body})
    record["defaulted_fields"] = _leaf_paths(record) - _leaf_paths(body)
    _apply_conditional_defaults(spec, record)
    with store.lock:
        template_id = record.pop("templateId", None)
        if template_id is not None:
            template = _source_template(store, template_id)
            _apply_template(record, body, template)
            gpu = record.get("gpu")
            if gpu is not None and not {"allowedCudaVersions", "minCudaVersion"} & gpu.keys():
                gpu["allowedCudaVersions"] = copy.deepcopy(template["allowedCudaVersions"])
        apply_command(record, body)
        _apply_network_volumes(record, body)
        enforce_rules(request, response, "endpoint", record, None, body)
        record["id"] = new_id()
        record["createdAt"] = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        record["bound_template_id"] = new_id()
        _catalog_warnings(request, response, body)
        resource = _resource(request, spec, record)
        store.add("endpoints", record["id"], record)
        bound = _bound_template(spec, record, record["bound_template_id"])
        store.add("templates", bound["id"], bound)
    return resource


@router.get("/v2/serverless")
async def list_endpoints(
    request: Request,
    response: Response,
    filters: str | None = Query(None),
    cursor: str | None = Query(None),
    limit: int | None = Query(None),
) -> dict:
    gate(request, response, "management.endpoints.list")
    if filters is not None:
        gate(request, response, "management.endpoints.list.filters")
    store = get_store(request)
    with store.lock:
        items = list(store.endpoints.values())
        seq = dict(store.seq)
    effective_limit = MAX_LIMIT if limit is None else limit
    page, pagination = paginate(
        items, seq, cursor, limit, "listEndpoints", {"limit": str(effective_limit)}
    )
    base_url = base_url_for(request, request.app.state.config)
    return {
        "endpoints": [to_endpoint_resource(r, base_url) for r in page],
        "pagination": pagination,
    }


@router.get("/v2/serverless/{endpoint_id}")
async def get_endpoint(endpoint_id: str, request: Request, response: Response) -> dict:
    gate(request, response, "management.endpoints.get")
    record = _get_record(get_store(request), endpoint_id)
    return to_endpoint_resource(record, base_url_for(request, request.app.state.config))


@router.patch("/v2/serverless/{endpoint_id}")
async def update_endpoint(endpoint_id: str, request: Request, response: Response) -> dict:
    gate(request, response, "management.endpoints.update")
    spec = get_spec(request)
    store = get_store(request)
    body = await json_object_body(request)
    validate_request(spec, UPDATE_REQUEST, body)
    with store.lock:
        previous = _get_record(store, endpoint_id)
        patch = copy.deepcopy(body)
        template_id = patch.pop("templateId", None)
        if template_id is not None:
            # Applied as if sent in this body; `env` then replaces the endpoint's.
            _apply_template(patch, body, _source_template(store, template_id))
        record = merge_patch(previous, patch, ENDPOINT_MERGE_TABLE)
        apply_command(record, body)
        _apply_network_volumes(record, body)
        record["defaulted_fields"] = previous["defaulted_fields"] - _leaf_paths(body)
        _apply_conditional_defaults(spec, record)
        enforce_rules(request, response, "endpoint", record, previous, body)
        _catalog_warnings(request, response, body)
        resource = _resource(request, spec, record)
        store.endpoints[endpoint_id] = record
        _sync_bound_template(store, record)
    return resource


@router.delete("/v2/serverless/{endpoint_id}", status_code=204)
async def delete_endpoint(endpoint_id: str, request: Request, response: Response) -> None:
    gate(request, response, "management.endpoints.delete")
    store = get_store(request)
    with store.lock:
        record = _get_record(store, endpoint_id)
        store.remove("endpoints", endpoint_id)
        # Cascade to the endpoint's bound template only (mapping table), never to a
        # template referenced by `templateId`.
        store.remove("templates", record["bound_template_id"])

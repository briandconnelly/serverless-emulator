"""`/v2/serverless`: create, list, get, update and delete serverless endpoints.

The resource returned for a stored endpoint follows the "Request-to-resource mapping:
Endpoint" table in docs/design.md.
"""

import copy
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, Query, Request, Response

from serverless_emulator.errors import ProblemError
from serverless_emulator.ids import new_id
from serverless_emulator.kinds import KINDS, EndpointKind, base_url_for
from serverless_emulator.management import templates
from serverless_emulator.management.common import (
    add_warning,
    apply_command,
    command_fields,
    ensure_valid_resource,
    gate,
    get_scheduler,
    get_spec,
    get_store,
    no_content,
    request_body,
)
from serverless_emulator.management.merge import ENDPOINT_MERGE_TABLE, merge_patch
from serverless_emulator.management.rules import (
    ENDPOINT_NAME_RESERVED_DETAIL,
    enforce_rules,
    idle_timeout_not_applicable,
)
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

# Mapping-table values for fields the spec gives no default for, as observed live
# (fixture `endpoint_crud_queue`). `ports`, `env` and `registry` are omitted when unset.
_DEFAULTS: dict[str, Any] = {
    "args": "",
    "disk": 10,
    "dataCenterIds": [],
}
# Omitted from responses at their unset value (observed live).
_OMITTED_WHEN_UNSET: dict[str, Any] = {"ports": [], "env": {}, "registry": None}
# Live responses carry these where the spec allows omission (observed live). `userId` is
# synthetic; `version` stays 1 (whether edits bump it was not probed).
EMULATOR_USER_ID = "user_emulator"
_FIXED_FIELDS: dict[str, Any] = {"tags": [], "userId": EMULATOR_USER_ID, "version": 1}

# GB of memory per vCPU, from https://docs.runpod.io/sdk/configuration/cpu-types.
CPU_MEMORY_GB_PER_VCPU = {"cpu3c": 2, "cpu3g": 4, "cpu5c": 2}
# For flavors missing from that table (assumed).
ASSUMED_MEMORY_GB_PER_VCPU = 4

router = APIRouter()


def _not_found() -> ProblemError:
    return ProblemError(404, "Not Found", "endpoint not found")


def _memory_gb(cpu: dict) -> int:
    per_vcpu = CPU_MEMORY_GB_PER_VCPU.get(cpu["id"], ASSUMED_MEMORY_GB_PER_VCPU)
    return cpu["vcpuCount"] * per_vcpu


def _is_unset(field: str, value: object) -> bool:
    return field in _OMITTED_WHEN_UNSET and value == _OMITTED_WHEN_UNSET[field]


def to_endpoint_resource(stored: dict, base_url: str) -> dict:
    """Project an internal endpoint record onto the `Endpoint` schema."""
    record = {**copy.deepcopy(_DEFAULTS), **copy.deepcopy(stored)}
    kind = KINDS[record["type"]]
    stored_mounts = record.get("mounts", {})
    mounts = {name: stored_mounts.get(name, []) for name in MOUNT_KINDS}
    workers = {
        "min": record["workers"]["min"],
        "max": record["workers"]["max"],
        "initTimeout": record["workers"].get("initTimeout"),
    }
    # Always stored (default or explicit); omitted from responses where it does not apply
    # (`EndpointWorkers.idleTimeout`), and shown again when it applies again.
    if not idle_timeout_not_applicable(record):
        workers["idleTimeout"] = record["workers"]["idleTimeout"]
    resource: dict[str, Any] = {
        "id": record["id"],
        "name": record["name"],
        "type": record["type"],
        "requestUrls": kind.request_urls(base_url, record),
        **{
            field: record[field]
            for field in TEMPLATE_FIELDS
            if field in record and not _is_unset(field, record[field])
        },
        **command_fields(record["args"]),
        "workers": workers,
        "scaling": record["scaling"],
        "dataCenterIds": record["dataCenterIds"],
        "networkVolumes": [mount["volumeId"] for mount in mounts["network"]],
        "mounts": mounts,
        "timeout": record["timeout"],
        "flashboot": record["flashboot"],
        "createdAt": record["createdAt"],
        **copy.deepcopy(_FIXED_FIELDS),
    }
    if record["type"] == "LOAD_BALANCER" and "ports" not in resource:
        # Live shows one entry per distinct `PORT`/`PORT_HEALTH` on an LB endpoint with no
        # ports (`lb_crud: create endpoint`, `lb_bad_gateway: create endpoint`); the values
        # were masked, so `<port>/http` is **assumed**.
        env = record.get("env", {})
        ports = dict.fromkeys((env.get("PORT", "80"), env.get("PORT_HEALTH", "80")))
        resource["ports"] = [f"{port}/http" for port in ports]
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
        # A template's default disk 0 does not fill: an endpoint from such a template
        # shows the endpoint default (observed live, `endpoint_crud_queue`).
        if field not in body and not (field == "disk" and template["disk"] == 0):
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


def _check_name_reserved(store: Store, record: dict, previous: dict | None) -> None:
    """A deleted endpoint's name stays reserved (fixture `endpoint_name_reserved`)."""
    renamed = previous is None or record["name"] != previous["name"]
    if renamed and record["name"] in store.reserved_endpoint_names:
        raise ProblemError(400, "Bad Request", ENDPOINT_NAME_RESERVED_DETAIL)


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
    body = await request_body(request, spec, CREATE_REQUEST)
    kind = _resolve_kind(request, body["type"])
    gate(request, response, kind.feature_id)

    # Child defaults of `workers` apply even when the object is omitted.
    record = spec.apply_defaults(CREATE_REQUEST, {"workers": {}, **body})
    if "timeout" not in body:
        record["timeout"] = 0  # observed live; the spec's default is 300000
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
        _check_name_reserved(store, record, None)
        record["id"] = new_id()
        record["createdAt"] = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        _catalog_warnings(request, response, body)
        resource = _resource(request, spec, record)
        get_scheduler(request).endpoint_write(
            record["id"], lambda: store.add("endpoints", record["id"], record)
        )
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
    body = await request_body(request, spec, UPDATE_REQUEST)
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
        enforce_rules(request, response, "endpoint", record, previous, body)
        _check_name_reserved(store, record, previous)
        _catalog_warnings(request, response, body)
        resource = _resource(request, spec, record)

        def apply() -> None:
            store.endpoints[endpoint_id] = record
            request.app.state.emulator.lb.endpoint_changed(endpoint_id)

        get_scheduler(request).endpoint_write(endpoint_id, apply)
    return resource


@router.delete("/v2/serverless/{endpoint_id}", status_code=204, response_class=Response)
async def delete_endpoint(endpoint_id: str, request: Request, response: Response) -> Response:
    gate(request, response, "management.endpoints.delete")
    store = get_store(request)
    with store.lock:
        record = _get_record(store, endpoint_id)

        def apply() -> None:
            store.remove("endpoints", endpoint_id)
            store.reserved_endpoint_names.add(record["name"])
            request.app.state.emulator.lb.forget_endpoint(endpoint_id)

        get_scheduler(request).endpoint_write(endpoint_id, apply, deleted=True)
    return no_content(response)

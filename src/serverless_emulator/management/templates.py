"""`/v2/templates`: create, list, get, update and delete templates.

The resource returned for a stored template follows the "Request-to-resource mapping:
Template" table in docs/design.md.
"""

import copy
from typing import Any

from fastapi import APIRouter, Query, Request, Response

from serverless_emulator.errors import ProblemError
from serverless_emulator.ids import new_id
from serverless_emulator.management.common import (
    apply_command,
    command_fields,
    ensure_valid_resource,
    gate,
    get_spec,
    get_store,
    no_content,
    request_body,
)
from serverless_emulator.management.merge import TEMPLATE_MERGE_TABLE, merge_patch
from serverless_emulator.management.rules import enforce_rules
from serverless_emulator.pagination import MAX_LIMIT, paginate
from serverless_emulator.store import Store

CREATE_REQUEST = "#/components/schemas/CreateTemplateRequest"
UPDATE_REQUEST = "#/components/schemas/UpdateTemplateRequest"
TEMPLATE = "#/components/schemas/Template"

# Mapping-table values for Template fields the spec requires but gives no default for,
# as observed live (fixture `template_crud`, observation "template defaults").
_DEFAULTS: dict[str, Any] = {
    "args": "",
    "disk": 0,
    "mounts": {},
    "ports": [],
    "env": {},
    "registry": None,
    "allowedCudaVersions": [],
}
# The live default disk 0 breaks the spec's own `Template.disk` minimum of 1.
TOLERATED_ERRORS = frozenset({"$.disk: 0 is less than the minimum of 1"})

router = APIRouter()


def _not_found() -> ProblemError:
    return ProblemError(404, "Not Found", "template not found")


def to_template_resource(stored: dict) -> dict:
    """Project an internal template record onto the `Template` schema."""
    resource = {**copy.deepcopy(_DEFAULTS), **copy.deepcopy(stored)}
    return {**resource, **command_fields(resource["args"])}


def get_template_record(store: Store, template_id: str) -> dict:
    record = store.templates.get(template_id)
    if record is None:
        raise _not_found()
    return record


@router.post("/v2/templates", status_code=201)
async def create_template(request: Request, response: Response) -> dict:
    gate(request, response, "management.templates.create")
    spec = get_spec(request)
    body = await request_body(request, spec, CREATE_REQUEST)
    record = spec.apply_defaults(CREATE_REQUEST, body)
    apply_command(record, body)
    enforce_rules(request, response, "template", record, None, body)
    record["id"] = new_id()
    resource = ensure_valid_resource(spec, TEMPLATE, to_template_resource(record), TOLERATED_ERRORS)
    get_store(request).add("templates", record["id"], record)
    return resource


@router.get("/v2/templates")
async def list_templates(
    request: Request,
    response: Response,
    cursor: str | None = Query(None),
    limit: int | None = Query(None),
) -> dict:
    gate(request, response, "management.templates.list")
    store = get_store(request)
    with store.lock:
        items = list(store.templates.values())
        seq = dict(store.seq)
    effective_limit = MAX_LIMIT if limit is None else limit
    page, pagination = paginate(
        items, seq, cursor, limit, "listTemplates", {"limit": str(effective_limit)}
    )
    return {"templates": [to_template_resource(r) for r in page], "pagination": pagination}


@router.get("/v2/templates/{template_id}")
async def get_template(template_id: str, request: Request, response: Response) -> dict:
    gate(request, response, "management.templates.get")
    return to_template_resource(get_template_record(get_store(request), template_id))


@router.patch("/v2/templates/{template_id}")
async def update_template(template_id: str, request: Request, response: Response) -> dict:
    gate(request, response, "management.templates.update")
    spec = get_spec(request)
    store = get_store(request)
    body = await request_body(request, spec, UPDATE_REQUEST)
    with store.lock:
        previous = get_template_record(store, template_id)
        record = merge_patch(previous, body, TEMPLATE_MERGE_TABLE)
        apply_command(record, body)
        enforce_rules(request, response, "template", record, previous, body)
        resource = ensure_valid_resource(
            spec, TEMPLATE, to_template_resource(record), TOLERATED_ERRORS
        )
        store.templates[template_id] = record
    return resource


@router.delete("/v2/templates/{template_id}", status_code=204, response_class=Response)
async def delete_template(template_id: str, request: Request, response: Response) -> Response:
    gate(request, response, "management.templates.delete")
    store = get_store(request)
    with store.lock:
        get_template_record(store, template_id)
        # deleteTemplate rejects a template "bound to a serverless endpoint", but an
        # endpoint's bound template is hidden: never listed, its id never returned. A
        # `templateId` source is copied, so deleting it succeeds (fixture
        # `template_delete_bound`); the emulator has no reachable bound template.
        store.remove("templates", template_id)
    return no_content(response)

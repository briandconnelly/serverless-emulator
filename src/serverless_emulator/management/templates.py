"""`/v2/templates`: create, list, get, update and delete templates.

The resource returned for a stored template follows the "Request-to-resource mapping:
Template" table in docs/design.md.
"""

import copy
import json
import shlex
from typing import Any

from fastapi import APIRouter, Query, Request, Response

from serverless_emulator.bodies import json_object_body
from serverless_emulator.errors import ProblemError
from serverless_emulator.ids import new_id
from serverless_emulator.pagination import MAX_LIMIT, paginate
from serverless_emulator.registry import check_feature
from serverless_emulator.spec import Spec
from serverless_emulator.store import Store

CREATE_REQUEST = "#/components/schemas/CreateTemplateRequest"
UPDATE_REQUEST = "#/components/schemas/UpdateTemplateRequest"
TEMPLATE = "#/components/schemas/Template"

# Mapping-table values for Template fields the spec requires but gives no default for.
# All are assumed until the conformance probe observes the real values.
_ASSUMED_DEFAULTS: dict[str, Any] = {
    "args": "",
    "disk": 50,
    "mounts": {},
    "ports": [],
    "env": {},
    "registry": None,
    "allowedCudaVersions": [],
}

router = APIRouter()


def _spec(request: Request) -> Spec:
    spec = request.app.state.emulator.spec
    assert spec is not None, "the OpenAPI document is loaded before the app serves requests"
    return spec


def _store(request: Request) -> Store:
    return request.app.state.emulator.store


def _gate(request: Request, response: Response, feature_id: str) -> None:
    warning = check_feature(feature_id, request.app.state.config.strict)
    if warning:
        response.headers["X-Emulator-Warning"] = warning


def _not_found() -> ProblemError:
    return ProblemError(404, "Not Found", "template not found")


def _validate_request(spec: Spec, ref: str, body: dict) -> None:
    errors = spec.validate(ref, body)
    if errors:
        raise ProblemError(
            422, "Unprocessable Entity", "Request failed schema validation.", errors=errors
        )


def _parse_command(args: str) -> tuple[list[str], list[str]]:
    """Deconstruct stored `args` into `(entrypoint, cmd)`."""
    if not args:
        return [], []
    try:
        parsed = json.loads(args)
    except ValueError:
        parsed = None
    if isinstance(parsed, dict) and set(parsed) <= {"entrypoint", "cmd"}:
        parts = [parsed.get("entrypoint", []), parsed.get("cmd", [])]
        if all(isinstance(p, list) and all(isinstance(s, str) for s in p) for p in parts):
            return parts[0], parts[1]
    # A bare shell string is CMD, split into arguments.
    try:
        return [], shlex.split(args)
    except ValueError:
        raise ProblemError(
            400, "Bad Request", "args is not a valid shell command string."
        ) from None


def _encode_command(entrypoint: list[str], cmd: list[str]) -> str:
    command = {key: value for key, value in (("entrypoint", entrypoint), ("cmd", cmd)) if value}
    return json.dumps(command, separators=(",", ":")) if command else ""


def _apply_command(record: dict, body: dict) -> None:
    """Fold `entrypoint`/`cmd` from `body` into `record["args"]`, the stored form."""
    entrypoint = record.pop("entrypoint", None)
    cmd = record.pop("cmd", None)
    if "args" in body or (entrypoint is None and cmd is None):
        # `args` wins. Rejecting a conflicting entrypoint/cmd is a prose rule (Task 8).
        return
    current_entrypoint, current_cmd = _parse_command(record.get("args", ""))
    record["args"] = _encode_command(
        current_entrypoint if entrypoint is None else entrypoint,
        current_cmd if cmd is None else cmd,
    )


def to_template_resource(stored: dict) -> dict:
    """Project an internal template record onto the `Template` schema."""
    resource = {**copy.deepcopy(_ASSUMED_DEFAULTS), **copy.deepcopy(stored)}
    resource["entrypoint"], resource["cmd"] = _parse_command(resource["args"])
    return resource


def _checked_resource(spec: Spec, stored: dict) -> dict:
    resource = to_template_resource(stored)
    if spec.validate(TEMPLATE, resource):
        raise ProblemError(500, "Internal Server Error", "emulator produced an invalid Template")
    return resource


def _get_record(store: Store, template_id: str) -> dict:
    record = store.templates.get(template_id)
    if record is None:
        raise _not_found()
    return record


@router.post("/v2/templates", status_code=201)
async def create_template(request: Request, response: Response) -> dict:
    _gate(request, response, "management.templates.create")
    spec = _spec(request)
    body = await json_object_body(request)
    _validate_request(spec, CREATE_REQUEST, body)
    record = spec.apply_defaults(CREATE_REQUEST, body)
    _apply_command(record, body)
    record["id"] = new_id()
    resource = _checked_resource(spec, record)
    _store(request).add("templates", record["id"], record)
    return resource


@router.get("/v2/templates")
async def list_templates(
    request: Request,
    response: Response,
    cursor: str | None = Query(None),
    limit: int | None = Query(None),
) -> dict:
    _gate(request, response, "management.templates.list")
    store = _store(request)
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
    _gate(request, response, "management.templates.get")
    return to_template_resource(_get_record(_store(request), template_id))


@router.patch("/v2/templates/{template_id}")
async def update_template(template_id: str, request: Request, response: Response) -> dict:
    _gate(request, response, "management.templates.update")
    spec = _spec(request)
    store = _store(request)
    body = await json_object_body(request)
    _validate_request(spec, UPDATE_REQUEST, body)
    with store.lock:
        # Shallow merge until Task 8's merge_patch and PATCH clear rules.
        record = {**copy.deepcopy(_get_record(store, template_id)), **copy.deepcopy(body)}
        _apply_command(record, body)
        resource = _checked_resource(spec, record)
        store.templates[template_id] = record
    return resource


@router.delete("/v2/templates/{template_id}", status_code=204)
async def delete_template(template_id: str, request: Request, response: Response) -> None:
    _gate(request, response, "management.templates.delete")
    store = _store(request)
    with store.lock:
        _get_record(store, template_id)
        store.remove("templates", template_id)

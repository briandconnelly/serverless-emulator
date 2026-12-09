"""The control API on `/_emulator/v1`: script behaviors, list jobs, drive the clock, reset.

A thin layer over the scheduler and `ScriptedBehaviors`; nothing here sees a `Job`.
"""

from typing import Annotated

from fastapi import APIRouter, Request, Response
from pydantic import BaseModel, ConfigDict, Field, StrictInt, TypeAdapter, ValidationError

from serverless_emulator.bodies import json_body
from serverless_emulator.errors import ProblemError
from serverless_emulator.jobs.behaviors import ScriptedBehaviors
from serverless_emulator.jobs.model import Behavior
from serverless_emulator.jobs.scheduler import ClockNotManual, JobGone, JobUnknown, Scheduler
from serverless_emulator.management.common import get_scheduler, get_store, no_content

router = APIRouter(prefix="/_emulator/v1")

_BEHAVIOR = TypeAdapter(Behavior)
_BEHAVIOR_LIST = TypeAdapter(Annotated[list[Behavior], Field(min_length=1)])


class _Advance(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ms: Annotated[StrictInt, Field(ge=0)]


_ADVANCE = TypeAdapter(_Advance)


def _parse[T](adapter: TypeAdapter[T], body: object) -> T:
    """`body` validated by `adapter`; a failure is the repo's 422 schema-validation problem."""
    try:
        return adapter.validate_python(body)
    except ValidationError as exc:
        errors = [
            f"{'.'.join(str(part) for part in err['loc']) or '$'}: {err['msg']}"
            for err in exc.errors()
        ]
        raise ProblemError(
            422, "Unprocessable Entity", "Request failed schema validation.", errors=errors
        ) from None


def _scripted(request: Request) -> ScriptedBehaviors:
    behaviors = request.app.state.emulator.behaviors
    if not isinstance(behaviors, ScriptedBehaviors):
        raise ProblemError(409, "Conflict", "This emulator does not use scripted behaviors.")
    return behaviors


def _require_endpoint(request: Request, endpoint_id: str) -> None:
    if endpoint_id not in get_store(request).endpoints:
        raise ProblemError(404, "Not Found", "Endpoint not found.")


def _require_queue_endpoint(request: Request, endpoint_id: str) -> None:
    _require_endpoint(request, endpoint_id)
    if get_store(request).endpoints[endpoint_id]["type"] == "LOAD_BALANCER":
        # Local contract: LB endpoints do not use queue-based job behaviors.
        raise ProblemError(409, "Conflict", "not allowed for QB API")


@router.put("/endpoints/{endpoint_id}/default-behavior")
async def set_default_behavior(endpoint_id: str, request: Request) -> dict:
    body = await json_body(request)  # read outside the lock: never hold it across an await
    with get_store(request).lock:  # the endpoint must still exist when the behavior is stored
        _require_queue_endpoint(request, endpoint_id)
        behaviors = _scripted(request)
        behavior = _parse(_BEHAVIOR, body)
        behaviors.set_default(endpoint_id, behavior)
    return behavior.model_dump(mode="json")


@router.post("/endpoints/{endpoint_id}/behaviors")
async def queue_behaviors(endpoint_id: str, request: Request) -> dict:
    body = await json_body(request)
    with get_store(request).lock:
        _require_queue_endpoint(request, endpoint_id)
        behaviors = _scripted(request)
        queued = _parse(_BEHAVIOR_LIST, body)
        behaviors.queue(endpoint_id, queued)
    return {"queued": len(queued)}


@router.post("/jobs/{job_id}/retry-behavior")
async def set_retry_behavior(job_id: str, request: Request) -> dict:
    behavior = _parse(_BEHAVIOR, await json_body(request))
    try:
        get_scheduler(request).set_retry_behavior(job_id, behavior)
    except (JobUnknown, JobGone):
        raise ProblemError(404, "Not Found", "Job not found.") from None
    return behavior.model_dump(mode="json")


@router.get("/endpoints/{endpoint_id}/jobs")
async def list_jobs(endpoint_id: str, request: Request) -> dict:
    _require_endpoint(request, endpoint_id)
    return {"jobs": get_scheduler(request).snapshot(endpoint_id)}


@router.get("/endpoints/{endpoint_id}/workers")
async def list_workers(endpoint_id: str, request: Request) -> dict:
    with get_store(request).lock:
        _require_queue_endpoint(request, endpoint_id)
        return {"workers": get_scheduler(request).workers(endpoint_id)}


@router.get("/clock")
async def get_clock(request: Request) -> dict:
    scheduler: Scheduler = get_scheduler(request)
    return {
        "mode": "manual" if scheduler.is_manual else "real",
        "nowMs": scheduler.now_ms(),
        "pendingRunsync": scheduler.pending_waiters("runsync"),
        "pendingLb": request.app.state.emulator.lb.pending(),
    }


@router.post("/clock/advance")
async def advance_clock(request: Request) -> dict:
    advance = _parse(_ADVANCE, await json_body(request))
    try:
        return {"nowMs": get_scheduler(request).advance(advance.ms)}
    except ClockNotManual:
        raise ProblemError(
            409, "Conflict", "The clock is real; advancing needs EMULATOR_CLOCK=manual."
        ) from None


@router.post("/reset")
async def reset(request: Request) -> Response:
    state = request.app.state.emulator
    # One locked block for store and scheduler (the lock is re-entrant), so no request
    # sees one cleared and the other not.
    with state.store.lock:
        state.store.reset()
        state.scheduler.reset()
        state.lb.reset()
    return no_content(Response())

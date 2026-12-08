"""Control routes for registering and probing load-balanced workers."""

import asyncio
import re
from typing import Annotated

from fastapi import APIRouter, Depends, Request, Response
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictInt,
    StrictStr,
    TypeAdapter,
    ValidationError,
)

from serverless_emulator.bodies import json_body
from serverless_emulator.errors import ProblemError
from serverless_emulator.lb.dispatch import LbPlatform
from serverless_emulator.lb.health import LbTimings, check_health
from serverless_emulator.lb.workers import (
    Health,
    LbWorker,
    default_health_url,
    validate_health_url,
    validate_origin,
)
from serverless_emulator.management.common import get_store, no_content

_WORKER_ID = re.compile(r"[A-Za-z0-9._-]{1,64}")


async def _require_control_config(request: Request) -> None:
    if request.app.state.config.control_token is None:
        raise ProblemError(
            403,
            "Forbidden",
            "Load-balancer control routes require EMULATOR_CONTROL_TOKEN to be set.",
        )


router = APIRouter(prefix="/_emulator/v1", dependencies=[Depends(_require_control_config)])


class _Registration(BaseModel):
    model_config = ConfigDict(extra="forbid")

    url: StrictStr
    healthUrl: StrictStr | None = None
    maxConcurrency: Annotated[StrictInt, Field(gt=0)] | None = None


_REGISTRATION = TypeAdapter(_Registration)


def _parse(body: object) -> _Registration:
    try:
        return _REGISTRATION.validate_python(body)
    except ValidationError as exc:
        errors = [
            f"{'.'.join(str(part) for part in err['loc']) or '$'}: {err['msg']}"
            for err in exc.errors()
        ]
        raise ProblemError(
            422, "Unprocessable Entity", "Request failed schema validation.", errors=errors
        ) from None


def _platform(request: Request) -> LbPlatform:
    return request.app.state.emulator.lb


def _timings(request: Request) -> LbTimings:
    return request.app.state.emulator.lb_timings


def _require_lb_endpoint(request: Request, endpoint_id: str) -> None:
    store = get_store(request)
    with store.lock:
        record = store.endpoints.get(endpoint_id)
        if record is None:
            raise ProblemError(404, "Not Found", "Endpoint not found.")
        if record["type"] != "LOAD_BALANCER":
            raise ProblemError(
                409, "Conflict", "Worker routes apply to load-balanced endpoints only."
            )


def _validate_worker_id(worker_id: str) -> None:
    if _WORKER_ID.fullmatch(worker_id) is None:
        raise ProblemError(
            422,
            "Unprocessable Entity",
            "workerId must match ^[A-Za-z0-9._-]{1,64}$.",
        )


def _worker_body(worker: LbWorker) -> dict[str, object]:
    return {
        "workerId": worker.worker_id,
        "url": worker.url,
        "healthUrl": worker.health_url,
        "health": worker.health,
        "inFlight": worker.in_flight,
        "maxConcurrency": worker.max_concurrency,
    }


def _probe(platform: LbPlatform, worker: LbWorker, timeout_s: float) -> Health:
    with platform.client_factory() as client:
        return check_health(client, worker, timeout_s)


async def _check_worker(request: Request, endpoint_id: str, worker: LbWorker) -> LbWorker:
    platform = _platform(request)
    health = await asyncio.to_thread(_probe, platform, worker, _timings(request).health_timeout_s)
    platform.apply_health(endpoint_id, worker.worker_id, worker.generation, health)
    current = platform.get(endpoint_id, worker.worker_id)
    if current is None:
        raise ProblemError(404, "Not Found", "Worker not found.")
    return current


@router.put("/endpoints/{endpoint_id}/lb/workers/{worker_id}")
async def register_worker(endpoint_id: str, worker_id: str, request: Request) -> dict[str, object]:
    body = await json_body(request)
    _require_lb_endpoint(request, endpoint_id)
    _validate_worker_id(worker_id)
    registration = _parse(body)
    url = validate_origin(registration.url)
    health_url = (
        default_health_url(url)
        if registration.healthUrl is None
        else validate_health_url(registration.healthUrl)
    )
    platform = _platform(request)
    worker = platform.register(endpoint_id, worker_id, url, health_url, registration.maxConcurrency)
    current = await _check_worker(request, endpoint_id, worker)
    return _worker_body(current)


@router.delete("/endpoints/{endpoint_id}/lb/workers/{worker_id}")
async def remove_worker(endpoint_id: str, worker_id: str, request: Request) -> Response:
    _require_lb_endpoint(request, endpoint_id)
    _validate_worker_id(worker_id)
    if not _platform(request).remove(endpoint_id, worker_id):
        raise ProblemError(404, "Not Found", "Worker not found.")
    return no_content(Response())


@router.post("/endpoints/{endpoint_id}/lb/workers/{worker_id}/check")
async def check_worker(endpoint_id: str, worker_id: str, request: Request) -> dict[str, object]:
    _require_lb_endpoint(request, endpoint_id)
    _validate_worker_id(worker_id)
    platform = _platform(request)
    worker = platform.get(endpoint_id, worker_id)
    if worker is None:
        raise ProblemError(404, "Not Found", "Worker not found.")
    current = await _check_worker(request, endpoint_id, worker)
    return _worker_body(current)


@router.get("/endpoints/{endpoint_id}/lb/workers")
async def list_workers(endpoint_id: str, request: Request) -> dict[str, object]:
    _require_lb_endpoint(request, endpoint_id)
    return {"workers": [_worker_body(worker) for worker in _platform(request).list(endpoint_id)]}

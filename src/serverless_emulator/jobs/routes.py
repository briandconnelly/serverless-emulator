"""The job API on `/v2/{endpoint_id}/...`: a thin layer over the scheduler.

Shapes and rules follow docs/design.md, "Probed rules"; rules the probe did not settle are
marked assumed. Every job response is `application/json` and every error a `ProblemError`.
"""

import asyncio
from collections.abc import Callable, Coroutine, Generator
from contextlib import contextmanager
from typing import Any

from fastapi import APIRouter, Request, Response

from serverless_emulator.bodies import parse_json_object
from serverless_emulator.errors import ProblemError
from serverless_emulator.jobs.scheduler import (
    EmulatorShuttingDown,
    EndpointGone,
    EndpointPaused,
    JobGone,
    JobUnknown,
    NotRetryable,
)
from serverless_emulator.kinds import KINDS
from serverless_emulator.management.common import add_warning, gate, get_scheduler, get_store
from serverless_emulator.registry import check_feature

MIB = 1024 * 1024
# Documented limits; only an 11 MB /run body is probed (fixture `run_oversized`).
BODY_LIMITS = {"run": 10 * MIB, "runsync": 20 * MIB}
DEFAULT_WAIT_MS = 90_000
WAIT_RANGE_MS = (1_000, 570_000)  # assumed: the documented range, enforced with a 400
POLICY_RANGES_MS = {"executionTimeout": (5_000, 604_800_000), "ttl": (10_000, 604_800_000)}
KNOWN_FIELDS = frozenset({"input", "policy", "webhook", "s3Config"})
# Top-level job fields the emulator does not implement, with their registry rows. A
# top-level `lowPriority` is an unknown key; only `policy.lowPriority` is gated.
GATED_FIELDS = {"webhook": "jobs.field.webhook", "s3Config": "jobs.field.s3Config"}
SHUTTING_DOWN_DETAIL = "The emulator is shutting down."
# Logged for a /runsync whose client left; the client never receives it.
CLIENT_CLOSED_REQUEST = 499

router = APIRouter()


def _endpoint_not_found() -> ProblemError:
    return ProblemError(404, "Not Found", "endpoint not found")


def _paused() -> ProblemError:
    # Probed: 409 with `code` (fixture `health_shape`, "run on a paused endpoint").
    return ProblemError(
        409, "Conflict", "The endpoint is paused: its workers.max is 0.", code="ENDPOINT_PAUSED"
    )


def _bad_request(detail: str) -> ProblemError:
    return ProblemError(400, "Bad Request", detail)


def _endpoint_workers_max(request: Request, endpoint_id: str, operation: str) -> int:
    """404 for an unknown endpoint (assumed), reject an operation its kind lacks; else
    return the endpoint's `workers.max`."""
    store = get_store(request)
    with store.lock:
        record = store.endpoints.get(endpoint_id)
        if record is None:
            raise _endpoint_not_found()
        endpoint_type, workers_max = record["type"], record["workers"]["max"]
    if operation not in KINDS[endpoint_type].job_operations:
        if endpoint_type == "LOAD_BALANCER":
            # Probed for /run, /runsync and OpenAI; assumed for the other QB routes.
            raise _bad_request("not allowed for QB API")
        raise ProblemError(
            501,
            "Not Implemented",
            f"The emulator does not support the /{operation} operation on {endpoint_type} "
            "endpoints yet. See the compatibility matrix in the README.",
            code="emulator_unsupported",
        )
    return workers_max


@contextmanager
def _commit_errors() -> Generator[None]:
    """Map the scheduler's commit-time checks onto problems."""
    try:
        yield
    except EndpointGone:
        raise _endpoint_not_found() from None
    except EndpointPaused:
        raise _paused() from None
    except EmulatorShuttingDown:
        raise ProblemError(503, "Service Unavailable", SHUTTING_DOWN_DETAIL) from None


@contextmanager
def _job_errors() -> Generator[None]:
    try:
        yield
    except JobUnknown:
        # Probed for an id never issued (fixture `missing_job_status`).
        raise _bad_request("unknown job id") from None
    except JobGone:
        raise ProblemError(404, "Not Found", "job not found") from None
    except NotRetryable:
        raise _bad_request("Only FAILED or TIMED_OUT jobs can be retried.") from None


async def _read_body(request: Request, limit: int) -> bytes:
    """The raw body, read only up to `limit` bytes; a larger body is a 400."""
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > limit:
            raise _bad_request(f"Request body is larger than {limit // MIB} MiB.")
        chunks.append(chunk)
    return b"".join(chunks)


def _validate_policy(policy: object) -> None:
    # Assumed: the probe never sent an invalid policy.
    if not isinstance(policy, dict):
        raise _bad_request("policy must be an object.")
    for key, (low, high) in POLICY_RANGES_MS.items():
        if key in policy:
            value = policy[key]
            # Exact ints only: bool is an int subclass, and 5000.0 is not an integer.
            if type(value) is not int or not low <= value <= high:
                raise _bad_request(f"policy.{key} must be an integer from {low} to {high}.")


def _wait_ms(request: Request) -> int:
    raw = request.query_params.get("wait")
    if raw is None:
        return DEFAULT_WAIT_MS
    low, high = WAIT_RANGE_MS
    # The length cap keeps int() away from absurdly long digit strings (it raises past 4300).
    if not (raw.isascii() and raw.isdigit() and len(raw) <= 6) or not low <= int(raw) <= high:
        raise _bad_request(f"wait must be an integer number of ms from {low} to {high}.")
    return int(raw)


async def _submission(request: Request, response: Response, endpoint_id: str, op: str) -> dict:
    """Run the checks before commit, in the documented order (after auth)."""
    if _endpoint_workers_max(request, endpoint_id, op) == 0:
        raise _paused()  # probed: before any validation, even of the body's size
    body = parse_json_object(await _read_body(request, BODY_LIMITS[op]))
    for field, feature_id in GATED_FIELDS.items():
        if field in body:
            gate(request, response, feature_id)
    policy = body.get("policy")
    if isinstance(policy, dict) and "lowPriority" in policy:
        gate(request, response, "jobs.field.lowPriority")
    unknown = sorted(body.keys() - KNOWN_FIELDS)
    if unknown:
        # Assumed: unknown keys are accepted and recorded with the job.
        add_warning(
            response,
            f"The emulator does not recognize the job fields {', '.join(unknown)}; "
            "they are recorded and ignored.",
        )
    if "policy" in body:
        _validate_policy(policy)
    return body


@router.post("/v2/{endpoint_id}/run")
async def run(endpoint_id: str, request: Request, response: Response) -> dict:
    body = await _submission(request, response, endpoint_id, "run")
    with _commit_errors():
        return get_scheduler(request).submit(endpoint_id, body, sync=False)


async def _disconnected(request: Request) -> None:
    """Return when the client goes away; the body has already been read."""
    while (await request.receive())["type"] != "http.disconnect":
        pass


@router.post("/v2/{endpoint_id}/runsync", response_model=None)
async def runsync(endpoint_id: str, request: Request, response: Response) -> dict | Response:
    body = await _submission(request, response, endpoint_id, "runsync")
    wait_ms = _wait_ms(request)
    loop = asyncio.get_running_loop()
    with _commit_errors():
        future = get_scheduler(request).submit_and_wait(endpoint_id, body, wait_ms, loop)
    watcher = asyncio.ensure_future(_disconnected(request))
    try:
        done, _ = await asyncio.wait({future, watcher}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        watcher.cancel()
        # Cancelling the future removes its waiter; the job keeps running.
        future.cancel()
    if future not in done:
        return Response(status_code=CLIENT_CLOSED_REQUEST)
    with _commit_errors():
        result = future.result()
    if result is None:
        raise ProblemError(404, "Not Found", "The job was removed while waiting.")
    return result


@router.get("/v2/{endpoint_id}/stream/{job_id}", response_model=None)
async def stream(endpoint_id: str, job_id: str, request: Request) -> dict | Response:
    """The chunks no reader has received yet, with the job's status; waits up to 10 s for
    one when there are none (docs/design.md, "`/stream` and the OpenAI route")."""
    _endpoint_workers_max(request, endpoint_id, "stream")
    loop = asyncio.get_running_loop()
    with _job_errors(), _commit_errors():
        future = get_scheduler(request).read_stream(endpoint_id, job_id, loop)
    watcher = asyncio.ensure_future(_disconnected(request))
    try:
        done, _ = await asyncio.wait({future, watcher}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        watcher.cancel()
        # Cancelling the future removes its waiter; a claim it missed goes back unread.
        future.cancel()
    if future not in done:
        return Response(status_code=CLIENT_CLOSED_REQUEST)
    with _commit_errors():
        result = future.result()
    if result is None:
        raise ProblemError(404, "Not Found", "job not found")
    return result


@router.get("/v2/{endpoint_id}/status/{job_id}")
async def status(endpoint_id: str, job_id: str, request: Request) -> dict:
    _endpoint_workers_max(request, endpoint_id, "status")
    with _job_errors():
        return get_scheduler(request).status(endpoint_id, job_id)


@router.post("/v2/{endpoint_id}/cancel/{job_id}")
async def cancel(endpoint_id: str, job_id: str, request: Request) -> dict:
    _endpoint_workers_max(request, endpoint_id, "cancel")
    with _job_errors():
        return get_scheduler(request).cancel(endpoint_id, job_id)


@router.post("/v2/{endpoint_id}/retry/{job_id}")
async def retry(endpoint_id: str, job_id: str, request: Request) -> dict:
    _endpoint_workers_max(request, endpoint_id, "retry")
    with _job_errors():
        return get_scheduler(request).retry(endpoint_id, job_id)


@router.post("/v2/{endpoint_id}/purge-queue")
async def purge_queue(endpoint_id: str, request: Request) -> dict:
    _endpoint_workers_max(request, endpoint_id, "purge-queue")
    return {"removed": get_scheduler(request).purge(endpoint_id), "status": "completed"}


@router.get("/v2/{endpoint_id}/health")
async def health(endpoint_id: str, request: Request) -> dict:
    _endpoint_workers_max(request, endpoint_id, "health")
    return get_scheduler(request).health(endpoint_id)


def _blocking_stub(
    feature_id: str, operation: str
) -> Callable[[str, Request], Coroutine[Any, Any, None]]:
    async def stub(endpoint_id: str, request: Request) -> None:
        _endpoint_workers_max(request, endpoint_id, operation)
        # Strict regardless of config: the operation cannot run at all.
        check_feature(feature_id, strict=True)
        raise RuntimeError(f"{feature_id} is supported but has no route")

    return stub


for _path, _feature_id in (("status-sync/{job_id}", "jobs.status-sync"),):
    router.add_api_route(
        f"/v2/{{endpoint_id}}/{_path}",
        _blocking_stub(_feature_id, "status-sync"),
        methods=["GET"],
    )

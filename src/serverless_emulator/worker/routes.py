"""The worker routes on `/_worker/v1/{endpoint_id}/...`: the side of the `runpod` SDK's
worker protocol the platform serves, so the developer's own worker can run jobs.

The protocol follows the pinned SDK's worker code (docs/plans, plan 5, "The protocol, as
the pinned SDK speaks it"); every status and limit below is assumed there (decision 9).
The routes live on the API port behind the job API's key, since workers may run in other
containers or on other machines.
"""

import asyncio
from typing import Any

from fastapi import APIRouter, Request, Response
from starlette.requests import ClientDisconnect

from serverless_emulator.bodies import parse_json
from serverless_emulator.errors import ProblemError
from serverless_emulator.management.common import get_scheduler, get_store

MIB = 1024 * 1024
# Each take or stop poll holds at most this long, in wall-clock time, then answers 204;
# below the SDK's 90 s fetcher timeout (`rp_scale.py`). A module global so tests can
# shorten it.
POLL_WAIT_S = 20.0
# Above the SDK's advisory 20 MB return limit (`rp_tips.py`).
RESULT_BODY_LIMIT = 32 * MIB
CLIENT_CLOSED_REQUEST = 499

router = APIRouter(prefix="/_worker/v1/{endpoint_id}")


def _no_content() -> Response:
    return Response(status_code=204)


async def _disconnected(request: Request) -> None:
    """Return when the client goes away."""
    while (await request.receive())["type"] != "http.disconnect":
        pass


async def _poll(request: Request, future: asyncio.Future[Any]) -> tuple[Any, bool]:
    """Wait for `future` up to POLL_WAIT_S, or until the client leaves. Returns its
    result (None if it did not answer) and whether the client is gone. The future is
    always cancelled, so the scheduler forgets the poll."""
    watcher = asyncio.ensure_future(_disconnected(request))
    try:
        done, _ = await asyncio.wait(
            {future, watcher}, timeout=POLL_WAIT_S, return_when=asyncio.FIRST_COMPLETED
        )
    finally:
        watcher.cancel()
        future.cancel()
    result = future.result() if future in done else None
    return result, watcher in done


def _batch_size(request: Request) -> int:
    """A positive integer. There is no upper bound: the endpoint's free slots cap a take,
    and the SDK asks for its whole free concurrency, reading a 400 as "no job" and asking
    again at once."""
    raw = request.query_params.get("batch_size", "")
    # The length cap keeps int() away from absurdly long digit strings.
    if not (raw.isascii() and raw.isdigit() and len(raw) <= 6) or int(raw) < 1:
        raise ProblemError(400, "Bad Request", "batch_size must be a positive integer.")
    return int(raw)


def _is_load_balancer(request: Request, endpoint_id: str) -> bool:
    record = get_store(request).endpoints.get(endpoint_id)
    return record is not None and record["type"] == "LOAD_BALANCER"


async def _take(request: Request, endpoint_id: str, worker_id: str, size: int) -> list | None:
    # Local contract: QB worker polls on an LB endpoint behave as on an unknown endpoint.
    if _is_load_balancer(request, endpoint_id):
        return None
    scheduler = get_scheduler(request)
    future = scheduler.take(endpoint_id, worker_id, size, asyncio.get_running_loop())
    jobs, gone = await _poll(request, future)
    if not jobs:
        return None
    if gone:
        # Undelivered: the jobs go back to the front of the queue (decision 8).
        scheduler.return_take(endpoint_id, worker_id, [job["id"] for job in jobs])
        return None
    return jobs


@router.get("/job-take/{worker_id}", response_model=None)
async def job_take(endpoint_id: str, worker_id: str, request: Request) -> dict | Response:
    """One job, `{"id", "input"}`, or 204 after the poll wait. `job_in_progress` is
    ignored."""
    jobs = await _take(request, endpoint_id, worker_id, 1)
    return _no_content() if jobs is None else jobs[0]


@router.get("/job-take-batch/{worker_id}", response_model=None)
async def job_take_batch(endpoint_id: str, worker_id: str, request: Request) -> list | Response:
    """Up to `batch_size` jobs, as a list, or 204 after the poll wait."""
    jobs = await _take(request, endpoint_id, worker_id, _batch_size(request))
    return _no_content() if jobs is None else jobs


@router.get("/job-stop/{worker_id}", response_model=None)
async def job_stop(endpoint_id: str, worker_id: str, request: Request) -> dict | Response:
    """`{"jobsToStop": [ids]}` for the worker's attempts that were cancelled or timed
    out, or 204 after the poll wait."""
    if _is_load_balancer(request, endpoint_id):
        return _no_content()
    scheduler = get_scheduler(request)
    future = scheduler.poll_stop(endpoint_id, worker_id, asyncio.get_running_loop())
    ids, gone = await _poll(request, future)
    if not ids:
        return _no_content()
    if gone:
        scheduler.return_stops(endpoint_id, worker_id, ids)
        return _no_content()
    return {"jobsToStop": ids}


async def _result_body(
    request: Request, endpoint_id: str, worker_id: str, job_id: str
) -> object | None:
    """The posted body as JSON, whatever its content type; None if it is not JSON. A
    body over RESULT_BODY_LIMIT fails the attempt and answers 413."""
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > RESULT_BODY_LIMIT:
            detail = f"The worker's result is larger than {RESULT_BODY_LIMIT // MIB} MiB."
            get_scheduler(request).post_result(
                endpoint_id, worker_id, job_id, {"error": f"serverless-emulator: {detail}"}
            )
            raise ProblemError(413, "Content Too Large", detail)
        chunks.append(chunk)
    try:
        return parse_json(b"".join(chunks))
    except ProblemError:
        return None


def _ok() -> Response:
    # Answered whenever authenticated, also for unknown jobs and stale attempts: the SDK
    # logs and drops errors anyway (`rp_http.py`).
    return Response(status_code=200)


@router.post("/job-stream/{worker_id}/{job_id}")
async def job_stream(endpoint_id: str, worker_id: str, job_id: str, request: Request) -> Response:
    """One yielded chunk, `{"output": chunk}`."""
    try:
        body = await _result_body(request, endpoint_id, worker_id, job_id)
    except ClientDisconnect:
        # An abandoned upload changes nothing; the SDK retries on connection errors.
        return Response(status_code=CLIENT_CLOSED_REQUEST)
    if isinstance(body, dict) and "output" in body:
        get_scheduler(request).post_chunk(endpoint_id, worker_id, job_id, body["output"])
    return _ok()


@router.post("/job-done/{worker_id}/{job_id}")
async def job_done(endpoint_id: str, worker_id: str, job_id: str, request: Request) -> Response:
    """The attempt's result; `isStream` is ignored."""
    try:
        body = await _result_body(request, endpoint_id, worker_id, job_id)
    except ClientDisconnect:
        return Response(status_code=CLIENT_CLOSED_REQUEST)
    get_scheduler(request).post_result(endpoint_id, worker_id, job_id, body)
    return _ok()

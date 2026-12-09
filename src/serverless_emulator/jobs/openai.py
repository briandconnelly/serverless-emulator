"""The OpenAI-compatible route on `/v2/{endpoint_id}/openai/v1/...`: a job submission plus
a relay of what the job yields (docs/design.md, "`/stream` and the OpenAI route").

Each call submits one job with input `{"openai_route": "/v1/<route>", "openai_input":
<body as sent>}`. A non-streaming call answers the job's first chunk when the job
completed and that chunk is an object, else a 502 page. A streaming call relays string
chunks verbatim as server-sent events and turns anything else into one error event.
"""

import asyncio
import json
from collections.abc import AsyncIterator

from fastapi import APIRouter, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse

from serverless_emulator.bodies import parse_json_object
from serverless_emulator.jobs.model import TERMINAL, JobStatus
from serverless_emulator.jobs.routes import (
    BODY_LIMITS,
    CLIENT_CLOSED_REQUEST,
    _blocking_stub,
    _commit_errors,
    _disconnected,
    _endpoint_workers_max,
    _paused,
    _read_body,
)
from serverless_emulator.jobs.scheduler import EmulatorShuttingDown, JobGone, JobUnknown
from serverless_emulator.management.common import get_scheduler

# Assumed: the live page's text is not recorded; only its status and type are probed.
BAD_GATEWAY_PAGE = "<html><body><h1>502 Bad Gateway</h1></body></html>\n"
# Assumed: the live event's message and type were masked; only its shape is probed.
NON_STRING_CHUNK_EVENT = (
    "data: "
    + json.dumps(
        {
            "error": {
                "message": "The worker yielded a chunk that is not a string.",
                "type": "invalid_stream_chunk",
            }
        }
    )
    + "\n\n"
)

router = APIRouter()


def _bad_gateway() -> HTMLResponse:
    return HTMLResponse(BAD_GATEWAY_PAGE, status_code=502)


async def _submit(request: Request, endpoint_id: str, route: str, *, has_body: bool) -> tuple:
    """Check the endpoint, read the body and submit the job; returns (job id, input)."""
    if _endpoint_workers_max(request, endpoint_id, "openai") == 0:
        raise _paused()  # probed: before any job is created
    openai_input = (
        parse_json_object(await _read_body(request, BODY_LIMITS["run"])) if has_body else {}
    )
    body = {"input": {"openai_route": route, "openai_input": openai_input}}
    with _commit_errors():
        answer = get_scheduler(request).submit(endpoint_id, body, sync=False)
    return answer["id"], openai_input


async def _watch(request: Request, endpoint_id: str, job_id: str, position: int) -> dict | None:
    """The chunks yielded past `position` once there are any or the job ended; None if
    the job is gone or the emulator is shutting down."""
    scheduler = get_scheduler(request)
    try:
        future = scheduler.watch_chunks(endpoint_id, job_id, position, asyncio.get_running_loop())
    except (JobGone, JobUnknown, EmulatorShuttingDown):
        return None
    try:
        return await future
    except EmulatorShuttingDown:
        return None
    finally:
        future.cancel()  # a cancelled relay drops its waiter; the job keeps running


async def _first_chunk(request: Request, endpoint_id: str, job_id: str) -> Response:
    """Wait for the job to end, then answer its first chunk if it completed with one."""
    first: object = None
    position = 0
    while True:
        result = await _watch(request, endpoint_id, job_id, position)
        if result is None:
            return _bad_gateway()
        if position == 0 and result["chunks"]:
            first = result["chunks"][0]
        position += len(result["chunks"])
        if JobStatus(result["status"]) in TERMINAL:
            break
    if result["status"] == "COMPLETED" and isinstance(first, dict):
        return JSONResponse(first)
    return _bad_gateway()


async def _events(request: Request, endpoint_id: str, job_id: str) -> AsyncIterator[str]:
    position = 0
    while True:
        result = await _watch(request, endpoint_id, job_id, position)
        if result is None:
            return
        for chunk in result["chunks"]:
            if not isinstance(chunk, str):
                yield NON_STRING_CHUNK_EVENT
                return
            yield chunk
        position += len(result["chunks"])
        if JobStatus(result["status"]) in TERMINAL:
            return


async def _relay(request: Request, endpoint_id: str, route: str, *, has_body: bool) -> Response:
    job_id, openai_input = await _submit(request, endpoint_id, route, has_body=has_body)
    if openai_input.get("stream") is True:
        return StreamingResponse(
            _events(request, endpoint_id, job_id), media_type="text/event-stream"
        )
    relay = asyncio.ensure_future(_first_chunk(request, endpoint_id, job_id))
    watcher = asyncio.ensure_future(_disconnected(request))
    try:
        done, _ = await asyncio.wait({relay, watcher}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        watcher.cancel()
        relay.cancel()  # a client that left never cancels the job
    if relay not in done:
        return Response(status_code=CLIENT_CLOSED_REQUEST)
    return relay.result()


@router.post("/v2/{endpoint_id}/openai/v1/chat/completions", response_model=None)
async def chat_completions(endpoint_id: str, request: Request) -> Response:
    return await _relay(request, endpoint_id, "/v1/chat/completions", has_body=True)


@router.post("/v2/{endpoint_id}/openai/v1/completions", response_model=None)
async def completions(endpoint_id: str, request: Request) -> Response:
    return await _relay(request, endpoint_id, "/v1/completions", has_body=True)


@router.get("/v2/{endpoint_id}/openai/v1/models", response_model=None)
async def models(endpoint_id: str, request: Request) -> Response:
    return await _relay(request, endpoint_id, "/v1/models", has_body=False)


# Every other path under the route, after the three above.
router.add_api_route(
    "/v2/{endpoint_id}/openai/{path:path}",
    _blocking_stub("jobs.openai.other", "openai"),
    methods=["GET", "POST", "PUT", "PATCH", "DELETE"],
    include_in_schema=False,
)

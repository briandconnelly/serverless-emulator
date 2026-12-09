"""Raw ASGI ingress for load-balanced endpoint HTTP requests."""

from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING, Literal
from urllib.parse import parse_qsl

from starlette.responses import Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from serverless_emulator.auth import job_key_ok
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.errors import problem_response
from serverless_emulator.kinds import LB_PREFIX
from serverless_emulator.lb import dispatch
from serverless_emulator.lb.affinity import WORKER_ID_HEADER, parse_affinity
from serverless_emulator.lb.behaviors import LbBehavior
from serverless_emulator.lb.dispatch import Ending, LbPlatform, Lease
from serverless_emulator.lb.log import RequestEntry, RequestOutcome, auth_scheme, ending_outcome
from serverless_emulator.lb.relay import raw_path, render_ending, worker_path

if TYPE_CHECKING:
    from serverless_emulator.app import EmulatorState


def _scripted_response(behavior: LbBehavior) -> Response:
    body = behavior.body
    content_type: str | None = None
    # 204, 205 and 304 responses cannot carry a body (RFC 9110).
    if body is None or behavior.status in (204, 205, 304):
        content = b""
    elif isinstance(body, str):
        content = body.encode()
        content_type = "text/plain; charset=utf-8"
    else:
        content = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode()
        content_type = "application/json"
    response = Response(content, status_code=behavior.status, headers=behavior.headers)
    if content_type is not None and "content-type" not in response.headers:
        response.headers["content-type"] = content_type
    response.headers[WORKER_ID_HEADER] = behavior.workerId
    return response


def _endpoint_id(scope: Scope) -> str:
    path = raw_path(scope)
    prefix = LB_PREFIX.encode() + b"/"
    if not path.startswith(prefix):
        return ""
    remainder = path[len(prefix) :]
    return remainder.split(b"/", 1)[0].split(b"?", 1)[0].decode("latin-1")


async def _read_body(receive: Receive) -> bytes | None:
    chunks: list[bytes] = []
    while True:
        message = await receive()
        if message["type"] == "http.disconnect":
            return None
        if message["type"] != "http.request":
            continue
        chunks.append(message.get("body", b""))
        if not message.get("more_body", False):
            return b"".join(chunks)


async def _watch_disconnect(receive: Receive) -> Message:
    return await receive()


class _ResponseRecorder:
    def __init__(self, send: Send) -> None:
        self._send = send
        self.status: int | None = None
        self.response_length = 0

    async def __call__(self, message: Message) -> None:
        if message["type"] == "http.response.start" and self.status is None:
            self.status = message["status"]
        elif message["type"] == "http.response.body":
            self.response_length += len(message.get("body", b""))
        await self._send(message)


async def _stop_task[T](task: asyncio.Task[T]) -> None:
    """Cancel and await an inner task without hiding cancellation of the awaiting task."""
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        current = asyncio.current_task()
        if current is not None and current.cancelling():
            raise


async def _read_body_unless_ended(
    receive: Receive, platform: LbPlatform, endpoint_id: str
) -> bytes | Ending | None:
    """Buffer the request body, or None if the client left first.

    The upload is tracked for lifecycle cancellation while it is read, so an unfinished
    body cannot outlive endpoint deletion, reset or shutdown: those return their ending.
    """
    loop = asyncio.get_running_loop()
    ended: asyncio.Future[Ending] = loop.create_future()

    def resolve(ending: Ending) -> None:
        if not ended.done():
            ended.set_result(ending)

    def end(ending: Ending) -> None:
        # Called under the platform lock, possibly on another thread: only schedule.
        try:
            loop.call_soon_threadsafe(resolve, ending)
        except RuntimeError:
            pass  # the serving loop closed; its own teardown cancels the request

    tracked = platform.track(endpoint_id, end)
    if isinstance(tracked, Ending):
        return tracked
    reader = asyncio.create_task(_read_body(receive))
    try:
        await asyncio.wait({reader, ended}, return_when=asyncio.FIRST_COMPLETED)
        if ended.done():
            return ended.result()
        return reader.result()
    finally:
        platform.untrack(tracked)
        await _stop_task(reader)


def create_lb_ingress(config: EmulatorConfig, state: EmulatorState) -> ASGIApp:
    """Build the mounted LB app, with platform checks ahead of behavior selection."""

    async def app(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "websocket":
            await receive()  # websocket.connect; close before accepting to produce HTTP 403
            await send({"type": "websocket.close", "code": 1008})
            return
        if scope["type"] != "http":
            return

        at = state.scheduler.now_ms()
        endpoint_id = _endpoint_id(scope)
        authorization = next(
            (
                value.decode("latin-1")
                for key, value in scope["headers"]
                if key.lower() == b"authorization"
            ),
            None,
        )
        path = worker_path(scope, endpoint_id).decode("latin-1")
        query_names = [
            name
            for name, _ in parse_qsl(
                scope["query_string"].decode("latin-1"), keep_blank_values=True
            )
        ]
        header_names = [key.decode("latin-1").lower() for key, _ in scope["headers"]]
        # Assumed: only the first header counts. It is still forwarded to the worker.
        affinity = parse_affinity(
            next(
                (
                    value.decode("latin-1")
                    for key, value in scope["headers"]
                    if key.lower() == WORKER_ID_HEADER.encode()
                ),
                None,
            )
        )
        recorder = _ResponseRecorder(send)
        body = b""
        request_outcome: RequestOutcome = "client_disconnect"
        behavior: Literal["scripted", "external"] | None = None
        worker_id: str | None = None
        with state.store.lock:
            record = state.store.endpoints.get(endpoint_id)
            endpoint_type = record["type"] if record is not None else None
            paused = record is not None and record["workers"]["max"] == 0
        try:
            if not job_key_ok(authorization or "", config):
                request_outcome = "rejected"
                response = problem_response(401, "Unauthorized", "Missing or malformed API key.")
                await response(scope, receive, recorder)
                return
            if scope["method"] in ("PATCH", "OPTIONS", "HEAD"):
                request_outcome = "rejected"
                response = problem_response(
                    403, "Forbidden", "This method is not allowed for load-balanced endpoints."
                )
                await response(scope, receive, recorder)
                return
            if record is None:
                # Assumed: live uses a per-endpoint host, so an unknown id is a DNS failure.
                await render_ending(dispatch.ENDPOINT_GONE)(scope, receive, recorder)
                return
            if endpoint_type == "QUEUE":
                request_outcome = "rejected"
                response = problem_response(400, "Bad Request", "not allowed for QB API")
                await response(scope, receive, recorder)
                return
            if paused:
                request_outcome = "rejected"
                await render_ending(dispatch.PAUSED)(scope, receive, recorder)
                return

            read_body = await _read_body_unless_ended(receive, state.lb, endpoint_id)
            if read_body is None:
                return
            if isinstance(read_body, Ending):
                request_outcome = ending_outcome(read_body)
                await render_ending(read_body)(scope, receive, recorder)
                return
            body = read_body
            future = state.lb.acquire(endpoint_id, asyncio.get_running_loop(), affinity)
            watcher = asyncio.create_task(_watch_disconnect(receive))
            try:
                done, _ = await asyncio.wait({future, watcher}, return_when=asyncio.FIRST_COMPLETED)
                if future not in done:  # the client left while waiting
                    return
                dispatch_outcome = future.result()
                if isinstance(dispatch_outcome, Ending):
                    request_outcome = ending_outcome(dispatch_outcome)
                    await render_ending(dispatch_outcome)(scope, receive, recorder)
                elif watcher in done:
                    return  # a lease and a disconnect at once: nobody to answer
                elif dispatch_outcome.behavior is not None:
                    behavior = "scripted"
                    worker_id = dispatch_outcome.behavior.workerId
                    await _scripted_response(dispatch_outcome.behavior)(scope, receive, recorder)
                    request_outcome = "completed"
                else:
                    behavior = "external"
                    assert dispatch_outcome.worker is not None
                    worker_id = dispatch_outcome.worker.worker_id
                    request_outcome = await state.relay.forward(
                        scope,
                        receive,
                        body,
                        dispatch_outcome,
                        watcher,
                        recorder,
                        state.scheduler,
                        state.lb_timings,
                        state.lb,
                    )
            finally:
                # Whatever the exit (served, client gone, this task cancelled): stop waiting for
                # a lease, and release one already granted. Both are idempotent; a lease that
                # resolves after the cancel is released by the dispatcher.
                future.cancel()
                if future.done() and not future.cancelled():
                    dispatch_outcome = future.result()
                    if isinstance(dispatch_outcome, Lease):
                        state.lb.release(dispatch_outcome)
                await _stop_task(watcher)
        finally:
            if record is not None:
                state.lb.log_request(
                    RequestEntry(
                        endpoint_id=endpoint_id,
                        at=at,
                        method=scope["method"],
                        path=path,
                        query_names=query_names,
                        header_names=header_names,
                        auth_scheme=auth_scheme(authorization),
                        body_length=len(body),
                        behavior=behavior,
                        worker_id=worker_id,
                        status=recorder.status,
                        response_length=(
                            recorder.response_length if recorder.status is not None else None
                        ),
                        outcome=request_outcome,
                        duration_ms=state.scheduler.now_ms() - at,
                    )
                )

    return app

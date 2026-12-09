"""Raw ASGI ingress for load-balanced endpoint HTTP requests and WebSocket upgrades."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal
from urllib.parse import parse_qsl

from starlette.responses import Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from serverless_emulator.auth import job_key_ok
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.errors import problem_response
from serverless_emulator.kinds import LB_PREFIX
from serverless_emulator.lb import dispatch
from serverless_emulator.lb.affinity import WORKER_ID_HEADER, Affinity, parse_affinity
from serverless_emulator.lb.behaviors import LbBehavior
from serverless_emulator.lb.dispatch import Ending, LbPlatform, Lease
from serverless_emulator.lb.log import RequestEntry, RequestOutcome, auth_scheme, ending_outcome
from serverless_emulator.lb.relay import raw_path, render_ending, stop_task, worker_path
from serverless_emulator.lb.websocket import deny, relay_websocket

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
        await stop_task(reader)


@dataclass
class _Request:
    """What ingress reads from an HTTP or WebSocket scope before any check runs."""

    at: int
    endpoint_id: str
    authorization: str | None
    path: str
    query_names: list[str]
    header_names: list[str]
    affinity: Affinity | None
    endpoint_type: str | None  # None: no such endpoint
    paused: bool


def _read_request(scope: Scope, state: EmulatorState) -> _Request:
    endpoint_id = _endpoint_id(scope)
    headers = scope["headers"]
    authorization = next(
        (value.decode("latin-1") for key, value in headers if key.lower() == b"authorization"),
        None,
    )
    # Assumed: only the first header counts. It is still forwarded to the worker.
    affinity = parse_affinity(
        next(
            (
                value.decode("latin-1")
                for key, value in headers
                if key.lower() == WORKER_ID_HEADER.encode()
            ),
            None,
        )
    )
    with state.store.lock:
        record = state.store.endpoints.get(endpoint_id)
        endpoint_type = record["type"] if record is not None else None
        paused = record is not None and record["workers"]["max"] == 0
    return _Request(
        at=state.scheduler.now_ms(),
        endpoint_id=endpoint_id,
        authorization=authorization,
        path=worker_path(scope, endpoint_id).decode("latin-1"),
        query_names=[
            name
            for name, _ in parse_qsl(
                scope["query_string"].decode("latin-1"), keep_blank_values=True
            )
        ],
        header_names=[key.decode("latin-1").lower() for key, _ in headers],
        affinity=affinity,
        endpoint_type=endpoint_type,
        paused=paused,
    )


def _rejection(
    scope: Scope, request: _Request, config: EmulatorConfig
) -> tuple[Response, RequestOutcome] | None:
    """The platform checks, in order: auth, method (HTTP only), unknown endpoint, kind,
    paused. Rejections consume no one-shot behavior and reach no worker."""
    if not job_key_ok(request.authorization or "", config):
        return problem_response(401, "Unauthorized", "Missing or malformed API key."), "rejected"
    if scope["type"] == "http" and scope["method"] in ("PATCH", "OPTIONS", "HEAD"):
        response = problem_response(
            403, "Forbidden", "This method is not allowed for load-balanced endpoints."
        )
        return response, "rejected"
    if request.endpoint_type is None:
        # Assumed: live uses a per-endpoint host, so an unknown id is a DNS failure.
        return render_ending(dispatch.ENDPOINT_GONE), ending_outcome(dispatch.ENDPOINT_GONE)
    if request.endpoint_type == "QUEUE":
        return problem_response(400, "Bad Request", "not allowed for QB API"), "rejected"
    if request.paused:
        return render_ending(dispatch.PAUSED), ending_outcome(dispatch.PAUSED)
    return None


def _log(
    state: EmulatorState,
    request: _Request,
    *,
    method: str,
    body_length: int,
    behavior: Literal["scripted", "external"] | None,
    worker_id: str | None,
    status: int | None,
    response_length: int,
    outcome: RequestOutcome,
) -> None:
    if request.endpoint_type is None:
        return
    state.lb.log_request(
        RequestEntry(
            endpoint_id=request.endpoint_id,
            at=request.at,
            method=method,
            path=request.path,
            query_names=request.query_names,
            header_names=request.header_names,
            auth_scheme=auth_scheme(request.authorization),
            body_length=body_length,
            behavior=behavior,
            worker_id=worker_id,
            status=status,
            response_length=response_length if status is not None else None,
            outcome=outcome,
            duration_ms=state.scheduler.now_ms() - request.at,
        )
    )


def _release_delivered(platform: LbPlatform, future: asyncio.Future[Lease | Ending]) -> None:
    """Stop waiting for a lease, and release one already granted. Both are idempotent; a
    lease that resolves after the cancel is released by the dispatcher."""
    future.cancel()
    if future.done() and not future.cancelled():
        outcome = future.result()
        if isinstance(outcome, Lease):
            platform.release(outcome)


def create_lb_ingress(config: EmulatorConfig, state: EmulatorState) -> ASGIApp:
    """Build the mounted LB app, with platform checks ahead of behavior selection."""

    async def websocket(scope: Scope, receive: Receive, send: Send) -> None:
        if (await receive())["type"] != "websocket.connect":
            return  # the client left before the handshake reached the app
        request = _read_request(scope, state)
        status: int | None = None
        length = 0
        request_outcome: RequestOutcome = "client_disconnect"
        behavior: Literal["scripted", "external"] | None = None
        worker_id: str | None = None
        try:
            rejection = _rejection(scope, request, config)
            if rejection is not None:
                response, request_outcome = rejection
                status, length = await deny(scope, send, response)
                return
            future = state.lb.acquire(
                request.endpoint_id, asyncio.get_running_loop(), request.affinity
            )
            # The only `receive()` caller until a relayed session's client pump takes over.
            watcher = asyncio.create_task(_watch_disconnect(receive))
            try:
                done, _ = await asyncio.wait({future, watcher}, return_when=asyncio.FIRST_COMPLETED)
                if future not in done or watcher in done:
                    return  # the client left: nobody to answer
                dispatch_outcome = future.result()
                if isinstance(dispatch_outcome, Ending):
                    status, length = await deny(scope, send, render_ending(dispatch_outcome))
                    request_outcome = ending_outcome(dispatch_outcome)
                elif dispatch_outcome.behavior is not None:
                    # A script refuses the upgrade with its response.
                    behavior = "scripted"
                    worker_id = dispatch_outcome.behavior.workerId
                    response = _scripted_response(dispatch_outcome.behavior)
                    status, length = await deny(scope, send, response)
                    request_outcome = "completed"
                else:
                    behavior = "external"
                    assert dispatch_outcome.worker is not None
                    worker_id = dispatch_outcome.worker.worker_id

                    def accepted() -> None:
                        # Overwritten when the relay returns; kept if it raises after the 101.
                        nonlocal status, request_outcome
                        status, request_outcome = 101, "bad_gateway"

                    # Assumed: the session holds its worker slot (the lease) until it ends.
                    status, length, request_outcome = await relay_websocket(
                        scope,
                        receive,
                        send,
                        dispatch_outcome,
                        watcher,
                        state.lb,
                        state.scheduler,
                        state.lb_timings,
                        accepted,
                    )
            finally:
                _release_delivered(state.lb, future)
                await stop_task(watcher)
        finally:
            _log(
                state,
                request,
                method="GET",
                body_length=0,
                behavior=behavior,
                worker_id=worker_id,
                status=status,
                response_length=length,
                outcome=request_outcome,
            )

    async def http(scope: Scope, receive: Receive, send: Send) -> None:
        request = _read_request(scope, state)
        recorder = _ResponseRecorder(send)
        body = b""
        request_outcome: RequestOutcome = "client_disconnect"
        behavior: Literal["scripted", "external"] | None = None
        worker_id: str | None = None
        try:
            rejection = _rejection(scope, request, config)
            if rejection is not None:
                response, request_outcome = rejection
                await response(scope, receive, recorder)
                return

            read_body = await _read_body_unless_ended(receive, state.lb, request.endpoint_id)
            if read_body is None:
                return
            if isinstance(read_body, Ending):
                request_outcome = ending_outcome(read_body)
                await render_ending(read_body)(scope, receive, recorder)
                return
            body = read_body
            future = state.lb.acquire(
                request.endpoint_id, asyncio.get_running_loop(), request.affinity
            )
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
                # Whatever the exit (served, client gone, this task cancelled).
                _release_delivered(state.lb, future)
                await stop_task(watcher)
        finally:
            _log(
                state,
                request,
                method=scope["method"],
                body_length=len(body),
                behavior=behavior,
                worker_id=worker_id,
                status=recorder.status,
                response_length=recorder.response_length,
                outcome=request_outcome,
            )

    async def app(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "websocket":
            await websocket(scope, receive, send)
        elif scope["type"] == "http":
            await http(scope, receive, send)

    return app

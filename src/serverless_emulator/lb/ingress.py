"""Raw ASGI ingress for load-balanced endpoint HTTP requests."""

from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING

from starlette.responses import Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from serverless_emulator.auth import job_key_ok
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.errors import problem_response
from serverless_emulator.kinds import LB_PREFIX
from serverless_emulator.lb import dispatch
from serverless_emulator.lb.behaviors import LbBehavior
from serverless_emulator.lb.dispatch import Ending, Lease
from serverless_emulator.lb.relay import render_ending

if TYPE_CHECKING:
    from serverless_emulator.app import EmulatorState


def _scripted_response(behavior: LbBehavior) -> Response:
    body = behavior.body
    content_type: str | None = None
    if body is None:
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
    response.headers["x-runpod-worker-id"] = behavior.workerId
    return response


def _endpoint_id(scope: Scope) -> str:
    raw_path = scope.get("raw_path")
    if not isinstance(raw_path, bytes):
        raw_path = scope["path"].encode()
    prefix = LB_PREFIX.encode() + b"/"
    if not raw_path.startswith(prefix):
        return ""
    remainder = raw_path[len(prefix) :]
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


async def _stop_watcher(watcher: asyncio.Task[Message]) -> None:
    watcher.cancel()
    try:
        await watcher
    except asyncio.CancelledError:
        current = asyncio.current_task()
        if current is not None and current.cancelling():
            raise


def create_lb_ingress(config: EmulatorConfig, state: EmulatorState) -> ASGIApp:
    """Build the mounted LB app, with platform checks ahead of behavior selection."""

    async def app(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "websocket":
            await receive()  # websocket.connect; close before accepting to produce HTTP 403
            await send({"type": "websocket.close", "code": 1008})
            return
        if scope["type"] != "http":
            return

        authorization = next(
            (
                value.decode("latin-1")
                for key, value in scope["headers"]
                if key.lower() == b"authorization"
            ),
            "",
        )
        if not job_key_ok(authorization, config):
            response = problem_response(401, "Unauthorized", "Missing or malformed API key.")
            await response(scope, receive, send)
            return
        if scope["method"] in ("PATCH", "OPTIONS", "HEAD"):
            response = problem_response(
                403, "Forbidden", "This method is not allowed for load-balanced endpoints."
            )
            await response(scope, receive, send)
            return

        endpoint_id = _endpoint_id(scope)
        with state.store.lock:
            record = state.store.endpoints.get(endpoint_id)
            endpoint_type = record["type"] if record is not None else None
            paused = record is not None and record["workers"]["max"] == 0
        if record is None:
            # Assumed: live uses a per-endpoint host, so an unknown id is a DNS failure.
            await render_ending(dispatch.ENDPOINT_GONE)(scope, receive, send)
            return
        if endpoint_type == "QUEUE":
            response = problem_response(400, "Bad Request", "not allowed for QB API")
            await response(scope, receive, send)
            return
        if paused:
            await render_ending(dispatch.PAUSED)(scope, receive, send)
            return

        body = await _read_body(receive)
        if body is None:
            return
        future = state.lb.acquire(endpoint_id, asyncio.get_running_loop())
        watcher = asyncio.create_task(_watch_disconnect(receive))
        try:
            done, _ = await asyncio.wait({future, watcher}, return_when=asyncio.FIRST_COMPLETED)
            if future not in done:  # the client left while waiting
                return
            outcome = future.result()
            if isinstance(outcome, Ending):
                await render_ending(outcome)(scope, receive, send)
            elif watcher in done:
                return  # a lease and a disconnect at once: nobody to answer
            elif outcome.behavior is not None:
                await _scripted_response(outcome.behavior)(scope, receive, send)
            else:
                await state.relay.forward(
                    scope,
                    receive,
                    body,
                    outcome,
                    watcher,
                    send,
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
                outcome = future.result()
                if isinstance(outcome, Lease):
                    state.lb.release(outcome)
            await _stop_watcher(watcher)

    return app

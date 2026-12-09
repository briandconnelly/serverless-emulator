"""WebSocket relay from load-balanced ingress to a registered worker."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from starlette.responses import Response
from starlette.types import Message, Receive, Scope, Send
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidStatus, InvalidURI
from websockets.typing import Subprotocol

from serverless_emulator.lb.affinity import WORKER_ID_HEADER
from serverless_emulator.lb.dispatch import (
    PROCESSING_TIMEOUT,
    SHUTDOWN,
    Ending,
    LbPlatform,
    Lease,
)
from serverless_emulator.lb.log import RequestOutcome, ending_outcome
from serverless_emulator.lb.relay import (
    _without_hop_by_hop,
    forwarded_request,
    html_error,
    render_ending,
    stop_task,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from serverless_emulator.jobs.scheduler import Scheduler
    from serverless_emulator.lb.health import LbTimings

# The builder's limits ("Left to the builder"): uvicorn's default `ws_max_size`, applied to
# the upstream leg (uvicorn applies its own to the client leg), and the message bound in
# each direction: the upstream client's frame high-water mark and the client pump's outbox.
WS_MAX_MESSAGE_BYTES = 16 * 1024 * 1024
WS_MAX_QUEUE = 16
_UPSTREAM_CLOSE_TIMEOUT_S = 1.0
# Close codes that cannot be sent in a close frame (RFC 6455 7.4.1); relayed as normal.
_UNSENDABLE_CLOSE_CODES = (1005, 1006)


async def deny(scope: Scope, send: Send, response: Response) -> tuple[int, int]:
    """Refuse an upgrade with `response`; return the status and body length actually sent.

    Without the `websocket.http.response` extension only a bare 403 is possible.
    """
    if "websocket.http.response" in (scope.get("extensions") or {}):
        body = bytes(response.body)
        await send(
            {
                "type": "websocket.http.response.start",
                "status": response.status_code,
                "headers": [(key.lower(), value) for key, value in response.raw_headers],
            }
        )
        await send({"type": "websocket.http.response.body", "body": body})
        return response.status_code, len(body)
    await send({"type": "websocket.close", "code": 1008})
    return 403, 0


def _upstream_request(
    scope: Scope, worker_url: str, endpoint_id: str
) -> tuple[str, list[tuple[str, str]]]:
    """The worker URI (origin with a WebSocket scheme, raw path and query) and the headers
    to forward. Every client `sec-websocket-*` header is dropped: the upstream client
    writes its own."""
    scheme, _, rest = worker_url.partition("://")
    # Assumed: the HTTP scheme the upgrade arrived on, as the HTTP relay sends.
    proto = "https" if scope["scheme"] == "wss" else "http"
    target, pairs = forwarded_request(
        scope, endpoint_id, proto, drop=lambda name: name.startswith(b"sec-websocket-")
    )
    uri = f"{'wss' if scheme == 'https' else 'ws'}://{rest}{target.decode('latin-1')}"
    return uri, [(key.decode("latin-1"), value.decode("latin-1")) for key, value in pairs]


async def _open_upstream(scope: Scope, worker_url: str, endpoint_id: str) -> ClientConnection:
    uri, headers = _upstream_request(scope, worker_url, endpoint_id)
    # The handshake parser skips empty list items (`a, b,`) but uvicorn's scope keeps
    # them, and the upstream client rejects an empty subprotocol.
    subprotocols = [Subprotocol(name) for name in scope.get("subprotocols", []) if name]
    opening = connect(
        uri,
        additional_headers=headers,
        subprotocols=subprotocols or None,
        proxy=None,
        open_timeout=None,
        # Assumed: no upstream keepalive; uvicorn still pings the client.
        ping_interval=None,
        close_timeout=_UPSTREAM_CLOSE_TIMEOUT_S,
        max_size=WS_MAX_MESSAGE_BYTES,
        max_queue=WS_MAX_QUEUE,
        user_agent_header=None,
    )
    # Surface a redirect as `InvalidStatus` (relayed to the client) instead of following it.
    opening.process_redirect = lambda exc: exc
    return await opening


def _refusal_response(exc: InvalidStatus, worker_id: str) -> Response:
    """The worker's own handshake refusal, relayed with its status, body and headers."""
    refused = exc.response
    response = Response(bytes(refused.body), status_code=refused.status_code)
    pairs = [
        (key.encode("latin-1"), value.encode("latin-1"))
        for key, value in refused.headers.raw_items()
    ]
    response.raw_headers = [
        *_without_hop_by_hop(pairs),
        (WORKER_ID_HEADER.encode(), worker_id.encode()),
    ]
    return response


async def _finish_handshake(handshake: asyncio.Task[ClientConnection]) -> None:
    """Stop the upstream handshake and close any connection it opened (idempotent)."""
    handshake.cancel()  # a no-op once it is done
    await asyncio.wait({handshake})  # never raises the handshake's own exception
    if not handshake.cancelled() and handshake.exception() is None:
        await _close_upstream(handshake.result())


async def _close_upstream(upstream: ClientConnection, code: int = 1000, reason: str = "") -> None:
    """Close the worker connection; abort it if the close cannot finish in time.

    `close()` first waits for the send buffer to drain, which never happens while the
    worker has stopped reading, so the whole close is bounded.
    """
    try:
        async with asyncio.timeout(_UPSTREAM_CLOSE_TIMEOUT_S):
            await upstream.close(code, reason)
    except TimeoutError:
        upstream.transport.abort()


async def _stop_pumps(pumps: list[asyncio.Task[None]]) -> None:
    """Stop every pump, even after one re-raises its own error; the error propagates."""
    if pumps:
        try:
            await stop_task(pumps[0])
        finally:
            await _stop_pumps(pumps[1:])


async def _client_to_upstream(
    disconnect: asyncio.Task[Message], receive: Receive, upstream: ClientConnection
) -> None:
    """Relay client messages until the client disconnects, then close upstream with its code.

    The first message is the ingress watcher's; later ones come from `receive`. A writer
    task sends them on, so a worker that stops reading does not hide the client's leaving:
    up to `WS_MAX_QUEUE` messages wait for the worker (as many as the other direction
    buffers), then reading from the client pauses. Messages still waiting when the client
    leaves get the close timeout to reach the worker.
    """
    outbox: asyncio.Queue[str | bytes] = asyncio.Queue(WS_MAX_QUEUE)
    writer = asyncio.create_task(_write_upstream(outbox, upstream))
    try:
        message = await disconnect
        while message["type"] != "websocket.disconnect":
            if message["type"] == "websocket.receive":
                data = message.get("text")
                if data is None:
                    data = message.get("bytes")
                if data is not None:
                    await outbox.put(data)
            message = await receive()
        try:
            async with asyncio.timeout(_UPSTREAM_CLOSE_TIMEOUT_S):
                await outbox.join()
        except TimeoutError:
            pass  # the worker is not reading: drop the rest
    finally:
        await stop_task(writer)
    code = message.get("code", 1000)
    await _close_upstream(
        upstream, 1000 if code in _UNSENDABLE_CLOSE_CODES else code, message.get("reason") or ""
    )


async def _write_upstream(outbox: asyncio.Queue[str | bytes], upstream: ClientConnection) -> None:
    """Send queued client messages to the worker. Once the worker side is closed they are
    dropped: the upstream pump closes the client with the worker's code."""
    while True:
        data = await outbox.get()
        try:
            await upstream.send(data)
        except ConnectionClosed:
            pass
        finally:
            outbox.task_done()


async def _upstream_to_client(upstream: ClientConnection, send: Send) -> None:
    """Relay worker messages until the worker closes, then close the client with its code.

    A failed send means the client left: the worker connection is closed normally.
    """
    try:
        while True:
            data = await upstream.recv()
            if isinstance(data, str):
                await send({"type": "websocket.send", "text": data})
            else:
                await send({"type": "websocket.send", "bytes": data})
    except ConnectionClosed as exc:
        received = exc.rcvd
        # Assumed: a lost connection maps to 1011 and an empty close frame to 1000.
        if received is None:  # the connection dropped without a close frame
            code, reason = 1011, ""
        elif received.code == 1005:  # an empty close frame
            code, reason = 1000, ""
        else:
            code, reason = received.code, received.reason
        try:
            await send({"type": "websocket.close", "code": code, "reason": reason})
        except OSError:
            pass
    except OSError:
        await _close_upstream(upstream)


async def relay_websocket(
    scope: Scope,
    receive: Receive,
    send: Send,
    lease: Lease,
    disconnect: asyncio.Task[Message],
    platform: LbPlatform,
    scheduler: Scheduler,
    timings: LbTimings,
    on_accept: Callable[[], None],
) -> tuple[int | None, int, RequestOutcome]:
    """Relay one leased upgrade; return the status sent (None: nothing), body length, outcome.

    `disconnect` is the ingress's watcher, the only `receive()` caller so far; the client
    pump takes over by consuming its result. `on_accept` runs once the 101 is sent, so a
    session that then fails with an error is still logged with it.
    """
    worker = lease.worker
    assert worker is not None
    loop = asyncio.get_running_loop()
    ended: asyncio.Future[Ending] = loop.create_future()  # endpoint deletion or reset
    timed_out: asyncio.Future[Ending] = loop.create_future()  # the handshake deadline

    def resolve(future: asyncio.Future[Ending], ending: Ending) -> None:
        if not future.done():
            future.set_result(ending)

    def from_thread(future: asyncio.Future[Ending], ending: Ending) -> None:
        # Called under the platform or scheduler lock, possibly on another thread.
        try:
            loop.call_soon_threadsafe(resolve, future, ending)
        except RuntimeError:
            pass  # the serving loop closed; its own teardown cancels the session

    tracked = platform.track(worker.endpoint_id, lambda ending: from_thread(ended, ending))
    if isinstance(tracked, Ending):
        status, length = await deny(scope, send, render_ending(tracked))
        return status, length, ending_outcome(tracked)
    # Armed from dispatch, as for HTTP response headers. Only the handshake wait below
    # watches `timed_out`, so a timeout that fires after the worker accepted is a no-op.
    timer_id = platform.arm_deadline(
        worker.endpoint_id,
        scheduler.now_ms() + timings.processing_timeout_ms,
        lambda _due_ms: from_thread(timed_out, PROCESSING_TIMEOUT),
    )
    handshake = asyncio.create_task(_open_upstream(scope, worker.url, worker.endpoint_id))
    pumps: list[asyncio.Task[None]] = []
    try:
        await asyncio.wait(
            {handshake, disconnect, ended, timed_out}, return_when=asyncio.FIRST_COMPLETED
        )
        if disconnect.done():
            return None, 0, "client_disconnect"
        # Deletion and reset end the session; the worker answering beats a deadline at the
        # same instant.
        if ended.done() or not handshake.done():
            ending = ended.result() if ended.done() else timed_out.result()
            status, length = await deny(scope, send, render_ending(ending))
            return status, length, ending_outcome(ending)
        platform.disarm_deadline(timer_id)
        try:
            upstream = handshake.result()
        except InvalidStatus as exc:  # before `InvalidHandshake`, its base class
            # Probed for 403; other statuses and redirects are assumed to relay the same way.
            response = _refusal_response(exc, worker.worker_id)
            status, length = await deny(scope, send, response)
            return status, length, "completed"
        except (OSError, InvalidHandshake, InvalidURI):
            # Assumed for WebSockets: the HTTP relay's probed bad gateway. `InvalidURI`
            # (e.g. a `#` uvicorn kept in the target) is caught here so its message, which
            # carries the query, never reaches a traceback in the server log.
            status, length = await deny(scope, send, html_error(502, "Bad Gateway"))
            return status, length, "bad_gateway"
        try:
            await send(
                {
                    "type": "websocket.accept",
                    "subprotocol": upstream.subprotocol,
                    # Assumed: the probe recorded no 101 headers. The worker's own 101
                    # headers (e.g. Set-Cookie) are not relayed.
                    "headers": [(WORKER_ID_HEADER.encode(), worker.worker_id.encode())],
                }
            )
        except OSError:
            return None, 0, "client_disconnect"
        on_accept()
        # After 101 no deadline applies (probed: a 90 s idle session survived); the
        # emulator sets no idle limit either (local).
        pumps = [
            asyncio.create_task(_client_to_upstream(disconnect, receive, upstream)),
            asyncio.create_task(_upstream_to_client(upstream, send)),
        ]
        await asyncio.wait({*pumps, ended}, return_when=asyncio.FIRST_COMPLETED)
        if not any(pump.done() for pump in pumps) and ended.result() == SHUTDOWN:
            # Process shutdown leaves open sessions to uvicorn, which closes them with its
            # own code (1012); the client pump then closes upstream with it.
            await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
        if any(pump.done() for pump in pumps):
            return 101, 0, "completed"
        # Endpoint deletion or reset: the worker is going away for both sides.
        for pump in pumps:
            await stop_task(pump)
        try:
            await send({"type": "websocket.close", "code": 1001})
        except OSError:
            pass
        await _close_upstream(upstream, 1001)
        return 101, 0, ending_outcome(ended.result())
    finally:
        # Each step runs even if an earlier one raises (a pump re-raising its own error).
        try:
            try:
                await _stop_pumps(pumps)
            finally:
                await _finish_handshake(handshake)  # closes the session's upstream too
        finally:
            platform.disarm_deadline(timer_id)
            platform.untrack(tracked)

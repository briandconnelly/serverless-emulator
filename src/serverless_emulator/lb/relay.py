"""Streaming HTTP relay from load-balanced ingress to a registered worker."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from http.cookiejar import CookieJar, DefaultCookiePolicy
from typing import TYPE_CHECKING, Literal

import httpx
from starlette.responses import HTMLResponse, Response
from starlette.types import Message, Receive, Scope, Send

from serverless_emulator.errors import problem_response
from serverless_emulator.kinds import LB_PREFIX
from serverless_emulator.lb.affinity import WORKER_ID_HEADER
from serverless_emulator.lb.dispatch import PROCESSING_TIMEOUT, Ending, LbPlatform, Lease
from serverless_emulator.lb.log import RequestOutcome, ending_outcome

if TYPE_CHECKING:
    from serverless_emulator.jobs.scheduler import Scheduler
    from serverless_emulator.lb.health import LbTimings

_HOP_BY_HOP = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    }
)


def raw_path(scope: Scope) -> bytes:
    """The request path as sent, percent-encoding preserved and without the query."""
    path = scope.get("raw_path")
    return path if isinstance(path, bytes) else scope["path"].encode()


def worker_path(scope: Scope, endpoint_id: str) -> bytes:
    """The request path a worker sees: the path after `/_lb/v1/<endpoint id>`, `/` if empty."""
    prefix = f"{LB_PREFIX}/{endpoint_id}".encode()
    return raw_path(scope)[len(prefix) :] or b"/"


def render_ending(ending: Ending) -> Response:
    """Render a platform ending; processing timeouts use the probed HTML response."""
    if ending.status == 504:
        return html_error(ending.status, ending.title)
    return problem_response(ending.status, ending.title, ending.detail, code=ending.code)


def html_error(status: int, title: str) -> HTMLResponse:
    heading = f"{status} {title}"
    return HTMLResponse(
        f"<html><head><title>{heading}</title></head><body><h1>{heading}</h1></body></html>",
        status_code=status,
    )


def _without_hop_by_hop(headers: list[tuple[bytes, bytes]]) -> list[tuple[bytes, bytes]]:
    """Drop hop-by-hop headers, including every name the `Connection` header lists."""
    dropped = _HOP_BY_HOP | {
        name.strip().lower()
        for key, value in headers
        if key.lower() == b"connection"
        for name in value.decode("latin-1").split(",")
    }
    return [(key, value) for key, value in headers if key.decode("latin-1").lower() not in dropped]


def forwarded_request(
    scope: Scope, endpoint_id: str, proto: str, drop: Callable[[bytes], bool]
) -> tuple[bytes, list[tuple[bytes, bytes]]]:
    """The worker's request target (raw path and query) and the headers to forward.

    The client's header pairs keep their order and repeats, minus hop-by-hop,
    `authorization`, `host` and any lowercased name `drop` selects; `x-forwarded-for`,
    `x-forwarded-host` and `x-forwarded-proto` (`proto`) are added.
    """
    target = worker_path(scope, endpoint_id)
    query = scope["query_string"]
    if query:
        target += b"?" + query
    original = list(scope["headers"])
    pairs = [
        (key, value)
        for key, value in _without_hop_by_hop(original)
        if key.lower() not in (b"authorization", b"host") and not drop(key.lower())
    ]
    client_address = scope.get("client")
    if client_address:
        pairs.append((b"x-forwarded-for", client_address[0].encode()))
    host = next((value for key, value in original if key.lower() == b"host"), None)
    if host is not None:
        pairs.append((b"x-forwarded-host", host))
    pairs.append((b"x-forwarded-proto", proto.encode()))
    return target, pairs


async def stop_task[T](task: asyncio.Task[T]) -> None:
    """Cancel and await an inner task without hiding cancellation of the awaiting task."""
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        current = asyncio.current_task()
        if current is not None and current.cancelling():
            raise


async def _wait_for_inner(task: asyncio.Task[None]) -> None:
    """Await an inner task without hiding cancellation of the task awaiting it."""
    try:
        await task
    except asyncio.CancelledError:
        current = asyncio.current_task()
        if current is not None and current.cancelling():
            raise
        if not task.cancelled():
            raise


class Relay:
    """One lazy, cookie-less upstream client shared by all requests on the serving loop."""

    def __init__(self) -> None:
        self._client: httpx.AsyncClient | None = None

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            # An empty allowed-domain list refuses every Set-Cookie, so upstream cookies
            # cannot leak into a later request (local emulator contract, not live-probed).
            jar = CookieJar(policy=DefaultCookiePolicy(allowed_domains=[]))
            self._client = httpx.AsyncClient(
                trust_env=False,
                follow_redirects=False,
                timeout=httpx.Timeout(None),
                cookies=jar,
            )
            self._client.headers = httpx.Headers()
            # httpx 0.29's setter itself seeds defaults; clear those it just added.
            self._client.headers.clear()
        return self._client

    async def aclose(self) -> None:
        """Close the upstream client if one was created; safe to call more than once."""
        client, self._client = self._client, None
        if client is not None:
            await client.aclose()

    async def forward(
        self,
        scope: Scope,
        receive: Receive,
        body: bytes,
        lease: Lease,
        disconnect: asyncio.Task[Message],
        send: Send,
        scheduler: Scheduler,
        timings: LbTimings,
        platform: LbPlatform,
    ) -> RequestOutcome:
        """Relay one leased request, bounded until headers by the processing deadline."""
        worker = lease.worker
        assert worker is not None
        loop = asyncio.get_running_loop()
        headers_arrived = False  # the worker answered: the processing deadline is over
        response_started = False  # the client has our response headers
        transport_error = False
        reason: Ending | Literal["disconnect"] | None = None
        timer_id: int | None = None

        async def upstream() -> None:
            nonlocal headers_arrived, response_started, transport_error
            response: httpx.Response | None = None
            try:
                try:
                    client = self._get_client()
                    target, pairs = forwarded_request(
                        scope,
                        worker.endpoint_id,
                        scope["scheme"],
                        drop=lambda name: name == b"content-length",
                    )
                    # httpx would normalize the path (dropping `.`/`..` segments); httpcore's
                    # `target` extension sends the raw bytes as the request target instead.
                    request = client.build_request(
                        scope["method"],
                        worker.url,
                        headers=pairs,
                        content=body,
                        extensions={"target": target},
                    )
                    response = await client.send(request, stream=True)
                    headers_arrived = True
                    if timer_id is not None:
                        platform.disarm_deadline(timer_id)
                    response_headers = _without_hop_by_hop(list(response.headers.raw))
                    response_headers.append((WORKER_ID_HEADER.encode(), worker.worker_id.encode()))
                    await send(
                        {
                            "type": "http.response.start",
                            "status": response.status_code,
                            "headers": response_headers,
                        }
                    )
                    response_started = True
                    async for chunk in response.aiter_raw():
                        await send(
                            {
                                "type": "http.response.body",
                                "body": chunk,
                                "more_body": True,
                            }
                        )
                    await send({"type": "http.response.body", "body": b"", "more_body": False})
                finally:
                    if response is not None:
                        await response.aclose()
            except httpx.TransportError:
                transport_error = True
                # Once headers went out, only closing the client connection can report an
                # upstream failure; a second response (such as a 502) is impossible.
                if not response_started:
                    await html_error(502, "Bad Gateway")(scope, receive, send)

        upstream_task = asyncio.create_task(upstream())

        def cancel_upstream(ending: Ending | Literal["disconnect"]) -> None:
            nonlocal reason
            if ending == PROCESSING_TIMEOUT and headers_arrived:
                return  # a timer already dequeued when headers arrived has no effect
            if reason is None:
                reason = ending
            upstream_task.cancel()

        def cancel_from_thread(ending: Ending) -> None:
            try:
                loop.call_soon_threadsafe(cancel_upstream, ending)
            except RuntimeError:
                pass  # the serving loop closed; its own teardown cancels the request

        def on_timeout(_due_ms: int) -> None:
            # Scheduler callbacks run under its lock on another thread: only schedule.
            cancel_from_thread(PROCESSING_TIMEOUT)

        timer_id = platform.arm_deadline(
            worker.endpoint_id, scheduler.now_ms() + timings.processing_timeout_ms, on_timeout
        )
        tracked = platform.track(worker.endpoint_id, cancel_from_thread)
        try:
            if isinstance(tracked, Ending):
                upstream_task.cancel()
                await _wait_for_inner(upstream_task)
                await render_ending(tracked)(scope, receive, send)
                return ending_outcome(tracked)

            done, _ = await asyncio.wait(
                {upstream_task, disconnect}, return_when=asyncio.FIRST_COMPLETED
            )
            if disconnect in done and not upstream_task.done():
                cancel_upstream("disconnect")
            try:
                await upstream_task
            except asyncio.CancelledError:
                current = asyncio.current_task()
                if current is not None and current.cancelling():
                    raise
                if reason is None:
                    raise
            if reason is not None and reason != "disconnect" and not response_started:
                await render_ending(reason)(scope, receive, send)
            if transport_error:
                return "bad_gateway"
            if reason == "disconnect":
                return "client_disconnect"
            if isinstance(reason, Ending):
                return ending_outcome(reason)
            return "completed"
        finally:
            platform.disarm_deadline(timer_id)
            if isinstance(tracked, int):
                platform.untrack(tracked)
            if not upstream_task.done():
                upstream_task.cancel()
            await _wait_for_inner(upstream_task)

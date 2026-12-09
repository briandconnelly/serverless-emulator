"""HTTP and WebSocket worker for load-balanced conformance probes."""

import asyncio
import gzip
import hashlib
import secrets
import time
from collections.abc import AsyncIterator, Callable

from fastapi import FastAPI
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.websockets import WebSocket


async def _body_facts(request: Request) -> dict[str, int | str]:
    digest = hashlib.sha256()
    length = 0
    async for chunk in request.stream():
        digest.update(chunk)
        length += len(chunk)
    return {"bodyLength": length, "bodySha256": digest.hexdigest()}


def _status_response(code: int, body: dict[str, str | int]) -> Response:
    if code in (204, 304):
        return Response(status_code=code)
    return JSONResponse(body, status_code=code)


def create_app(
    *,
    health_path: str = "/ping",
    init_seconds: float = 0.0,
    time_scale: float = 1.0,
    clock: Callable[[], float] = time.monotonic,
    marker: str | None = None,
) -> FastAPI:
    """The worker app. `marker` names the worker in `/echo` and `/whoami` answers; by
    default a fresh one per app, so in-process workers stay distinguishable."""
    worker_marker = secrets.token_hex(4) if marker is None else marker
    app = FastAPI()
    start = clock()
    ping_status = 200

    @app.get(health_path)
    async def ping() -> Response:
        if clock() - start < init_seconds * time_scale:
            return Response(status_code=204)
        status = "healthy" if ping_status == 200 else "unhealthy"
        return _status_response(ping_status, {"status": status})

    @app.post("/control/ping-status")
    async def set_ping_status(code: int) -> dict[str, int]:
        nonlocal ping_status
        ping_status = code
        return {"status": code}

    methods = ["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"]

    @app.api_route("/echo", methods=methods, include_in_schema=False)
    @app.api_route("/echo/{rest:path}", methods=methods, include_in_schema=False)
    async def echo(request: Request) -> Response:
        raw_path = request.scope["raw_path"].decode("ascii")
        query = request.scope["query_string"].decode("ascii")
        if query:
            raw_path += "?" + query

        scheme = None
        if authorization := request.headers.get("authorization"):
            scheme = "bearer" if authorization.lower().startswith("bearer ") else "bare"

        response = JSONResponse(
            {
                "method": request.method,
                "rawPath": raw_path,
                "queryNames": [name for name, _ in request.query_params.multi_items()],
                "headerNames": [name.decode("latin-1").lower() for name, _ in request.headers.raw],
                "authScheme": scheme,
                "probeHeaders": request.headers.getlist("x-conformance-probe"),
                **await _body_facts(request),
                "worker": worker_marker,
            }
        )
        if request.method == "HEAD":
            return Response(headers=response.headers)
        return response

    @app.get("/status/{code}")
    async def status(code: int) -> Response:
        return _status_response(code, {"status": code})

    @app.get("/sleep")
    async def sleep(s: float) -> dict[str, float]:
        await asyncio.sleep(s * time_scale)
        return {"slept": s}

    @app.get("/slow-body")
    async def slow_body(s: float) -> StreamingResponse:
        async def body() -> AsyncIterator[bytes]:
            yield b'{"part": 1}\n'
            await asyncio.sleep(s * time_scale)
            yield b'{"part": 2}\n'

        return StreamingResponse(body(), media_type="application/json")

    @app.get("/sse")
    async def sse(n: int, interval: float) -> StreamingResponse:
        async def body() -> AsyncIterator[str]:
            for i in range(n):
                yield f'data: {{"i": {i}}}\n\n'
                await asyncio.sleep(interval * time_scale)
            yield "data: [DONE]\n\n"

        return StreamingResponse(body(), media_type="text/event-stream")

    @app.get("/big")
    async def big(mb: int) -> Response:
        return Response(b"a" * (mb * 1024 * 1024), media_type="application/octet-stream")

    @app.post("/upload")
    async def upload(request: Request) -> dict[str, int | str]:
        return await _body_facts(request)

    @app.get("/cookies")
    async def cookies() -> Response:
        response = JSONResponse({"cookies": True})
        response.headers.append("Set-Cookie", "a=1")
        response.headers.append("Set-Cookie", "b=2")
        return response

    @app.get("/gzip")
    async def compressed() -> Response:
        return Response(
            gzip.compress(b'{"gzip": true}'),
            media_type="application/json",
            headers={"Content-Encoding": "gzip"},
        )

    @app.get("/whoami")
    async def whoami() -> dict[str, str]:
        return {"worker": worker_marker}

    @app.websocket("/ws")
    async def websocket_echo(
        websocket: WebSocket, refuse: bool = False, close: int | None = None
    ) -> None:
        if refuse:
            await websocket.close(code=1008)
            return
        offered = websocket.scope["subprotocols"]
        await websocket.accept(
            subprotocol="conformance.v1" if "conformance.v1" in offered else None
        )
        while True:
            message = await websocket.receive()
            if message["type"] == "websocket.disconnect":
                return
            if message.get("text") is not None:
                await websocket.send_text(message["text"])
            else:
                await websocket.send_bytes(message["bytes"])
            if close is not None:
                await websocket.close(code=close)
                return

    return app

"""A small load-balanced worker: the server a Runpod LB endpoint relays requests to."""

import asyncio
import os
import time
from collections.abc import AsyncIterator

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse, Response, StreamingResponse
from starlette.routing import Route, WebSocketRoute
from starlette.websockets import WebSocket

# Seconds `/ping` reports "initializing" (204) after import, standing in for a model load,
# so a test can watch a cold start.
INIT_SECONDS = float(os.environ.get("INIT_SECONDS", "0"))
now = time.monotonic
STARTED_AT = now()


async def ping(request: Request) -> Response:
    if now() - STARTED_AT < INIT_SECONDS:
        return Response(status_code=204)
    return PlainTextResponse("ok")


async def hello(request: Request) -> Response:
    return JSONResponse({"message": "hello from the worker"})


async def sleep(request: Request) -> Response:
    """Hold the request for `s` seconds, then name the worker that served it."""
    await asyncio.sleep(float(request.query_params.get("s", "0")))
    return JSONResponse({"worker": os.environ.get("RUNPOD_POD_ID")})


async def sse(request: Request) -> Response:
    count = int(request.query_params.get("n", "3"))

    async def events() -> AsyncIterator[str]:
        for index in range(count):
            yield f"data: event {index}\n\n"

    return StreamingResponse(events(), media_type="text/event-stream")


async def echo(websocket: WebSocket) -> None:
    await websocket.accept()
    while True:
        message = await websocket.receive()
        if message["type"] == "websocket.disconnect":
            return
        if message.get("text") is not None:
            await websocket.send_text(message["text"])


app = Starlette(
    routes=[
        Route("/ping", ping),
        Route("/hello", hello),
        Route("/sleep", sleep),
        Route("/sse", sse),
        WebSocketRoute("/ws", echo),
    ]
)

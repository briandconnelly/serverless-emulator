"""A small load-balanced worker: the server a Runpod LB endpoint relays requests to."""

from collections.abc import AsyncIterator

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse, Response, StreamingResponse
from starlette.routing import Route, WebSocketRoute
from starlette.websockets import WebSocket


async def ping(request: Request) -> Response:
    return PlainTextResponse("ok")


async def hello(request: Request) -> Response:
    return JSONResponse({"message": "hello from the worker"})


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
        Route("/sse", sse),
        WebSocketRoute("/ws", echo),
    ]
)

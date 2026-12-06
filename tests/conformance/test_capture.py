"""Exercise capture over a real socket, including stream timing and disconnects."""

import asyncio
import socket
import threading
from collections.abc import AsyncIterator, Iterator

import httpx
import pytest
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse

from conformance import targets
from conformance.targets import API_KEY, EmulatorTarget, RealTarget, Target


@pytest.fixture
def stream_server() -> Iterator[tuple[str, threading.Event]]:
    app = FastAPI()
    ready = threading.Event()
    disconnected = threading.Event()
    errors: list[BaseException] = []

    @app.post("/events")
    async def events(request: Request) -> StreamingResponse:
        assert request.headers["authorization"] == "fixture-key"
        assert await request.json() == {"stream": True}

        async def body() -> AsyncIterator[bytes]:
            yield b': keepalive\n\ndata: {"i":0}\r'
            await asyncio.sleep(0.03)
            yield b"\n\r\n"
            await asyncio.sleep(0.03)
            yield b'data: {"i":1}\n\ndata: [DONE]\n\n'

        return StreamingResponse(body(), media_type="text/event-stream")

    @app.get("/stall")
    async def stall(trickle: bool = False) -> StreamingResponse:
        async def body() -> AsyncIterator[bytes]:
            try:
                yield b": keepalive\n\ndata: first\n\n"
                if trickle:
                    for _ in range(6):
                        await asyncio.sleep(0.05)
                        yield b": keepalive\n"
                await asyncio.Event().wait()
            finally:
                disconnected.set()

        return StreamingResponse(body(), media_type="text/event-stream")

    class Server(uvicorn.Server):
        async def startup(self, sockets: list[socket.socket] | None = None) -> None:
            await super().startup(sockets=sockets)
            ready.set()

    server = Server(uvicorn.Config(app, host="127.0.0.1", port=0, timeout_graceful_shutdown=1))
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))

        def serve() -> None:
            try:
                server.run(sockets=[listener])
            except BaseException as exc:
                errors.append(exc)
                ready.set()

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        try:
            assert ready.wait(5), "uvicorn did not start"
            if errors:
                raise errors[0]
            yield f"http://127.0.0.1:{listener.getsockname()[1]}", disconnected
        finally:
            server.should_exit = True
            thread.join(5)
            assert not thread.is_alive(), "uvicorn did not stop"
            if errors:
                raise errors[0]


@pytest.mark.parametrize("kind", ["real", "emulator"])
def test_stream_lines_arrive_incrementally(
    kind: str, stream_server: tuple[str, threading.Event], monkeypatch: pytest.MonkeyPatch
) -> None:
    base, _ = stream_server
    with httpx.Client(base_url=base) as client:
        target: Target
        if kind == "real":
            monkeypatch.setattr(targets, "MANAGEMENT_BASE", base)
            monkeypatch.setattr(targets, "JOBS_BASE", base)
            real = RealTarget("fixture-key")
            target = real
        else:
            target = EmulatorTarget(client, "fixture-key")
        try:
            capture = target.stream(
                "jobs",
                "POST",
                "/events",
                json={"stream": True},
                headers={"Authorization": API_KEY},
                max_s=2,
                max_bytes=1024,
            )
        finally:
            if kind == "real":
                for real_client in real._clients.values():
                    real_client.close()
    assert capture.status == 200
    assert capture.content_type == "text/event-stream"
    assert not capture.cut_short
    assert [line for _, line in capture.lines] == [
        ": keepalive",
        "",
        'data: {"i":0}',
        "",
        'data: {"i":1}',
        "",
        "data: [DONE]",
        "",
    ]
    first, second, last = (capture.lines[index][0] for index in (2, 3, 4))
    assert capture.headers_ms <= first < second < last <= capture.elapsed_ms


@pytest.mark.parametrize(
    ("max_s", "max_bytes", "stop_after_first_event", "expected"),
    [
        (0.2, 1024, False, [": keepalive", "", "data: first", ""]),
        (2, 17, False, [": keepalive", ""]),
        (2, 1024, True, [": keepalive", "", "data: first", ""]),
    ],
)
def test_stream_cutoff_closes_the_connection(
    stream_server: tuple[str, threading.Event],
    max_s: float,
    max_bytes: int,
    stop_after_first_event: bool,
    expected: list[str],
) -> None:
    base, disconnected = stream_server
    with httpx.Client(base_url=base) as client:
        capture = EmulatorTarget(client).stream(
            "jobs",
            "GET",
            "/stall",
            max_s=max_s,
            max_bytes=max_bytes,
            stop_after_first_event=stop_after_first_event,
        )
        assert disconnected.wait(2), "the streaming response did not see a disconnect"
    assert capture.cut_short
    assert [line for _, line in capture.lines] == expected


def test_stream_time_limit_applies_even_when_chunks_keep_arriving(
    stream_server: tuple[str, threading.Event],
) -> None:
    base, disconnected = stream_server
    with httpx.Client(base_url=base) as client:
        capture = EmulatorTarget(client).stream(
            "jobs", "GET", "/stall?trickle=true", max_s=0.2, max_bytes=1024
        )
        assert disconnected.wait(2), "the streaming response did not see a disconnect"
    assert capture.cut_short
    assert capture.lines[-1][0] <= 200
    assert capture.elapsed_ms >= 200

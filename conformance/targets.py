"""Where scenarios send requests: real Runpod or an emulator."""

import math
import re
import time
from dataclasses import dataclass, field
from typing import Literal, Protocol, runtime_checkable

import httpx

type Api = Literal["management", "jobs"]

# In a header value, replaced by the target's API key, so a scenario can send the key in
# another form (e.g. bare, without `Bearer`) without ever holding it.
API_KEY = "<api-key>"
# A header given this value is not sent (e.g. `{"Authorization": OMIT}` for no auth).
OMIT = ""

MANAGEMENT_BASE = "https://api.runpod.io"
JOBS_BASE = "https://api.runpod.ai"
# `/runsync` may hold the connection for its whole `wait` (default 90 s).
TIMEOUT_S = 150.0


@dataclass
class Capture:
    """An in-memory HTTP stream capture. All times are milliseconds from request start.

    Lines are UTF-8 with line endings removed. An empty line is an SSE event boundary.
    `cut_short` means a limit was reached before observing EOF, or the client stopped
    after the first event. A partial line is discarded on cutoff.
    Pass the capture to `Recorder.stream_step` before exporting any of its contents.
    """

    status: int
    content_type: str | None
    headers_ms: int
    lines: list[tuple[int, str]] = field(repr=False)
    cut_short: bool
    elapsed_ms: int


class RequestTarget(Protocol):
    name: str

    def request(
        self,
        api: Api,
        method: str,
        path: str,
        *,
        json: object | None = None,
        headers: dict[str, str] | None = None,
        raw_body: bytes | None = None,
    ) -> httpx.Response: ...


@runtime_checkable
class Target(RequestTarget, Protocol):
    def stream(
        self,
        api: Api,
        method: str,
        path: str,
        *,
        json: object | None = None,
        headers: dict[str, str] | None = None,
        max_s: float,
        max_bytes: int,
        stop_after_first_event: bool = False,
    ) -> Capture:
        """Read incrementally up to EOF, the time or decoded byte budget, or one SSE event.

        The wall-clock budget is checked on receipt of headers and each body chunk.
        HTTPX also uses `max_s` as the timeout for an individual blocking network read.
        A timeout before headers raises the HTTPX error, since there is no HTTP status.
        """
        ...


def _headers(
    api_key: str, headers: dict[str, str] | None, raw_body: bytes | None
) -> dict[str, str]:
    merged = {"Authorization": f"Bearer {API_KEY}"}
    if raw_body is not None:
        merged["Content-Type"] = "application/json"
    merged.update(headers or {})
    return {
        name: value.replace(API_KEY, api_key) for name, value in merged.items() if value != OMIT
    }


_LINE_END = re.compile(rb"\r\n?|\n")


def _capture(
    client: httpx.Client,
    method: str,
    path: str,
    *,
    json: object | None,
    headers: dict[str, str],
    max_s: float,
    max_bytes: int,
    stop_after_first_event: bool,
) -> Capture:
    if not math.isfinite(max_s) or max_s <= 0 or max_bytes <= 0:
        raise ValueError("stream limits must be positive and finite")
    start = time.monotonic()
    with client.stream(method, path, json=json, headers=headers, timeout=max_s) as response:
        content_type = response.headers.get("content-type", "").partition(";")[0].strip().lower()
        header_time = time.monotonic() - start
        capture = Capture(
            response.status_code,
            content_type or None,
            round(header_time * 1000),
            [],
            False,
            round(header_time * 1000),
        )
        if header_time >= max_s:
            capture.cut_short = True
            return capture

        remaining = max_bytes
        pending = bytearray()
        after_cr = False
        has_data = False
        stop_at_event = stop_after_first_event and content_type == "text/event-stream"
        try:
            for chunk in response.iter_bytes():
                elapsed = time.monotonic() - start
                if elapsed >= max_s:
                    capture.cut_short = True
                    break
                chunk = chunk[:remaining]
                remaining -= len(chunk)
                # A CR already ended a line. Skip the LF if CRLF straddles chunks.
                offset = int(after_cr and chunk.startswith(b"\n"))
                after_cr = chunk.endswith(b"\r")
                for ending in _LINE_END.finditer(chunk, offset):
                    pending.extend(chunk[offset : ending.start()])
                    line = pending.decode("utf-8", errors="replace")
                    if not capture.lines:
                        line = line.removeprefix("\ufeff")
                    capture.lines.append((round(elapsed * 1000), line))
                    if stop_at_event and not line and has_data:
                        capture.cut_short = True
                        break
                    has_data |= line.partition(":")[0] == "data"
                    pending.clear()
                    offset = ending.end()
                if capture.cut_short or remaining == 0:
                    capture.cut_short = True
                    break
                pending.extend(chunk[offset:])
            else:
                elapsed = time.monotonic() - start
                if elapsed >= max_s:
                    capture.cut_short = True
                elif pending:
                    line = pending.decode("utf-8", "replace")
                    capture.lines.append(
                        (
                            round(elapsed * 1000),
                            line if capture.lines else line.removeprefix("\ufeff"),
                        )
                    )
        except httpx.ReadTimeout:
            capture.cut_short = True
        capture.elapsed_ms = round((time.monotonic() - start) * 1000)
        return capture


class RealTarget:
    """The public Runpod APIs. Offline tests redirect the base URLs to loopback."""

    name = "real"

    def __init__(self, api_key: str) -> None:
        self._api_key = api_key
        self._clients = {
            "management": httpx.Client(base_url=MANAGEMENT_BASE, timeout=TIMEOUT_S),
            "jobs": httpx.Client(base_url=JOBS_BASE, timeout=TIMEOUT_S),
        }

    def __repr__(self) -> str:
        return "RealTarget()"  # never show the key

    def request(
        self,
        api: Api,
        method: str,
        path: str,
        *,
        json: object | None = None,
        headers: dict[str, str] | None = None,
        raw_body: bytes | None = None,
    ) -> httpx.Response:
        return self._clients[api].request(
            method,
            path,
            json=json,
            content=raw_body,
            headers=_headers(self._api_key, headers, raw_body),
        )

    def stream(
        self,
        api: Api,
        method: str,
        path: str,
        *,
        json: object | None = None,
        headers: dict[str, str] | None = None,
        max_s: float,
        max_bytes: int,
        stop_after_first_event: bool = False,
    ) -> Capture:
        return _capture(
            self._clients[api],
            method,
            path,
            json=json,
            headers=_headers(self._api_key, headers, None),
            max_s=max_s,
            max_bytes=max_bytes,
            stop_after_first_event=stop_after_first_event,
        )


class EmulatorTarget:
    """An emulator: both APIs on the client's one base URL."""

    name = "emulator"

    def __init__(self, client: httpx.Client, api_key: str = "conformance") -> None:
        # Starlette's TestClient is an httpx.Client.
        self._client = client
        self._api_key = api_key

    def request(
        self,
        api: Api,
        method: str,
        path: str,
        *,
        json: object | None = None,
        headers: dict[str, str] | None = None,
        raw_body: bytes | None = None,
    ) -> httpx.Response:
        return self._client.request(
            method,
            path,
            json=json,
            content=raw_body,
            headers=_headers(self._api_key, headers, raw_body),
        )

    def stream(
        self,
        api: Api,
        method: str,
        path: str,
        *,
        json: object | None = None,
        headers: dict[str, str] | None = None,
        max_s: float,
        max_bytes: int,
        stop_after_first_event: bool = False,
    ) -> Capture:
        return _capture(
            self._client,
            method,
            path,
            json=json,
            headers=_headers(self._api_key, headers, None),
            max_s=max_s,
            max_bytes=max_bytes,
            stop_after_first_event=stop_after_first_event,
        )

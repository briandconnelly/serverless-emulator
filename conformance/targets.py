"""Where scenarios send requests: real Runpod or an emulator."""

import math
import re
import socket
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Generator, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from typing import Literal, Never, Protocol, runtime_checkable

import httpx
from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidStatus
from websockets.sync.client import connect
from websockets.typing import Subprotocol

type Api = Literal["management", "jobs"]
# LB request headers: a mapping, or name-value pairs when a name repeats.
type LbHeaders = Mapping[str, str] | Sequence[tuple[str, str]]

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
    LB octet-stream responses keep only the decoded byte count.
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
    bytes_received: int = 0


@dataclass
class TransportFailure:
    kind: Literal["dns", "connect", "timeout", "protocol"]


@dataclass
class WsCapture:
    accepted: bool
    handshake_status: int | None
    subprotocol: str | None
    received: list[tuple[int, Literal["text", "binary"], int]]
    close_code: int | None
    closed_by: Literal["server", "client", "none"]
    elapsed_ms: int
    # Set when no HTTP answer to the handshake arrived.
    transport: Literal["dns", "connect", "timeout", "protocol"] | None = None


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
class StreamTarget(RequestTarget, Protocol):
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


@runtime_checkable
class Target(StreamTarget, Protocol):
    def lb_base(self, endpoint_id: str) -> str: ...

    def lb_request(
        self,
        endpoint_id: str,
        method: str,
        path: str,
        *,
        headers: LbHeaders | None = None,
        content: bytes | Iterator[bytes] | None = None,
        timeout_s: float = TIMEOUT_S,
    ) -> httpx.Response | TransportFailure: ...

    def lb_stream(
        self,
        endpoint_id: str,
        method: str,
        path: str,
        *,
        headers: LbHeaders | None = None,
        max_s: float,
        max_bytes: int,
    ) -> Capture | TransportFailure: ...

    def lb_websocket(
        self,
        endpoint_id: str,
        path: str,
        *,
        headers: LbHeaders | None = None,
        subprotocols: Sequence[str] = (),
        send: Sequence[str | bytes] = (),
        idle_s: float = 0,
        max_s: float,
    ) -> WsCapture: ...

    def lb_hold_started(self, endpoint_id: str, worker_id: str) -> None:
        """Called once a scenario's hold request to `worker_id` has had its head start.

        A no-op on live and fake targets; an offline replay, whose scaled head start is
        too short to rely on, waits here until the hold is in flight on that worker.
        """
        ...


class QueueOnlyTarget:
    """Supply the LB members of Target for existing queue-only replay targets."""

    def _unsupported_lb(self, *args: object, **kwargs: object) -> Never:
        raise NotImplementedError("this target only supports queue-based endpoints")

    lb_base = _unsupported_lb
    lb_request = _unsupported_lb
    lb_stream = _unsupported_lb
    lb_websocket = _unsupported_lb

    def lb_hold_started(self, endpoint_id: str, worker_id: str) -> None:
        pass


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


def _lb_headers(api_key: str, headers: LbHeaders | None) -> list[tuple[str, str]]:
    """`_headers` for LB requests, keeping repeated names and their order."""
    pairs = list(headers.items()) if isinstance(headers, Mapping) else list(headers or ())
    if not any(name.lower() == "authorization" for name, _ in pairs):
        pairs.insert(0, ("Authorization", f"Bearer {API_KEY}"))
    return [(name, value.replace(API_KEY, api_key)) for name, value in pairs if value != OMIT]


_LINE_END = re.compile(rb"\r\n?|\n")


def _arm_deadline(
    response: httpx.Response, budget: float, expired: threading.Event
) -> threading.Timer | None:
    """Start a timer that shuts the response's socket down after `budget` seconds."""
    stream = response.extensions.get("network_stream")
    sock = stream.get_extra_info("socket") if stream is not None else None
    if sock is None:
        return None

    def fire() -> None:
        expired.set()
        with suppress(OSError):
            sock.shutdown(socket.SHUT_RDWR)

    timer = threading.Timer(budget, fire)
    timer.daemon = True
    timer.start()
    return timer


def _capture(
    client: httpx.Client,
    method: str,
    path: str,
    *,
    json: object | None,
    headers: dict[str, str] | list[tuple[str, str]],
    max_s: float,
    max_bytes: int,
    stop_after_first_event: bool,
    lb: bool = False,
) -> Capture:
    if not math.isfinite(max_s) or max_s <= 0 or max_bytes <= 0:
        raise ValueError("stream limits must be positive and finite")
    start = time.monotonic()
    with client.stream(
        method,
        path,
        json=json,
        headers=headers,
        timeout=max_s,
        follow_redirects=False if lb else client.follow_redirects,
    ) as response:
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
        binary = lb and content_type == "application/octet-stream"
        # httpx timeouts apply per I/O operation, so a stalled body could outlast max_s.
        # The watchdog shuts the socket at the deadline to unblock the read.
        expired = threading.Event()
        watchdog = _arm_deadline(response, max_s - header_time, expired)
        try:
            for chunk in response.iter_bytes():
                elapsed = time.monotonic() - start
                if elapsed >= max_s:
                    capture.cut_short = True
                    break
                chunk = chunk[:remaining]
                remaining -= len(chunk)
                capture.bytes_received += len(chunk)
                if binary:
                    if remaining == 0:
                        capture.cut_short = True
                        break
                    continue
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
        except httpx.RequestError as exc:
            if not (expired.is_set() or lb or isinstance(exc, httpx.ReadTimeout)):
                raise
            capture.cut_short = True
        finally:
            if watchdog is not None:
                watchdog.cancel()
        if expired.is_set():
            capture.cut_short = True
        capture.elapsed_ms = round((time.monotonic() - start) * 1000)
        return capture


def _transport_failure(error: httpx.RequestError) -> TransportFailure:
    if isinstance(error, httpx.TimeoutException):
        return TransportFailure("timeout")
    if isinstance(error, httpx.ConnectError):
        cause = error.__cause__
        while cause is not None:
            if isinstance(cause, socket.gaierror):
                return TransportFailure("dns")
            # httpcore may suppress the original socket error with "raise ... from None".
            cause = cause.__cause__ or cause.__context__
        return TransportFailure("connect")
    return TransportFailure("protocol")


class _LbTransports(ABC):
    _api_key: str

    @abstractmethod
    def lb_base(self, endpoint_id: str) -> str: ...

    def lb_hold_started(self, endpoint_id: str, worker_id: str) -> None:
        """No barrier: the scenario relies on the hold's head start alone."""
        return

    @contextmanager
    def _lb_client(self) -> Generator[httpx.Client]:
        with httpx.Client(trust_env=False) as client:
            yield client

    def _lb_url(self, endpoint_id: str, path: str) -> str:
        return self.lb_base(endpoint_id).rstrip("/") + "/" + path.lstrip("/")

    def lb_request(
        self,
        endpoint_id: str,
        method: str,
        path: str,
        *,
        headers: LbHeaders | None = None,
        content: bytes | Iterator[bytes] | None = None,
        timeout_s: float = TIMEOUT_S,
    ) -> httpx.Response | TransportFailure:
        with self._lb_client() as client:
            try:
                return client.request(
                    method,
                    self._lb_url(endpoint_id, path),
                    headers=_lb_headers(self._api_key, headers),
                    content=content,
                    timeout=timeout_s,
                    follow_redirects=False,
                )
            except httpx.RequestError as exc:
                return _transport_failure(exc)

    def lb_stream(
        self,
        endpoint_id: str,
        method: str,
        path: str,
        *,
        headers: LbHeaders | None = None,
        max_s: float,
        max_bytes: int,
    ) -> Capture | TransportFailure:
        with self._lb_client() as client:
            try:
                return _capture(
                    client,
                    method,
                    self._lb_url(endpoint_id, path),
                    json=None,
                    headers=_lb_headers(self._api_key, headers),
                    max_s=max_s,
                    max_bytes=max_bytes,
                    stop_after_first_event=False,
                    lb=True,
                )
            except httpx.RequestError as exc:
                return _transport_failure(exc)

    def lb_websocket(
        self,
        endpoint_id: str,
        path: str,
        *,
        headers: LbHeaders | None = None,
        subprotocols: Sequence[str] = (),
        send: Sequence[str | bytes] = (),
        idle_s: float = 0,
        max_s: float,
    ) -> WsCapture:
        if not math.isfinite(max_s) or max_s <= 0:
            raise ValueError("WebSocket time limit must be positive and finite")
        url = self._lb_url(endpoint_id, path)
        uri = "ws" + url.removeprefix("http")
        capture = WsCapture(False, None, None, [], None, "none", 0)
        start = time.monotonic()
        deadline = start + max_s

        def remaining() -> float:
            return max(0, deadline - time.monotonic())

        def record(message: str | bytes) -> None:
            kind = "text" if isinstance(message, str) else "binary"
            capture.received.append((round((time.monotonic() - start) * 1000), kind, len(message)))

        connection = connect(
            uri,
            additional_headers=_lb_headers(self._api_key, headers),
            subprotocols=[Subprotocol(value) for value in subprotocols] or None,
            proxy=None,
            open_timeout=remaining(),
            close_timeout=min(1, max_s),
            legacy=False,
        )
        # Preserve the HTTP refusal, including redirects, without sending another handshake.
        connection.process_redirect = lambda exc: exc
        try:
            with connection as ws:
                capture.accepted = True
                capture.handshake_status = 101
                capture.subprotocol = ws.subprotocol
                capture.closed_by = "client"
                capture.close_code = 1000
                try:
                    for message in send:
                        if remaining() == 0:
                            break
                        ws.send(message)
                        record(ws.recv(timeout=remaining()))
                    # Leave a short window for a server close sent immediately after an echo.
                    observe_until = min(deadline, time.monotonic() + max(idle_s, 0.1))
                    while (wait := observe_until - time.monotonic()) > 0:
                        record(ws.recv(timeout=wait))
                except TimeoutError:
                    pass
                except ConnectionClosed as exc:
                    capture.closed_by = "server"
                    capture.close_code = exc.rcvd.code if exc.rcvd is not None else None
                finally:
                    ws.close_timeout = min(1, remaining())
        except InvalidStatus as exc:
            capture.handshake_status = exc.response.status_code
        except InvalidHandshake:
            capture.transport = "protocol"
        except socket.gaierror:
            capture.transport = "dns"
        except TimeoutError:
            capture.transport = "timeout"
        except OSError:
            capture.transport = "connect"
        capture.elapsed_ms = round((time.monotonic() - start) * 1000)
        return capture


class RealTarget(_LbTransports):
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

    def lb_base(self, endpoint_id: str) -> str:
        if not re.fullmatch(r"[a-z0-9]{6,32}", endpoint_id):
            raise ValueError("invalid load-balanced endpoint id")
        return f"https://{endpoint_id}.api.runpod.ai"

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


class EmulatorTarget(_LbTransports):
    """An emulator: both APIs on the client's one base URL."""

    name = "emulator"

    def __init__(self, client: httpx.Client, api_key: str = "conformance") -> None:
        # Starlette's TestClient is an httpx.Client.
        self._client = client
        self._api_key = api_key

    def lb_base(self, endpoint_id: str) -> str:
        return f"{str(self._client.base_url).rstrip('/')}/_lb/v1/{endpoint_id}"

    @contextmanager
    def _lb_client(self) -> Generator[httpx.Client]:
        yield self._client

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

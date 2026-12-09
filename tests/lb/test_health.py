"""Worker health responses, generation checks and the real-thread poller."""

import contextlib
import socket
import threading
import time
from collections.abc import Generator

import httpx
import pytest

from serverless_emulator.app import EmulatorState
from serverless_emulator.lb.health import HealthPoller, LbTimings, probe_health
from serverless_emulator.lb.workers import Health, LbWorker, health_from_status
from tests.jobs.test_routes import Background, wait_until


def state_with_endpoints(*endpoint_ids: str) -> EmulatorState:
    state = EmulatorState()
    with state.store.lock:
        for endpoint_id in endpoint_ids:
            state.store.endpoints[endpoint_id] = {
                "type": "LOAD_BALANCER",
                "workers": {"max": 3},
            }
    return state


def current(state: EmulatorState, endpoint_id: str = "endpoint") -> LbWorker:
    worker = state.lb.get(endpoint_id, "worker")
    assert worker is not None
    return worker


def worker(*, ever_ready: bool = False) -> LbWorker:
    return LbWorker(
        endpoint_id="endpoint",
        worker_id="worker",
        url="http://worker",
        health_url="http://worker/ping",
        max_concurrency=None,
        generation=1,
        order=1,
        health="unhealthy",
        ever_ready=ever_ready,
        in_flight=0,
    )


def client_for(
    status: int = 200,
    error: type[httpx.ConnectError] | type[httpx.ReadTimeout] | None = None,
) -> httpx.Client:
    def handler(request: httpx.Request) -> httpx.Response:
        if error is not None:
            raise error("health failed", request=request)
        return httpx.Response(status)

    return httpx.Client(transport=httpx.MockTransport(handler))


@pytest.mark.parametrize(
    ("status", "ever_ready", "expected"),
    [
        (200, False, "ready"),
        (204, False, "initializing"),
        (503, False, "unhealthy"),
        (200, True, "ready"),
        (204, True, "ready"),
        (503, True, "ready"),
        (None, False, "unhealthy"),
        (None, True, "unhealthy"),
    ],
)
def test_health_from_status(status: int | None, ever_ready: bool, expected: Health) -> None:
    assert health_from_status(status, ever_ready) == expected


@pytest.mark.parametrize("status", [200, 204, 503])
def test_probe_health_returns_status(status: int) -> None:
    with client_for(status) as client:
        assert probe_health(client, worker(), 0.1) == status


@pytest.mark.parametrize("error", [httpx.ConnectError, httpx.ReadTimeout])
def test_probe_health_transport_failure(
    error: type[httpx.ConnectError] | type[httpx.ReadTimeout],
) -> None:
    with client_for(error=error) as client:
        assert probe_health(client, worker(), 0.1) is None


@contextlib.contextmanager
def _headers_then_hang(*, stream: bool) -> Generator[str]:
    """A loopback worker that sends 200 headers, then streams forever or stalls.

    Yields its health URL; on exit it stops, closing the connection.
    """
    stop = threading.Event()
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    listener.settimeout(0.1)
    port = listener.getsockname()[1]

    def serve() -> None:
        while not stop.is_set():
            try:
                connection, _ = listener.accept()
            except TimeoutError:
                continue
            with connection:
                connection.recv(65536)
                connection.sendall(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n"
                    b"Transfer-Encoding: chunked\r\n\r\n"
                )
                while not stop.wait(0.01):
                    if stream:
                        try:
                            connection.sendall(b"5\r\nhello\r\n")
                        except OSError:
                            break  # the probe closed the connection

    server = threading.Thread(target=serve, daemon=True)
    server.start()
    try:
        yield f"http://127.0.0.1:{port}/ping"
    finally:
        stop.set()
        server.join(5)
        listener.close()


@pytest.mark.parametrize("stream", [True, False], ids=["streams-forever", "stalls"])
def test_probe_health_reads_status_without_the_body(stream: bool) -> None:
    with (
        _headers_then_hang(stream=stream) as health_url,
        httpx.Client(trust_env=False) as client,
    ):
        probed = worker()
        probed.health_url = health_url
        started = time.monotonic()
        probe = Background(lambda: probe_health(client, probed, 3.0))
        assert probe.join(timeout_s=2.0) == 200
        assert time.monotonic() - started < 1.0


def test_apply_health_ignores_stale_generation_and_unknown_worker() -> None:
    state = state_with_endpoints("endpoint")
    registered = state.lb.register("endpoint", "worker", "http://worker", None, None)
    state.lb.apply_health("endpoint", "worker", registered.generation, 200)
    assert current(state).health == "ready"
    assert current(state).ever_ready is True

    state.lb.apply_health("endpoint", "worker", registered.generation - 1, None)
    state.lb.apply_health("endpoint", "missing", registered.generation, None)
    state.lb.apply_health("missing", "worker", registered.generation, None)
    assert current(state).health == "ready"

    replacement = state.lb.register("endpoint", "worker", "http://new", None, None)
    state.lb.apply_health("endpoint", "worker", registered.generation, None)
    assert current(state).health == "unhealthy"
    assert current(state).ever_ready is False
    state.lb.apply_health("endpoint", "worker", replacement.generation, 200)
    assert current(state).health == "ready"
    assert current(state).ever_ready is True


def test_late_non_200_after_a_200_in_the_same_generation_stays_ready() -> None:
    """Probe A starts before probe B's 200; A's 503 arrives after it."""
    state = state_with_endpoints("endpoint")
    registered = state.lb.register("endpoint", "worker", "http://worker", None, None)
    generation = registered.generation
    assert registered.ever_ready is False  # what probe A saw when it started
    state.lb.apply_health("endpoint", "worker", generation, 200)  # probe B
    state.lb.apply_health("endpoint", "worker", generation, 503)  # probe A, late
    assert current(state).health == "ready"
    state.lb.apply_health("endpoint", "worker", generation, 204)
    assert current(state).health == "ready"
    state.lb.apply_health("endpoint", "worker", generation, None)
    assert current(state).health == "unhealthy"


def test_register_remove_list_and_snapshot() -> None:
    state = state_with_endpoints("endpoint", "other")
    second = state.lb.register("endpoint", "second", "http://second", None, None)
    first = state.lb.register("endpoint", "first", "http://first", None, None)
    other = state.lb.register("other", "other", "http://other", None, None)
    assert [item.worker_id for item in state.lb.list("endpoint")] == ["second", "first"]
    assert [item.worker_id for item in state.lb.snapshot()] == ["second", "first", "other"]
    assert state.lb.get("endpoint", "first") == first
    assert state.lb.get("endpoint", "first") is not first
    assert state.lb.remove("endpoint", "second") is True
    assert state.lb.remove("endpoint", "second") is False
    assert state.lb.get("endpoint", "second") is None
    assert second.order < first.order < other.order


def test_poller_marks_worker_ready_and_stops() -> None:
    state = state_with_endpoints("endpoint")
    state.lb.register("endpoint", "worker", "http://worker", None, None)

    def factory() -> httpx.Client:
        return client_for(200)

    state.lb.client_factory = factory
    poller = HealthPoller(state.lb, LbTimings(health_interval_s=0.05, health_timeout_s=0.1))
    thread = None
    poller.start()
    try:
        thread = poller._thread
        assert thread is not None
        assert thread.daemon
        wait_until(
            lambda: (
                (current := state.lb.get("endpoint", "worker")) is not None
                and current.health == "ready"
            ),
            timeout_s=2.0,
        )
    finally:
        poller.stop()
    assert thread is not None
    assert not thread.is_alive()
    poller.stop()  # shutdown is idempotent


@pytest.mark.parametrize("failing", ["snapshot", "apply"])
def test_poller_logs_an_error_and_keeps_polling(
    failing: str, caplog: pytest.LogCaptureFixture
) -> None:
    state = state_with_endpoints("endpoint")
    state.lb.register("endpoint", "worker", "http://worker", None, None)
    state.lb.client_factory = lambda: client_for(200)
    real = getattr(state.lb, "snapshot" if failing == "snapshot" else "apply_health")
    raised: list[bool] = []

    def flaky(*args: object, **kwargs: object) -> object:
        if not raised:
            raised.append(True)
            raise RuntimeError("boom")
        return real(*args, **kwargs)

    setattr(state.lb, "snapshot" if failing == "snapshot" else "apply_health", flaky)
    poller = HealthPoller(state.lb, LbTimings(health_interval_s=0.05, health_timeout_s=0.1))
    with caplog.at_level("ERROR", logger="serverless_emulator.lb.health"):
        poller.start()
        try:
            wait_until(
                lambda: (
                    (current := state.lb.get("endpoint", "worker")) is not None
                    and current.health == "ready"
                ),
                timeout_s=2.0,
            )
        finally:
            poller.stop()
    assert raised
    assert any(record.exc_info for record in caplog.records)

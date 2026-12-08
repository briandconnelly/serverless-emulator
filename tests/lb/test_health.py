"""Worker health responses, generation checks and the real-thread poller."""

import httpx
import pytest

from serverless_emulator.app import EmulatorState
from serverless_emulator.lb.health import HealthPoller, LbTimings, check_health
from serverless_emulator.lb.workers import Health, LbWorker
from tests.jobs.test_routes import wait_until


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
        (503, True, "ready"),
    ],
)
def test_check_health_status(status: int, ever_ready: bool, expected: Health) -> None:
    with client_for(status) as client:
        assert check_health(client, worker(ever_ready=ever_ready), 0.1) == expected


@pytest.mark.parametrize("error", [httpx.ConnectError, httpx.ReadTimeout])
def test_check_health_transport_failure(
    error: type[httpx.ConnectError] | type[httpx.ReadTimeout],
) -> None:
    with client_for(error=error) as client:
        assert check_health(client, worker(), 0.1) == "unhealthy"


def test_apply_health_ignores_stale_generation_and_unknown_worker() -> None:
    state = EmulatorState()
    registered = state.lb.register("endpoint", "worker", "http://worker", None, None)
    state.lb.apply_health("endpoint", "worker", registered.generation, "ready")
    assert registered.health == "ready"
    assert registered.ever_ready is True

    state.lb.apply_health("endpoint", "worker", registered.generation - 1, "unhealthy")
    state.lb.apply_health("endpoint", "missing", registered.generation, "unhealthy")
    state.lb.apply_health("missing", "worker", registered.generation, "unhealthy")
    assert registered.health == "ready"

    replacement = state.lb.register("endpoint", "worker", "http://new", None, None)
    state.lb.apply_health("endpoint", "worker", registered.generation, "unhealthy")
    assert replacement.health == "unhealthy"
    assert replacement.ever_ready is False
    state.lb.apply_health("endpoint", "worker", replacement.generation, "ready")
    assert replacement.health == "ready"
    assert replacement.ever_ready is True


def test_register_remove_list_and_snapshot() -> None:
    state = EmulatorState()
    second = state.lb.register("endpoint", "second", "http://second", None, None)
    first = state.lb.register("endpoint", "first", "http://first", None, None)
    other = state.lb.register("other", "other", "http://other", None, None)
    assert [item.worker_id for item in state.lb.list("endpoint")] == ["second", "first"]
    assert [item.worker_id for item in state.lb.snapshot()] == ["second", "first", "other"]
    assert state.lb.get("endpoint", "first") is first
    assert state.lb.remove("endpoint", "second") is True
    assert state.lb.remove("endpoint", "second") is False
    assert state.lb.get("endpoint", "second") is None
    assert second.order < first.order < other.order


def test_poller_marks_worker_ready_and_stops() -> None:
    state = EmulatorState()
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

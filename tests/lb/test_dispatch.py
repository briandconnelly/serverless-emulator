"""Dispatch of load-balanced requests to workers and scripted behaviors."""

import asyncio
import collections
import dataclasses

import pytest
from fastapi.testclient import TestClient

from serverless_emulator.app import EmulatorState, create_api_app, create_control_app
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.errors import ProblemError
from serverless_emulator.lb.behaviors import LbBehavior
from serverless_emulator.lb.dispatch import Ending, Lease
from serverless_emulator.lb.health import LbTimings
from serverless_emulator.spec import Spec
from tests.jobs.test_routes import ENDPOINT_BODY, LB_ENDPOINT_BODY

AUTH = {"Authorization": "Bearer test"}
V1 = "/_emulator/v1"


@dataclasses.dataclass
class Rig:
    state: EmulatorState
    api: TestClient
    control: TestClient
    endpoint_id: str


def make_rig(spec: Spec, *, workers_max: int = 3, timeout_ms: int = 330_000) -> Rig:
    config = EmulatorConfig(clock="manual", control_token="secret")
    state = EmulatorState(spec=spec, lb_timings=LbTimings(processing_timeout_ms=timeout_ms))
    api = TestClient(create_api_app(config, state), headers=AUTH)
    body = {**LB_ENDPOINT_BODY, "workers": {"max": workers_max}}
    created = api.post("/v2/serverless", json=body)
    assert created.status_code == 201, created.text
    control = TestClient(
        create_control_app(config, state),
        headers={"X-Emulator-Control-Token": "secret"},
    )
    return Rig(state, api, control, created.json()["id"])


def register(
    rig: Rig,
    worker_id: str = "worker-1",
    *,
    max_concurrency: int | None = None,
    ready: bool = True,
) -> int:
    worker = rig.state.lb.register(
        rig.endpoint_id, worker_id, f"http://{worker_id}", None, max_concurrency
    )
    if ready:
        rig.state.lb.apply_health(rig.endpoint_id, worker_id, worker.generation, 200)
    return worker.generation


def in_flight(rig: Rig, worker_id: str = "worker-1") -> int:
    worker = rig.state.lb.get(rig.endpoint_id, worker_id)
    assert worker is not None
    return worker.in_flight


async def settle() -> None:
    await asyncio.sleep(0)


def test_waits_then_gets_worker_when_ready(spec: Spec) -> None:
    rig = make_rig(spec)
    generation = register(rig, ready=False)

    async def main() -> None:
        loop = asyncio.get_running_loop()
        future = rig.state.lb.acquire(rig.endpoint_id, loop)
        assert rig.state.lb.pending() == 1
        await settle()
        assert not future.done()
        rig.state.lb.apply_health(rig.endpoint_id, "worker-1", generation, 200)
        outcome = await future
        assert isinstance(outcome, Lease)
        assert outcome.worker is not None
        assert outcome.worker.worker_id == "worker-1"
        assert outcome.generation == generation
        assert outcome.worker is not rig.state.lb.get(rig.endpoint_id, "worker-1")
        assert in_flight(rig) == 1
        assert rig.state.lb.pending() == 0
        rig.state.lb.release(outcome)

    asyncio.run(main())


def test_fewest_in_flight_wins_ties_by_order(spec: Spec) -> None:
    rig = make_rig(spec)
    for worker_id in ("first", "second", "third"):
        register(rig, worker_id)

    async def main() -> None:
        loop = asyncio.get_running_loop()
        leases = [await rig.state.lb.acquire(rig.endpoint_id, loop) for _ in range(4)]
        worker_ids = []
        for lease in leases:
            assert isinstance(lease, Lease)
            assert lease.worker is not None
            worker_ids.append(lease.worker.worker_id)
            rig.state.lb.release(lease)
        assert worker_ids == ["first", "second", "third", "first"]

    asyncio.run(main())


def test_workers_max_limits_active_workers(spec: Spec) -> None:
    rig = make_rig(spec, workers_max=1)
    register(rig, "first", max_concurrency=2)
    register(rig, "second")

    async def main() -> None:
        loop = asyncio.get_running_loop()
        first = await rig.state.lb.acquire(rig.endpoint_id, loop)
        second = await rig.state.lb.acquire(rig.endpoint_id, loop)
        waiting = rig.state.lb.acquire(rig.endpoint_id, loop)
        await settle()
        assert isinstance(first, Lease)
        assert isinstance(second, Lease)
        assert first.worker is not None and second.worker is not None
        assert first.worker.worker_id == second.worker.worker_id == "first"
        assert not waiting.done()
        assert in_flight(rig, "second") == 0
        rig.state.lb.release(first)
        third = await waiting
        assert isinstance(third, Lease) and third.worker is not None
        assert third.worker.worker_id == "first"
        rig.state.lb.release(second)
        rig.state.lb.release(third)

    asyncio.run(main())


def test_max_concurrency_makes_worker_busy_and_release_frees_it(spec: Spec) -> None:
    rig = make_rig(spec)
    register(rig, max_concurrency=1)

    async def main() -> None:
        loop = asyncio.get_running_loop()
        first = await rig.state.lb.acquire(rig.endpoint_id, loop)
        waiting = rig.state.lb.acquire(rig.endpoint_id, loop)
        await settle()
        assert isinstance(first, Lease)
        assert not waiting.done()
        assert rig.state.lb.pending() == 1
        rig.state.lb.release(first)
        second = await waiting
        assert isinstance(second, Lease)
        assert in_flight(rig) == 1
        rig.state.lb.release(second)
        assert in_flight(rig) == 0

    asyncio.run(main())


def test_cancelled_waiter_leaves_pending(spec: Spec) -> None:
    rig = make_rig(spec)

    async def main() -> None:
        future = rig.state.lb.acquire(rig.endpoint_id, asyncio.get_running_loop())
        assert rig.state.lb.pending() == 1
        future.cancel()
        await settle()
        assert rig.state.lb.pending() == 0

    asyncio.run(main())


def test_reregistered_worker_releases_once(spec: Spec) -> None:
    rig = make_rig(spec)
    old_generation = register(rig)

    async def main() -> None:
        outcome = await rig.state.lb.acquire(rig.endpoint_id, asyncio.get_running_loop())
        assert isinstance(outcome, Lease)
        assert outcome.generation == old_generation
        new_generation = register(rig, ready=False)
        assert new_generation != old_generation
        assert in_flight(rig) == 0
        rig.state.lb.release(outcome)
        rig.state.lb.release(outcome)
        assert in_flight(rig) == 0

    asyncio.run(main())


def test_pause_ends_waiters_with_409(spec: Spec) -> None:
    rig = make_rig(spec)

    async def main() -> None:
        future = rig.state.lb.acquire(rig.endpoint_id, asyncio.get_running_loop())
        response = rig.api.patch(f"/v2/serverless/{rig.endpoint_id}", json={"workers": {"max": 0}})
        assert response.status_code == 200, response.text
        assert await future == Ending(
            409,
            "Conflict",
            "The endpoint is paused: its workers.max is 0.",
            "ENDPOINT_PAUSED",
        )
        assert rig.state.lb.pending() == 0

    asyncio.run(main())


def test_delete_ends_waiters_with_404(spec: Spec) -> None:
    rig = make_rig(spec)
    register(rig, ready=False)
    rig.state.lb.set_default_behavior(rig.endpoint_id, LbBehavior(worker="external"))
    rig.state.lb.queue_behaviors(rig.endpoint_id, [LbBehavior(delayMs=100)])

    async def main() -> None:
        loop = asyncio.get_running_loop()
        scripted = rig.state.lb.acquire(rig.endpoint_id, loop)
        external = rig.state.lb.acquire(rig.endpoint_id, loop)
        assert rig.state.lb.pending() == 2
        response = rig.api.delete(f"/v2/serverless/{rig.endpoint_id}")
        assert response.status_code == 204, response.text
        expected = Ending(404, "Not Found", "endpoint not found")
        assert await scripted == expected
        assert await external == expected
        assert rig.state.lb.pending() == 0
        assert rig.state.lb.list(rig.endpoint_id) == []

    asyncio.run(main())


def test_reset_and_shutdown_end_waiters_with_503(spec: Spec) -> None:
    rig = make_rig(spec)

    async def main() -> None:
        loop = asyncio.get_running_loop()
        reset = rig.state.lb.acquire(rig.endpoint_id, loop)
        rig.state.lb.reset()
        assert await reset == Ending(503, "Service Unavailable", "The emulator was reset.")

        shutting_down = rig.state.lb.acquire(rig.endpoint_id, loop)
        rig.state.lb.shutdown()
        expected = Ending(503, "Service Unavailable", "The emulator is shutting down.")
        assert await shutting_down == expected
        assert await rig.state.lb.acquire(rig.endpoint_id, loop) == expected
        assert rig.state.lb.pending() == 0

    asyncio.run(main())


def test_acquire_on_paused_or_missing_endpoint(spec: Spec) -> None:
    paused = make_rig(spec, workers_max=0)
    missing = make_rig(spec)
    queue = missing.api.post("/v2/serverless", json={**ENDPOINT_BODY, "name": "queue"})
    assert queue.status_code == 201, queue.text

    async def main() -> None:
        loop = asyncio.get_running_loop()
        expected_missing = Ending(404, "Not Found", "endpoint not found")
        assert await paused.state.lb.acquire(paused.endpoint_id, loop) == Ending(
            409,
            "Conflict",
            "The endpoint is paused: its workers.max is 0.",
            "ENDPOINT_PAUSED",
        )
        assert await missing.state.lb.acquire("missing", loop) == expected_missing
        assert await missing.state.lb.acquire(queue.json()["id"], loop) == expected_missing

    asyncio.run(main())


def test_one_shot_before_default_before_external(spec: Spec) -> None:
    rig = make_rig(spec)
    register(rig)
    rig.state.lb.set_default_behavior(rig.endpoint_id, LbBehavior(body="default"))
    rig.state.lb.queue_behaviors(rig.endpoint_id, [LbBehavior(body="one-shot")])

    async def main() -> None:
        loop = asyncio.get_running_loop()
        one_shot = await rig.state.lb.acquire(rig.endpoint_id, loop)
        default = await rig.state.lb.acquire(rig.endpoint_id, loop)
        assert isinstance(one_shot, Lease) and one_shot.behavior is not None
        assert isinstance(default, Lease) and default.behavior is not None
        assert one_shot.behavior.body == "one-shot"
        assert default.behavior.body == "default"
        rig.state.lb.clear_default_behavior(rig.endpoint_id)
        external = await rig.state.lb.acquire(rig.endpoint_id, loop)
        assert isinstance(external, Lease) and external.worker is not None
        rig.state.lb.release(external)

    asyncio.run(main())


def test_scripted_delay_fires_on_advance(spec: Spec) -> None:
    rig = make_rig(spec)
    rig.state.lb.set_default_behavior(rig.endpoint_id, LbBehavior(delayMs=100, body="done"))

    async def main() -> None:
        future = rig.state.lb.acquire(rig.endpoint_id, asyncio.get_running_loop())
        assert rig.state.lb.pending() == 1
        rig.state.scheduler.advance(99)
        await settle()
        assert not future.done()
        assert rig.state.lb.pending() == 1
        rig.state.scheduler.advance(1)
        await settle()
        assert future.done()
        outcome = future.result()
        assert isinstance(outcome, Lease) and outcome.behavior is not None
        assert outcome.behavior.body == "done"
        assert rig.state.lb.pending() == 0

    asyncio.run(main())


def test_scripted_delay_past_timeout_answers_504_at_timeout(spec: Spec) -> None:
    rig = make_rig(spec, timeout_ms=100)
    rig.state.lb.set_default_behavior(rig.endpoint_id, LbBehavior(delayMs=101))

    async def main() -> None:
        future = rig.state.lb.acquire(rig.endpoint_id, asyncio.get_running_loop())
        rig.state.scheduler.advance(99)
        await settle()
        assert not future.done()
        rig.state.scheduler.advance(1)
        assert await future == Ending(504, "Gateway Timeout", "The worker did not respond in time.")
        assert rig.state.lb.pending() == 0
        rig.state.scheduler.advance(1_000)
        assert rig.state.lb.pending() == 0

    asyncio.run(main())


def test_lease_reaching_cancelled_future_is_released(spec: Spec) -> None:
    rig = make_rig(spec)
    register(rig, max_concurrency=1)

    async def main() -> None:
        loop = asyncio.get_running_loop()
        future = rig.state.lb.acquire(rig.endpoint_id, loop)
        future.cancel()
        await settle()
        await settle()
        assert in_flight(rig) == 0
        replacement = await rig.state.lb.acquire(rig.endpoint_id, loop)
        assert isinstance(replacement, Lease)
        rig.state.lb.release(replacement)
        assert in_flight(rig) == 0

    asyncio.run(main())


def test_registration_on_a_deleted_endpoint_is_refused(spec: Spec) -> None:
    rig = make_rig(spec)
    assert rig.api.delete(f"/v2/serverless/{rig.endpoint_id}").status_code == 204
    with pytest.raises(ProblemError) as caught:
        rig.state.lb.register(rig.endpoint_id, "worker", "http://worker", None, None)
    assert caught.value.status == 404


class _ScanCountingDeque(collections.deque[int]):
    """A waiter queue that counts O(N) scans (membership tests and `remove`)."""

    scans = 0

    def __contains__(self, value: object) -> bool:
        type(self).scans += 1
        return super().__contains__(value)

    def remove(self, value: int) -> None:
        type(self).scans += 1
        super().remove(value)


def test_large_backlog_drains_without_queue_scans(spec: Spec) -> None:
    rig = make_rig(spec)
    generation = register(rig, ready=False)
    count = 2000

    async def main() -> None:
        loop = asyncio.get_running_loop()
        futures = [rig.state.lb.acquire(rig.endpoint_id, loop) for _ in range(count)]
        # A cancelled waiter in the backlog is skipped, as a client that left.
        futures[10].cancel()
        await settle()
        assert rig.state.lb.pending() == count - 1
        with rig.state.scheduler.lock:
            queued = rig.state.lb._external_waiters[rig.endpoint_id]
            rig.state.lb._external_waiters[rig.endpoint_id] = _ScanCountingDeque(queued)
        _ScanCountingDeque.scans = 0
        rig.state.lb.apply_health(rig.endpoint_id, "worker-1", generation, 200)
        assert _ScanCountingDeque.scans == 0
        outcomes = [await future for i, future in enumerate(futures) if i != 10]
        assert all(
            isinstance(outcome, Lease) and outcome.worker is not None for outcome in outcomes
        )
        assert rig.state.lb.pending() == 0
        assert in_flight(rig) == count - 1
        for outcome in outcomes:
            assert isinstance(outcome, Lease)
            rig.state.lb.release(outcome)
        assert in_flight(rig) == 0

    asyncio.run(main())

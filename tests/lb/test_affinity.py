"""Worker affinity: soft and strict routing by `X-Runpod-Worker-Id`."""

import asyncio

import pytest

from serverless_emulator.lb.affinity import Affinity, parse_affinity
from serverless_emulator.lb.behaviors import LbBehavior
from serverless_emulator.lb.dispatch import (
    AFFINITY_TIMEOUT,
    AFFINITY_WORKER_GONE,
    ENDPOINT_GONE,
    PAUSED,
    PROCESSING_TIMEOUT,
    Ending,
    Lease,
)
from serverless_emulator.lb.log import ending_outcome
from serverless_emulator.spec import Spec
from tests.lb.test_dispatch import Rig, in_flight, make_rig, register, settle

SOFT_2 = Affinity("soft", "worker-2")


def _strict(worker_id: str) -> Affinity:
    return Affinity("strict", worker_id)


def _two_ready(spec: Spec, *, max_concurrency: int | None = None) -> Rig:
    """Two ready workers; `max_concurrency` applies to `worker-1`."""
    rig = make_rig(spec)
    register(rig, "worker-1", max_concurrency=max_concurrency)
    register(rig, "worker-2")
    return rig


def _worker_id(outcome: Lease | Ending) -> str:
    assert isinstance(outcome, Lease) and outcome.worker is not None
    return outcome.worker.worker_id


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, None),
        ("", None),
        ("  ", None),
        ("w1", Affinity("soft", "w1")),
        ("strict w1", Affinity("strict", "w1")),
        ("STRICT  w1 ", Affinity("strict", "w1")),
        ("strict-resume w1", Affinity("strict", "w1")),
        ("strict", Affinity("soft", "strict")),
    ],
)
def test_parse_affinity(value: str | None, expected: Affinity | None) -> None:
    assert parse_affinity(value) == expected


def test_ending_outcomes() -> None:
    assert ending_outcome(PAUSED) == "rejected"
    assert ending_outcome(PROCESSING_TIMEOUT) == "timeout"
    assert ending_outcome(ENDPOINT_GONE) == "no_workers"
    assert ending_outcome(AFFINITY_WORKER_GONE) == "rejected"
    assert ending_outcome(AFFINITY_TIMEOUT) == "timeout"


def test_soft_prefers_named_worker(spec: Spec) -> None:
    rig = _two_ready(spec)

    async def main() -> None:
        lease = await rig.state.lb.acquire(rig.endpoint_id, asyncio.get_running_loop(), SOFT_2)
        assert _worker_id(lease) == "worker-2"
        assert isinstance(lease, Lease)
        rig.state.lb.release(lease)

    asyncio.run(main())


def test_soft_falls_back_when_named_busy_or_unknown(spec: Spec) -> None:
    rig = make_rig(spec)
    register(rig, "worker-1")
    register(rig, "worker-2", max_concurrency=1)

    async def main() -> None:
        loop = asyncio.get_running_loop()
        held = await rig.state.lb.acquire(rig.endpoint_id, loop, _strict("worker-2"))
        assert _worker_id(held) == "worker-2"
        busy = await rig.state.lb.acquire(rig.endpoint_id, loop, SOFT_2)
        assert _worker_id(busy) == "worker-1"
        unknown = await rig.state.lb.acquire(rig.endpoint_id, loop, Affinity("soft", "nobody"))
        assert _worker_id(unknown) == "worker-1"
        for lease in (held, busy, unknown):
            assert isinstance(lease, Lease)
            rig.state.lb.release(lease)

    asyncio.run(main())


def test_strict_unknown_is_404(spec: Spec) -> None:
    rig = _two_ready(spec)

    async def main() -> None:
        outcome = await rig.state.lb.acquire(
            rig.endpoint_id, asyncio.get_running_loop(), _strict("nobody")
        )
        assert outcome == AFFINITY_WORKER_GONE
        assert rig.state.lb.pending() == 0

    asyncio.run(main())


def test_strict_waits_for_busy_worker_then_served(spec: Spec) -> None:
    rig = _two_ready(spec, max_concurrency=1)

    async def main() -> None:
        loop = asyncio.get_running_loop()
        held = await rig.state.lb.acquire(rig.endpoint_id, loop)
        assert _worker_id(held) == "worker-1"
        assert isinstance(held, Lease)
        waiting = rig.state.lb.acquire(rig.endpoint_id, loop, _strict("worker-1"))
        await settle()
        assert not waiting.done()
        assert rig.state.lb.pending() == 1
        assert in_flight(rig, "worker-2") == 0
        rig.state.scheduler.advance(299_999)
        rig.state.lb.release(held)
        served = await waiting
        assert _worker_id(served) == "worker-1"
        assert isinstance(served, Lease)
        rig.state.scheduler.advance(1)
        assert rig.state.lb.pending() == 0
        rig.state.lb.release(served)

    asyncio.run(main())


def test_strict_times_out_at_300_s(spec: Spec) -> None:
    rig = _two_ready(spec, max_concurrency=1)

    async def main() -> None:
        loop = asyncio.get_running_loop()
        held = await rig.state.lb.acquire(rig.endpoint_id, loop)
        assert _worker_id(held) == "worker-1"
        waiting = rig.state.lb.acquire(rig.endpoint_id, loop, _strict("worker-1"))
        rig.state.scheduler.advance(299_999)
        await settle()
        assert not waiting.done()
        assert rig.state.lb.pending() == 1
        rig.state.scheduler.advance(1)
        await settle()
        assert waiting.done()
        assert waiting.result() == AFFINITY_TIMEOUT
        assert rig.state.lb.pending() == 0

    asyncio.run(main())


def test_strict_waiter_does_not_block_others(spec: Spec) -> None:
    rig = _two_ready(spec, max_concurrency=1)

    async def main() -> None:
        loop = asyncio.get_running_loop()
        held = await rig.state.lb.acquire(rig.endpoint_id, loop)
        assert _worker_id(held) == "worker-1"
        strict = rig.state.lb.acquire(rig.endpoint_id, loop, _strict("worker-1"))
        unpinned = rig.state.lb.acquire(rig.endpoint_id, loop)
        assert _worker_id(await unpinned) == "worker-2"
        assert not strict.done()
        strict.cancel()

    asyncio.run(main())


def test_strict_waits_for_unready_worker(spec: Spec) -> None:
    rig = make_rig(spec)
    generation = register(rig, "worker-1", ready=False)
    register(rig, "worker-2")

    async def main() -> None:
        waiting = rig.state.lb.acquire(
            rig.endpoint_id, asyncio.get_running_loop(), _strict("worker-1")
        )
        await settle()
        assert not waiting.done()
        rig.state.lb.apply_health(rig.endpoint_id, "worker-1", generation, 200)
        assert _worker_id(await waiting) == "worker-1"

    asyncio.run(main())


def test_strict_waits_for_inactive_worker(spec: Spec) -> None:
    rig = make_rig(spec, workers_max=1)
    register(rig, "worker-1")
    register(rig, "worker-2")

    async def main() -> None:
        waiting = rig.state.lb.acquire(
            rig.endpoint_id, asyncio.get_running_loop(), _strict("worker-2")
        )
        await settle()
        assert not waiting.done()
        response = rig.api.patch(f"/v2/serverless/{rig.endpoint_id}", json={"workers": {"max": 2}})
        assert response.status_code == 200, response.text
        assert _worker_id(await waiting) == "worker-2"

    asyncio.run(main())


def test_strict_waiter_ends_when_worker_removed(spec: Spec) -> None:
    rig = _two_ready(spec, max_concurrency=1)

    async def main() -> None:
        loop = asyncio.get_running_loop()
        held = await rig.state.lb.acquire(rig.endpoint_id, loop)
        assert _worker_id(held) == "worker-1"
        waiting = rig.state.lb.acquire(rig.endpoint_id, loop, _strict("worker-1"))
        await settle()
        assert not waiting.done()
        assert rig.state.lb.remove(rig.endpoint_id, "worker-1")
        await settle()
        assert waiting.done()  # at once, not at the deadline
        assert waiting.result() == AFFINITY_WORKER_GONE
        assert rig.state.lb.pending() == 0

    asyncio.run(main())


def test_strict_waiter_survives_reregistration(spec: Spec) -> None:
    rig = make_rig(spec)
    register(rig, "worker-1", ready=False)
    register(rig, "worker-2")
    register(rig, "worker-3", ready=False)

    async def main() -> None:
        loop = asyncio.get_running_loop()
        served = rig.state.lb.acquire(rig.endpoint_id, loop, _strict("worker-1"))
        expiring = rig.state.lb.acquire(rig.endpoint_id, loop, _strict("worker-3"))
        rig.state.scheduler.advance(100_000)
        generation = register(rig, "worker-1", ready=False)
        register(rig, "worker-3", ready=False)
        await settle()
        assert not served.done() and not expiring.done()
        rig.state.lb.apply_health(rig.endpoint_id, "worker-1", generation, 200)
        lease = await served
        assert _worker_id(lease) == "worker-1"
        assert isinstance(lease, Lease) and lease.generation == generation
        rig.state.scheduler.advance(199_999)
        await settle()
        assert not expiring.done()
        rig.state.scheduler.advance(1)
        await settle()
        assert expiring.done()
        assert expiring.result() == AFFINITY_TIMEOUT
        assert rig.state.lb.pending() == 0

    asyncio.run(main())


def test_cancelled_strict_waiter_timer_is_harmless(spec: Spec) -> None:
    rig = _two_ready(spec, max_concurrency=1)

    async def main() -> None:
        loop = asyncio.get_running_loop()
        held = await rig.state.lb.acquire(rig.endpoint_id, loop)
        assert _worker_id(held) == "worker-1"
        waiting = rig.state.lb.acquire(rig.endpoint_id, loop, _strict("worker-1"))
        assert rig.state.lb.pending() == 1
        waiting.cancel()
        await settle()
        assert rig.state.lb.pending() == 0
        rig.state.scheduler.advance(300_000)
        await settle()
        assert rig.state.lb.pending() == 0
        assert in_flight(rig, "worker-1") == 1

    asyncio.run(main())


def test_stale_release_after_reregistration(spec: Spec) -> None:
    rig = _two_ready(spec)

    async def main() -> None:
        lease = await rig.state.lb.acquire(
            rig.endpoint_id, asyncio.get_running_loop(), _strict("worker-1")
        )
        assert _worker_id(lease) == "worker-1"
        assert isinstance(lease, Lease)
        register(rig, "worker-1")
        rig.state.lb.release(lease)
        assert in_flight(rig, "worker-1") == 0

    asyncio.run(main())


def test_pause_ends_strict_waiters_with_409(spec: Spec) -> None:
    rig = _two_ready(spec, max_concurrency=1)

    async def main() -> None:
        loop = asyncio.get_running_loop()
        held = await rig.state.lb.acquire(rig.endpoint_id, loop)
        assert _worker_id(held) == "worker-1"
        waiting = rig.state.lb.acquire(rig.endpoint_id, loop, _strict("worker-1"))
        response = rig.api.patch(f"/v2/serverless/{rig.endpoint_id}", json={"workers": {"max": 0}})
        assert response.status_code == 200, response.text
        assert await waiting == PAUSED
        assert rig.state.lb.pending() == 0

    asyncio.run(main())


def test_scripted_behavior_ignores_affinity(spec: Spec) -> None:
    rig = _two_ready(spec)
    rig.state.lb.queue_behaviors(rig.endpoint_id, [LbBehavior(body="script")])

    async def main() -> None:
        outcome = await rig.state.lb.acquire(
            rig.endpoint_id, asyncio.get_running_loop(), _strict("nobody")
        )
        assert isinstance(outcome, Lease) and outcome.behavior is not None
        assert outcome.behavior.body == "script"

    asyncio.run(main())

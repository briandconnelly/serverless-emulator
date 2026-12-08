"""Scheduler support for the developer's own worker: take, result, stream and stop polls
(Plan 5, Task 2). Manual clock and `workers.max=1` unless stated."""

import asyncio

import pytest

from serverless_emulator.jobs.model import Behavior
from serverless_emulator.jobs.scheduler import DEFAULT_TTL_MS
from tests.jobs.test_scheduler import Env, make_env, status_of
from tests.jobs.test_scheduler_stream import chunks, run, settle

EXTERNAL = Behavior(worker="external")


@pytest.fixture
def env() -> Env:
    return make_env()


def submit(env: Env, behavior: Behavior = EXTERNAL, **body: object) -> str:
    env.behaviors.queue("e1", [behavior])
    return env.scheduler.submit("e1", {"input": {"n": 1}, **body}, sync=False)["id"]


async def take(
    env: Env, loop: asyncio.AbstractEventLoop, worker: str = "w1", size: int = 1
) -> list[dict]:
    """A take that must answer at once (no waiting in these tests)."""
    return await asyncio.wait_for(env.scheduler.take("e1", worker, size, loop), 1)


def record(env: Env, job_id: str) -> dict:
    return next(r for r in env.scheduler.snapshot("e1") if r["id"] == job_id)


def test_scripted_and_external_jobs_share_slots_in_order(env: Env) -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        external = submit(env)
        scripted = submit(env, Behavior(executionMs=100, output="s"))
        # No take is waiting: the external job stays ready and the scripted one goes on.
        assert status_of(env, external) == "IN_QUEUE"
        assert status_of(env, scripted) == "IN_PROGRESS"
        poll = env.scheduler.take("e1", "w1", 1, loop)
        await settle()
        assert not poll.done()  # the only slot is busy
        env.scheduler.advance(100)
        assert await asyncio.wait_for(poll, 1) == [{"id": external, "input": {"n": 1}}]
        assert status_of(env, external) == "IN_PROGRESS"
        assert record(env, external)["workerId"] == "w1"
        # The next scripted job waits for the external one's slot.
        later = submit(env, Behavior(output="later"))
        assert status_of(env, later) == "IN_QUEUE"
        env.scheduler.post_result("e1", "w1", external, {"output": "done"})
        assert status_of(env, external) == "COMPLETED"
        assert status_of(env, later) == "COMPLETED"

    run(main)


def test_the_older_ready_job_wins_a_freed_slot(env: Env) -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        blocker = submit(env, Behavior(executionMs=100))
        external = submit(env)
        scripted = submit(env, Behavior(executionMs=100))
        poll = env.scheduler.take("e1", "w1", 1, loop)
        env.scheduler.advance(100)
        assert status_of(env, blocker) == "COMPLETED"
        assert [job["id"] for job in await asyncio.wait_for(poll, 1)] == [external]
        assert status_of(env, scripted) == "IN_QUEUE"

    run(main)


def test_a_batch_take_respects_free_slots() -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env = make_env(workers_max=2)
        first, second, third = submit(env), submit(env), submit(env)
        assert [job["id"] for job in await take(env, loop, size=5)] == [first, second]
        assert status_of(env, third) == "IN_QUEUE"
        poll = env.scheduler.take("e1", "w2", 5, loop)
        await settle()
        assert not poll.done()
        env.scheduler.post_result("e1", "w1", first, {"output": 1})
        assert [job["id"] for job in await asyncio.wait_for(poll, 1)] == [third]
        assert record(env, third)["workerId"] == "w2"

    run(main)


def test_queue_delay_gates_takeability(env: Env) -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        job_id = submit(env, Behavior(worker="external", queueDelayMs=500))
        poll = env.scheduler.take("e1", "w1", 1, loop)
        env.scheduler.advance(499)
        await settle()
        assert not poll.done()
        env.scheduler.advance(1)
        assert [job["id"] for job in await asyncio.wait_for(poll, 1)] == [job_id]

    run(main)


@pytest.mark.parametrize("ending", ["result", "cancel", "timeout", "ttl"])
def test_a_freed_slot_goes_to_a_waiting_take_at_once(ending: str) -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env = make_env(timeout=60_000 if ending == "ttl" else 5_000)
        first = submit(env, policy={"ttl": 20_000})
        await take(env, loop)
        second = submit(env)
        poll = env.scheduler.take("e1", "w1", 1, loop)
        if ending == "result":
            env.scheduler.post_result("e1", "w1", first, {"output": None})
        elif ending == "cancel":
            env.scheduler.cancel("e1", first)
        elif ending == "timeout":
            env.scheduler.advance(5_000)
        else:
            env.scheduler.advance(20_000)
            assert record(env, first)["removed"] == {"atMs": 20_000, "reason": "ttl"}
        assert [job["id"] for job in await asyncio.wait_for(poll, 1)] == [second]

    run(main)


def test_result_versus_timeout_at_one_instant() -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env = make_env(timeout=5_000)
        job_id = submit(env)
        await take(env, loop)
        env.clock.set_ms(5_000)  # the timeout is due now but has not fired
        env.scheduler.post_result("e1", "w1", job_id, {"output": "in time"})
        assert env.scheduler.status("e1", job_id)["output"] == "in time"

    run(main)


@pytest.mark.parametrize(
    ("body", "status", "error"),
    [
        ({"output": {"a": 1}}, "COMPLETED", None),
        ({"output": None}, "COMPLETED", None),
        ({"error": "boom"}, "FAILED", "boom"),
        ({"error": {"error_type": "E", "error_message": "m"}}, "FAILED", None),
        ({"output": "partial", "error": "late"}, "FAILED", "late"),
        ({"output": 1, "error": ""}, "COMPLETED", None),
    ],
)
def test_result_mapping(env: Env, body: dict, status: str, error: str | None) -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        job_id = submit(env)
        await take(env, loop)
        env.scheduler.post_result("e1", "w1", job_id, body)
        shown = env.scheduler.status("e1", job_id)
        assert shown["status"] == status
        if status == "FAILED":
            expected = error if error is not None else '{"error_type": "E", "error_message": "m"}'
            assert shown["error"] == expected
            assert "output" not in shown
            assert record(env, job_id)["output"] == body.get("output")
        else:
            assert shown["output"] == body["output"]

    run(main)


def test_stop_pod_alone_ends_nothing_and_the_first_result_wins(env: Env) -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        job_id = submit(env)
        await take(env, loop)
        env.scheduler.post_result("e1", "w1", job_id, {"stopPod": True})
        assert status_of(env, job_id) == "IN_PROGRESS"
        env.scheduler.post_result("e1", "w1", job_id, {"output": "first"})
        env.scheduler.post_result("e1", "w1", job_id, {"error": "second"})
        assert env.scheduler.status("e1", job_id)["output"] == "first"

    run(main)


@pytest.mark.parametrize("ending", ["cancel", "timeout", "other worker"])
def test_posts_for_an_attempt_not_held_are_ignored(ending: str) -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env = make_env(timeout=5_000)
        job_id = submit(env)
        await take(env, loop)
        worker = "w1"
        if ending == "cancel":
            env.scheduler.cancel("e1", job_id)
        elif ending == "timeout":
            env.scheduler.advance(5_000)
        else:
            worker = "w2"
        before = env.scheduler.status("e1", job_id)
        env.scheduler.post_chunk("e1", worker, job_id, "late")
        env.scheduler.post_result("e1", worker, job_id, {"output": "late"})
        assert env.scheduler.status("e1", job_id) == before
        if ending == "other worker":  # end it, so the read below answers at once
            env.scheduler.post_result("e1", "w1", job_id, {"output": "mine"})
            assert env.scheduler.status("e1", job_id)["output"] == "mine"
        read = await asyncio.wait_for(env.scheduler.read_stream("e1", job_id, loop), 1)
        assert chunks(read) == []

    run(main)


def test_chunks_reach_stream_and_the_relay_and_survive_a_failure(env: Env) -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        job_id = submit(env)
        await take(env, loop)
        reader = env.scheduler.read_stream("e1", job_id, loop)
        watcher = env.scheduler.watch_chunks("e1", job_id, 0, loop)
        env.scheduler.post_chunk("e1", "w1", job_id, {"token": "a"})
        assert chunks(await asyncio.wait_for(reader, 1)) == [{"token": "a"}]
        watched = await asyncio.wait_for(watcher, 1)
        assert watched is not None and watched["chunks"] == [{"token": "a"}]
        env.scheduler.post_chunk("e1", "w1", job_id, {"token": "b"})
        env.scheduler.post_result("e1", "w1", job_id, {"error": "crashed"})
        read = await asyncio.wait_for(env.scheduler.read_stream("e1", job_id, loop), 1)
        assert read is not None and (read["status"], chunks(read)) == ("FAILED", [{"token": "b"}])

    run(main)


@pytest.mark.parametrize("ending", ["cancel", "timeout", "ttl"])
def test_an_ending_queues_one_stop_for_the_taking_worker(ending: str) -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env = make_env(timeout=60_000 if ending == "ttl" else 5_000)
        job_id = submit(env, policy={"ttl": 10_000})
        await take(env, loop)
        other = env.scheduler.poll_stop("e1", "w2", loop)
        stop = env.scheduler.poll_stop("e1", "w1", loop)
        await settle()
        assert not stop.done()
        if ending == "cancel":
            env.scheduler.cancel("e1", job_id)
        elif ending == "timeout":
            env.scheduler.advance(5_000)
        else:
            env.scheduler.advance(10_000)
            assert record(env, job_id)["removed"] == {"atMs": 10_000, "reason": "ttl"}
        assert await asyncio.wait_for(stop, 1) == [job_id]
        await settle()
        assert not other.done()
        other.cancel()
        # Delivered once: the next poll waits.
        again = env.scheduler.poll_stop("e1", "w1", loop)
        await settle()
        assert not again.done()
        again.cancel()

    run(main)


def test_a_result_queues_no_stop_and_stops_wait_for_a_poll(env: Env) -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        done, cancelled = submit(env), submit(env)
        await take(env, loop)
        env.scheduler.post_result("e1", "w1", done, {"output": 1})
        await take(env, loop)
        env.scheduler.cancel("e1", cancelled)
        # No poll was waiting: the stop is kept for the next one.
        stop = env.scheduler.poll_stop("e1", "w1", loop)
        assert await asyncio.wait_for(stop, 1) == [cancelled]

    run(main)


def test_a_stop_reaching_a_cancelled_poll_is_kept(env: Env) -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        job_id = submit(env)
        await take(env, loop)
        stop = env.scheduler.poll_stop("e1", "w1", loop)
        env.scheduler.cancel("e1", job_id)  # delivery is scheduled on the loop
        stop.cancel()
        await settle()
        again = env.scheduler.poll_stop("e1", "w1", loop)
        assert await asyncio.wait_for(again, 1) == [job_id]

    run(main)


def test_a_claim_on_a_cancelled_take_is_returned() -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env = make_env(timeout=5_000)
        first = submit(env, policy={"ttl": 30_000})
        second = submit(env)
        poll = env.scheduler.take("e1", "w1", 1, loop)  # delivery is scheduled on the loop
        poll.cancel()
        await settle()
        assert status_of(env, first) == "IN_QUEUE"
        assert record(env, first)["workerId"] is None
        assert [h["status"] for h in record(env, first)["history"]] == ["IN_QUEUE"]
        # Back at the front, and the returned run's timeout no longer applies.
        env.scheduler.advance(4_000)
        assert [job["id"] for job in await take(env, loop, "w2")] == [first]
        env.scheduler.advance(4_000)
        assert status_of(env, first) == "IN_PROGRESS"
        env.scheduler.advance(1_000)
        assert status_of(env, first) == "FAILED"
        assert status_of(env, second) == "IN_QUEUE"

    run(main)


def test_return_take_puts_jobs_back(env: Env) -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        job_id = submit(env)
        await take(env, loop)
        env.scheduler.return_take("e1", "w2", [job_id])  # not the holder: nothing
        assert status_of(env, job_id) == "IN_PROGRESS"
        env.scheduler.return_take("e1", "w1", [job_id])
        assert status_of(env, job_id) == "IN_QUEUE"
        assert [job["id"] for job in await take(env, loop)] == [job_id]

    run(main)


def test_retry_runs_on_the_worker_after_a_scripted_failure(env: Env) -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        job_id = submit(env, Behavior(outcome="FAILED", error="scripted"))
        assert status_of(env, job_id) == "FAILED"
        env.behaviors.queue("e1", [EXTERNAL])
        env.scheduler.retry("e1", job_id)
        assert [job["id"] for job in await take(env, loop)] == [job_id]
        env.scheduler.post_result("e1", "w1", job_id, {"output": "second"})
        shown = env.scheduler.status("e1", job_id)
        assert (shown["status"], shown["output"]) == ("COMPLETED", "second")
        assert record(env, job_id)["attempt"] == 2

    run(main)


def test_deletion_reset_and_shutdown_end_polls_empty() -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        for ending in ("delete", "reset", "shutdown"):
            env = make_env()
            take_poll = env.scheduler.take("e1", "w1", 1, loop)
            stop_poll = env.scheduler.poll_stop("e1", "w1", loop)
            if ending == "delete":
                env.scheduler.endpoint_write(
                    "e1", lambda env=env: env.store.remove("endpoints", "e1"), deleted=True
                )
            elif ending == "reset":
                env.scheduler.reset()
            else:
                env.scheduler.shutdown()
            assert await asyncio.wait_for(take_poll, 1) == []
            assert await asyncio.wait_for(stop_poll, 1) == []
        # After shutdown, polls answer empty at once.
        assert await asyncio.wait_for(env.scheduler.take("e1", "w1", 1, loop), 1) == []

    run(main)


def test_polls_are_not_waiters(env: Env) -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        submit(env, Behavior(worker="external", queueDelayMs=1_000))
        polls = [env.scheduler.take("e1", "w1", 1, loop), env.scheduler.poll_stop("e1", "w1", loop)]
        assert env.scheduler.pending_waiters() == 0
        assert env.scheduler.advance_if_waiting() is False
        for poll in polls:
            poll.cancel()

    run(main)


def test_health_counts_external_jobs_as_running() -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env = make_env(workers_max=3)
        submit(env), submit(env)
        await take(env, loop, size=2)
        health = env.scheduler.health("e1")
        assert health["jobs"]["inProgress"] == 2
        assert health["workers"]["running"] == 2

    run(main)


def test_an_external_job_in_queue_keeps_its_ttl(env: Env) -> None:
    job_id = submit(env)
    env.scheduler.advance(DEFAULT_TTL_MS)
    assert record(env, job_id)["removed"] == {"atMs": DEFAULT_TTL_MS, "reason": "ttl"}


def test_a_queued_stop_never_reaches_a_retry_on_the_same_worker() -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env = make_env(timeout=5_000)
        job_id = submit(env)
        await take(env, loop)
        env.scheduler.advance(5_000)  # times out; the stop waits for a poll
        env.behaviors.queue("e1", [EXTERNAL])
        env.scheduler.retry("e1", job_id)
        await take(env, loop)
        stop = env.scheduler.poll_stop("e1", "w1", loop)
        await settle()
        assert not stop.done()
        stop.cancel()
        # A stop returned undelivered after the retry was taken is dropped too.
        env.scheduler.return_stops("e1", "w1", [job_id])
        again = env.scheduler.poll_stop("e1", "w1", loop)
        await settle()
        assert not again.done()
        again.cancel()

    run(main)


@pytest.mark.parametrize("ending", ["cancel", "reset", "delete", "shutdown"])
def test_a_take_drops_jobs_that_end_before_it_resolves(ending: str) -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env = make_env()
        poll = env.scheduler.take("e1", "w1", 1, loop)
        job_id = submit(env)  # claimed now; the take resolves on a later loop turn
        assert record(env, job_id)["status"] == "IN_PROGRESS"
        if ending == "cancel":
            env.scheduler.cancel("e1", job_id)
        elif ending == "reset":
            env.scheduler.reset()
        elif ending == "delete":
            env.scheduler.endpoint_write(
                "e1", lambda: env.store.remove("endpoints", "e1"), deleted=True
            )
        else:
            env.scheduler.shutdown()
        assert await asyncio.wait_for(poll, 1) == []

    run(main)


def test_a_stop_in_flight_never_reaches_a_retry_on_the_same_worker() -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env = make_env(timeout=5_000)
        job_id = submit(env)
        await take(env, loop)
        stop = env.scheduler.poll_stop("e1", "w1", loop)
        await settle()
        env.scheduler.advance(5_000)  # times out; the stop resolves on a later loop turn
        env.behaviors.queue("e1", [EXTERNAL])
        env.scheduler.retry("e1", job_id)
        retake = env.scheduler.take("e1", "w1", 1, loop)
        assert await asyncio.wait_for(stop, 1) == []
        assert [job["id"] for job in await asyncio.wait_for(retake, 1)] == [job_id]

    run(main)


def test_return_stops_puts_signals_back_unless_reset(env: Env) -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        job_id = submit(env)
        await take(env, loop)
        env.scheduler.cancel("e1", job_id)
        assert await asyncio.wait_for(env.scheduler.poll_stop("e1", "w1", loop), 1) == [job_id]
        env.scheduler.return_stops("e1", "w1", [job_id])
        assert await asyncio.wait_for(env.scheduler.poll_stop("e1", "w1", loop), 1) == [job_id]
        env.scheduler.reset()
        env.scheduler.return_stops("e1", "w1", [job_id])
        stop = env.scheduler.poll_stop("e1", "w1", loop)
        await settle()
        assert not stop.done()
        stop.cancel()

    run(main)


def test_a_stop_poll_settles_overdue_timers_first() -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env = make_env(timeout=5_000)
        job_id = submit(env)
        await take(env, loop)
        env.clock.set_ms(6_000)  # past the timeout, not yet settled
        stop = env.scheduler.poll_stop("e1", "w1", loop)
        assert await asyncio.wait_for(stop, 1) == [job_id]

    run(main)

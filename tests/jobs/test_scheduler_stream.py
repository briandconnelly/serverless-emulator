"""Scheduler support for `/stream`: chunk timing, the shared cursor, waiting reads, and how
reads end (docs/design.md, "`/stream` and the OpenAI route"; Plan 4, Task 2)."""

import asyncio
from collections.abc import Awaitable, Callable

import pytest

from serverless_emulator.jobs.model import Behavior
from serverless_emulator.jobs.scheduler import (
    STREAM_READ_WAIT_MS,
    EmulatorShuttingDown,
    JobGone,
    JobUnknown,
)
from tests.jobs.test_scheduler import Env, make_env, set_endpoint, status_of


@pytest.fixture
def env() -> Env:
    return make_env()


def chunks(body: dict | None) -> list[object]:
    assert body is not None
    return [item["output"] for item in body["stream"]]


def read_result(body: dict | None) -> tuple[str, list[object]]:
    assert body is not None
    return body["status"], chunks(body)


def run(main: Callable[[asyncio.AbstractEventLoop], Awaitable[None]]) -> None:
    async def wrapper() -> None:
        await main(asyncio.get_running_loop())

    asyncio.run(wrapper())


async def settle() -> None:
    """Let callbacks scheduled with call_soon_threadsafe run."""
    for _ in range(3):
        await asyncio.sleep(0)


def submit(env: Env, behavior: Behavior, **body: object) -> str:
    env.behaviors.queue("e1", [behavior])
    return env.scheduler.submit("e1", {"input": 1, **body}, sync=False)["id"]


THREE = Behavior(stream=["a", "b", "c"], executionMs=3000)


def test_chunks_arrive_evenly_and_a_read_waits_for_the_next(env: Env) -> None:
    job_id = submit(env, THREE)

    async def main(loop: asyncio.AbstractEventLoop) -> None:
        read = env.scheduler.read_stream("e1", job_id, loop)
        env.scheduler.advance(999)
        await settle()
        assert not read.done()
        env.scheduler.advance(1)
        body = await asyncio.wait_for(read, 5)
        assert body == {"status": "IN_PROGRESS", "stream": [{"output": "a"}]}

    run(main)


def test_chunks_due_together_and_an_empty_stream(env: Env) -> None:
    burst = submit(env, Behavior(stream=[1, 2, 3], returnAggregateStream=True))
    empty = submit(env, Behavior(stream=[], executionMs=0))

    async def main(loop: asyncio.AbstractEventLoop) -> None:
        body = await asyncio.wait_for(env.scheduler.read_stream("e1", burst, loop), 5)
        assert read_result(body) == ("COMPLETED", [1, 2, 3])
        assert env.scheduler.status("e1", burst)["output"] == [1, 2, 3]
        body = await asyncio.wait_for(env.scheduler.read_stream("e1", empty, loop), 5)
        assert body == {"status": "COMPLETED", "stream": []}
        assert env.scheduler.status("e1", empty)["output"] == []

    run(main)


def test_readers_share_one_cursor(env: Env) -> None:
    job_id = submit(env, THREE)

    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env.scheduler.advance(1000)
        first = await asyncio.wait_for(env.scheduler.read_stream("e1", job_id, loop), 5)
        assert chunks(first) == ["a"]
        second = env.scheduler.read_stream("e1", job_id, loop)  # nothing unread: waits
        env.scheduler.advance(1000)
        assert chunks(await asyncio.wait_for(second, 5)) == ["b"]

    run(main)


def test_waiting_readers_each_claim_once_and_keep_their_deadline(env: Env) -> None:
    # "a" is due at 8000 and "b" at 16 000.
    job_id = submit(env, Behavior(stream=["a", "b"], executionMs=16_000))

    async def main(loop: asyncio.AbstractEventLoop) -> None:
        older = env.scheduler.read_stream("e1", job_id, loop)  # deadline at 10 000
        env.scheduler.advance(5000)
        newer = env.scheduler.read_stream("e1", job_id, loop)  # deadline at 15 000
        env.scheduler.advance(3000)  # "a" goes to the older reader only
        assert chunks(await asyncio.wait_for(older, 5)) == ["a"]
        await settle()
        assert not newer.done()
        env.scheduler.advance(6999)
        await settle()
        assert not newer.done()
        env.scheduler.advance(1)  # the newer reader's own deadline, before "b"
        assert await asyncio.wait_for(newer, 5) == {"status": "IN_PROGRESS", "stream": []}

    run(main)


def test_a_reader_gone_before_delivery_returns_its_claim(env: Env) -> None:
    job_id = submit(env, THREE)

    async def main(loop: asyncio.AbstractEventLoop) -> None:
        gone = env.scheduler.read_stream("e1", job_id, loop)
        env.scheduler.advance(1000)  # "a" is claimed; delivery waits for the loop
        gone.cancel()  # the client disconnected first
        await settle()
        body = await asyncio.wait_for(env.scheduler.read_stream("e1", job_id, loop), 5)
        assert chunks(body) == ["a"]
        assert env.scheduler.pending_waiters() == 0

    run(main)


def test_claims_returned_out_of_order_keep_the_yield_order(env: Env) -> None:
    job_id = submit(env, THREE)

    async def main(loop: asyncio.AbstractEventLoop) -> None:
        first = env.scheduler.read_stream("e1", job_id, loop)
        env.scheduler.advance(1000)  # the first reader claims "a"
        second = env.scheduler.read_stream("e1", job_id, loop)
        env.scheduler.advance(1000)  # the second claims "b"
        first.cancel()
        second.cancel()  # both left before delivery: "a" comes back first, then "b"
        await settle()
        body = await asyncio.wait_for(env.scheduler.read_stream("e1", job_id, loop), 5)
        assert chunks(body) == ["a", "b"]

    run(main)


def test_a_claim_from_a_closed_loop_goes_to_the_next_reader(env: Env) -> None:
    job_id = submit(env, THREE)
    closed = asyncio.new_event_loop()

    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env.scheduler.read_stream("e1", job_id, closed)  # the older reader
        read = env.scheduler.read_stream("e1", job_id, loop)
        closed.close()
        # The older reader claims "a", cannot be answered, and returns it at once; the
        # nested wake-up answers the second reader, which the outer pass must then skip.
        env.scheduler.advance(1000)
        assert chunks(await asyncio.wait_for(read, 5)) == ["a"]
        assert env.scheduler.pending_waiters() == 0

    run(main)


def test_a_queued_read_answers_empty_after_the_wait(env: Env) -> None:
    occupier = submit(env, Behavior(executionMs=60_000))
    queued = submit(env, THREE)

    async def main(loop: asyncio.AbstractEventLoop) -> None:
        read = env.scheduler.read_stream("e1", queued, loop)
        assert env.scheduler.pending_waiters("runsync") == 0
        assert env.scheduler.pending_waiters("stream") == 1
        env.scheduler.advance(STREAM_READ_WAIT_MS - 1)
        await settle()
        assert not read.done()
        env.scheduler.advance(1)
        assert await asyncio.wait_for(read, 5) == {"status": "IN_QUEUE", "stream": []}
        assert status_of(env, occupier) == "IN_PROGRESS"

    run(main)


def test_the_last_chunk_is_read_in_progress_then_the_rest_is_empty(env: Env) -> None:
    job_id = submit(env, Behavior(stream=["a", "b"], executionMs=2000))

    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env.scheduler.advance(1000)
        assert chunks(await asyncio.wait_for(env.scheduler.read_stream("e1", job_id, loop), 5))
        last = env.scheduler.read_stream("e1", job_id, loop)
        env.scheduler.advance(1000)  # "b" and the completion are due together
        assert await asyncio.wait_for(last, 5) == {
            "status": "IN_PROGRESS",
            "stream": [{"output": "b"}],
        }
        assert status_of(env, job_id) == "COMPLETED"
        after = await asyncio.wait_for(env.scheduler.read_stream("e1", job_id, loop), 5)
        assert after == {"status": "COMPLETED", "stream": []}
        assert env.scheduler.status("e1", job_id)["output"] == []  # aggregation off

    run(main)


def test_a_terminal_read_returns_the_rest_then_nothing(env: Env) -> None:
    job_id = submit(env, THREE)

    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env.scheduler.advance(3000)
        late = await asyncio.wait_for(env.scheduler.read_stream("e1", job_id, loop), 5)
        assert read_result(late) == ("COMPLETED", ["a", "b", "c"])
        again = await asyncio.wait_for(env.scheduler.read_stream("e1", job_id, loop), 5)
        assert again == {"status": "COMPLETED", "stream": []}

    run(main)


def test_a_failing_stream_fails_one_interval_after_its_last_chunk(env: Env) -> None:
    job_id = submit(env, Behavior(stream=["a", "b"], executionMs=3000, outcome="FAILED"))

    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env.scheduler.advance(2000)
        body = await asyncio.wait_for(env.scheduler.read_stream("e1", job_id, loop), 5)
        assert read_result(body) == ("IN_PROGRESS", ["a", "b"])
        assert status_of(env, job_id) == "IN_PROGRESS"
        env.scheduler.advance(1000)
        assert status_of(env, job_id) == "FAILED"

    run(main)


@pytest.mark.parametrize("ending", ["fail", "cancel", "timeout"])
def test_an_early_end_keeps_the_chunks_already_yielded(ending: str) -> None:
    env = make_env()
    if ending == "fail":
        job_id = submit(env, Behavior(stream=["a"], executionMs=1000, outcome="FAILED"))
    elif ending == "timeout":
        job_id = submit(env, THREE, policy={"executionTimeout": 1500})
    else:
        job_id = submit(env, THREE)

    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env.scheduler.advance(1500)
        if ending == "cancel":
            env.scheduler.cancel("e1", job_id)
        expected = "CANCELLED" if ending == "cancel" else "FAILED"
        body = await asyncio.wait_for(env.scheduler.read_stream("e1", job_id, loop), 5)
        assert read_result(body) == (expected, ["a"])
        env.scheduler.advance(5000)  # the cut-off chunks never arrive
        body = await asyncio.wait_for(env.scheduler.read_stream("e1", job_id, loop), 5)
        assert body == {"status": expected, "stream": []}

    run(main)


def test_retry_streams_afresh_and_old_chunk_timers_do_nothing(env: Env) -> None:
    # The first attempt times out at 1500 with "b" and "c" still due at 2000 and 3000; the
    # retry waits for the held slot (until 3000), then yields "x" at 4000.
    job_id = submit(env, THREE, policy={"executionTimeout": 1500})
    env.behaviors.queue("e1", [Behavior(stream=["x"], executionMs=1000)])

    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env.scheduler.advance(1500)
        assert status_of(env, job_id) == "FAILED"
        env.scheduler.retry("e1", job_id)  # "a" was never read: dropped with the attempt
        env.scheduler.advance(1500)
        assert status_of(env, job_id) == "IN_PROGRESS"
        read = env.scheduler.read_stream("e1", job_id, loop)
        env.scheduler.advance(1000)
        assert chunks(await asyncio.wait_for(read, 5)) == ["x"]

    run(main)


def test_removal_reset_and_shutdown_end_waiting_reads() -> None:
    async def main(loop: asyncio.AbstractEventLoop) -> None:
        env = make_env()
        ttl = submit(env, THREE, policy={"ttl": 500})
        read = env.scheduler.read_stream("e1", ttl, loop)
        env.scheduler.advance(500)
        assert await asyncio.wait_for(read, 5) is None  # the route answers 404

        env = make_env()
        submit(env, Behavior(executionMs=60_000))
        queued = submit(env, THREE)
        read = env.scheduler.read_stream("e1", queued, loop)
        env.scheduler.purge("e1")
        assert await asyncio.wait_for(read, 5) is None

        env = make_env()
        job_id = submit(env, THREE)
        read = env.scheduler.read_stream("e1", job_id, loop)
        env.scheduler.endpoint_write(
            "e1", lambda: env.store.remove("endpoints", "e1"), deleted=True
        )
        assert await asyncio.wait_for(read, 5) is None

        env = make_env()
        job_id = submit(env, THREE)
        read = env.scheduler.read_stream("e1", job_id, loop)
        env.scheduler.reset()
        assert await asyncio.wait_for(read, 5) is None

        env = make_env()
        job_id = submit(env, THREE)
        read = env.scheduler.read_stream("e1", job_id, loop)
        env.scheduler.shutdown()
        with pytest.raises(EmulatorShuttingDown):
            await asyncio.wait_for(read, 5)

    run(main)


def test_read_errors(env: Env) -> None:
    env.store.add("endpoints", "e2", {"workers": {"min": 0, "max": 1}, "timeout": 0})
    job_id = submit(env, Behavior(), policy={"ttl": 100})

    async def main(loop: asyncio.AbstractEventLoop) -> None:
        with pytest.raises(JobUnknown):
            env.scheduler.read_stream("e1", "never-issued", loop)
        with pytest.raises(JobGone):  # another endpoint's job: 404, as probed for /stream
            env.scheduler.read_stream("e2", job_id, loop)
        with pytest.raises(JobUnknown):  # /status keeps its unprobed 400 for that case
            env.scheduler.status("e2", job_id)

    run(main)


def test_a_plain_job_reads_as_an_empty_stream(env: Env) -> None:
    job_id = submit(env, Behavior(output={"value": 1}))

    async def main(loop: asyncio.AbstractEventLoop) -> None:
        body = await asyncio.wait_for(env.scheduler.read_stream("e1", job_id, loop), 5)
        assert body == {"status": "COMPLETED", "stream": []}

    run(main)


def test_endpoint_writes_wake_nothing_unexpected(env: Env) -> None:
    # A settings write while a read waits leaves the read waiting for its job.
    job_id = submit(env, THREE)

    async def main(loop: asyncio.AbstractEventLoop) -> None:
        read = env.scheduler.read_stream("e1", job_id, loop)
        env.scheduler.endpoint_write("e1", set_endpoint(env.store, "e1", timeout=0))
        await settle()
        assert not read.done()
        env.scheduler.advance(1000)
        assert chunks(await asyncio.wait_for(read, 5)) == ["a"]

    run(main)

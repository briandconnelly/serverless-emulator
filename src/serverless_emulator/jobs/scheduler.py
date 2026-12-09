"""The job scheduler: the one owner of every job, transition, worker slot, timer and waiter.

Everything here runs under `Store.lock` (an `RLock`) and a `Condition` built on it, per the
plan's Concurrency contract. Nothing outside this module sees a `Job`: callers get dicts
built under the lock, and the worker gets a frozen `ExecutionInput`.

Time moves through a heap of timers. Each locked operation first settles timers due
strictly before now, applies itself, then settles timers due at or before now, so under the
manual clock an operation at the instant a timer is due wins the tie. A timer that no longer
applies (the job moved on, was retried, removed, or the waiter left) is skipped when popped,
except a RELEASE timer: it frees the slot a timed-out attempt still holds, whatever has
happened to the job since. Callback timers share the same heap and run under the lock, so
one clock drives both job transitions and callbacks.

An attempt whose behavior names the external worker is not executed here: it waits in its
own ready set until a worker route takes it (`take`), and ends when that worker posts its
result (`post_result`), or by cancel, execution timeout or ttl, which queue a stop signal
for the worker (`poll_stop`). Take and stop polls are transport, not job time: they wait on
their own event loop's wall clock, never on a timer here, and are not waiters.
"""

import asyncio
import copy
import heapq
import itertools
import json
import threading
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import IntEnum
from typing import Literal, NamedTuple

from serverless_emulator.clock import Clock, ManualClock
from serverless_emulator.jobs.behaviors import BehaviorSelector
from serverless_emulator.jobs.model import TERMINAL, Behavior, Job, JobStatus, status_body
from serverless_emulator.jobs.worker import Execution, ExecutionInput, ScriptedWorker, Worker
from serverless_emulator.store import Store

DEFAULT_EXECUTION_TIMEOUT_MS = 600_000
DEFAULT_TTL_MS = 86_400_000
RUN_RETENTION_MS = 1_800_000
RUNSYNC_RETENTION_MS = 60_000
# After a timeout, the slot stays busy for the rest of the scripted execution, at most this
# long. Derived from the live observation that the worker was free again about 22-27 s
# after each timeout (`execution_timeout_then_retry`: the policy-only job and the retried
# attempt started about 22 s and 27 s after the previous attempt failed); an observed
# value, not a documented contract.
TIMED_OUT_SLOT_HOLD_MS = 25_000
# A /stream read with nothing to return waits for the next chunk or the job's end, at most
# this long, then answers an empty stream. Observed live (`stream_lifecycle: queued reader A
# read 1` answered after about 10 s); an observed value, not a documented contract.
STREAM_READ_WAIT_MS = 10_000
DRIVER_JOIN_S = 5.0
DRIVER_THREAD_NAME = "scheduler-driver"


class JobUnknown(Exception):
    """The id was never issued, or was issued on another endpoint."""


class JobGone(Exception):
    """The id was issued on this endpoint and the job has since been removed, or (for
    `/stream` only) it was issued on another endpoint."""


class NotRetryable(Exception):
    """Only FAILED and TIMED_OUT jobs can be retried (the emulator produces no TIMED_OUT)."""


class ClockNotManual(Exception):
    """`advance` needs the manual clock."""


class EndpointGone(Exception):
    """The endpoint no longer exists at commit time."""


class EndpointPaused(Exception):
    """The endpoint's `workers.max` is 0 at commit time."""


class EmulatorShuttingDown(Exception):
    """The scheduler has been shut down."""


class _Kind(IntEnum):
    """Timer kinds; the value is the order at one instant.

    CHUNK comes first: a reader woken by an attempt's last yield claims it while the job is
    still IN_PROGRESS, before FINISH ends it, as observed live (`stream_lifecycle:
    lifecycle reader B read 2`, then `lifecycle status 4` COMPLETED).
    """

    CHUNK = 0
    FINISH = 1
    TIMEOUT = 2
    WAIT_EXPIRY = 3
    TTL = 4
    READY = 5
    RETENTION = 6
    RELEASE = 7  # frees the slot a timed-out attempt still holds
    CALL = 8


class _Timer(NamedTuple):
    due_ms: int
    kind: _Kind
    seq: int  # insertion order, the last tie-break
    job_id: str
    attempt: int
    waiter_id: int  # 0 for timers that are neither WAIT_EXPIRY nor CALL
    chunk: int = 0  # the yield's index, for CHUNK timers
    # The job's run when pushed. A take that is never delivered returns its jobs to the
    # queue as a new run, so the returned run's timers no longer apply.
    run: int = 0


WaiterKind = Literal["runsync", "stream", "openai"]


@dataclass
class _Waiter:
    job_id: str
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future
    # runsync: resolved with the terminal status body. stream: resolved with a /stream body
    # holding the chunks it claimed, when a chunk arrives, the job ends, or its wait expires.
    # openai: resolved with the chunks yielded past `position`, when there are any or the
    # job ends; it claims nothing, so /stream readers are unaffected.
    kind: WaiterKind = "runsync"
    position: int = 0


@dataclass
class _Poll:
    """A worker's take or stop poll: resolved with what it claimed, or `[]` (no content)."""

    endpoint_id: str
    worker_id: str
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future
    kind: Literal["take", "stop"]
    size: int = 1  # most jobs a take accepts


def _error_text(error: object) -> str:
    return error if isinstance(error, str) else json.dumps(error)


def _resolve(future: asyncio.Future, value: object) -> None:
    if not future.done():
        future.set_result(value)


def _fail(future: asyncio.Future, error: BaseException) -> None:
    if not future.done():
        future.set_exception(error)


def _redacted(body: dict) -> dict:
    request = copy.deepcopy(body)
    if "s3Config" in request:
        request["s3Config"] = "<redacted>"
    return request


def _policy(body: dict) -> dict:
    # Routes validate `policy` before submitting; anything else means "use the defaults".
    policy = body.get("policy")
    return policy if isinstance(policy, dict) else {}


class Scheduler:
    def __init__(
        self,
        clock: Clock,
        store: Store,
        behaviors: BehaviorSelector,
        worker: Worker | None = None,
    ) -> None:
        self._clock = clock
        self._store = store
        self._behaviors = behaviors
        self._worker: Worker = worker if worker is not None else ScriptedWorker()
        self._cond = threading.Condition(store.lock)
        self._thread: threading.Thread | None = None
        self._shut_down = False
        # Waiter ids never restart, not even on reset: a released waiter's done-callback
        # can still be pending on its loop.
        self._waiter_ids = itertools.count(1)
        self._call_ids = itertools.count(1)
        self._clear()

    def _clear(self) -> None:
        # Every id issued since the last reset -> its endpoint. Removed jobs keep their
        # entry, so a later lookup can tell "gone" (404) from "never issued here" (400).
        self._issued: dict[str, str] = {}
        # Live and removed jobs (removed ones carry `removed_ms`), for status and snapshots.
        self._jobs: dict[str, Job] = {}
        self._by_endpoint: dict[str, list[str]] = {}  # job ids in submit order
        self._ready: dict[str, list[tuple[int, str]]] = {}  # heap of (queue_seq, job id)
        # External attempts ready to be taken, a heap like `_ready`; they share its slots.
        self._external_ready: dict[str, list[tuple[int, str]]] = {}
        self._running: dict[str, set[str]] = {}  # slots running an IN_PROGRESS job
        # Slots still held by a timed-out attempt, as (job id, attempt), until its RELEASE
        # timer.
        self._draining: dict[str, set[tuple[str, int]]] = {}
        self._executions: dict[str, Execution] = {}  # the running attempt's outcome
        # The current attempt's yields so far, and those no /stream reader has claimed yet.
        self._yielded: dict[str, list[object]] = {}
        # Unread chunks are kept as positions in the yields, in order, so a claim that
        # comes back from a reader who left returns to its place, whatever the order.
        self._unread: dict[str, list[int]] = {}
        self._status_reads: dict[str, int] = {}
        self._retry_overrides: dict[str, Behavior] = {}
        self._counters: dict[str, dict[str, int]] = {}  # lifetime completed/failed/retried
        self._timers: list[_Timer] = []
        self._calls: dict[int, Callable[[int], None]] = {}
        self._waiters: dict[int, _Waiter] = {}
        self._waiters_by_job: dict[str, set[int]] = {}
        # The worker that took each job's current external attempt; kept after it ends.
        self._taken_by: dict[str, str] = {}
        self._runs: dict[str, int] = {}  # bumped when an undelivered take is returned
        # Job ids to stop, per (endpoint id, worker id), until a stop poll delivers them.
        self._stop_queues: dict[tuple[str, str], list[str]] = {}
        self._polls: dict[int, _Poll] = {}  # in arrival order, the order takes are served
        self._seen_workers: dict[str, dict[str, int]] = {}  # endpoint -> worker -> first take ms
        self._seq = 0  # one counter for submit_seq, queue_seq and timer insertion order

    # --- public surface -------------------------------------------------------------

    @property
    def lock(self) -> threading.Condition:
        return self._cond

    @property
    def is_manual(self) -> bool:
        return isinstance(self._clock, ManualClock)

    def now_ms(self) -> int:
        return self._clock.now_ms()

    def submit(self, endpoint_id: str, body: dict, *, sync: bool) -> dict:
        with self._cond:
            now = self._begin()
            job = self._enqueue_new(endpoint_id, body, sync, now)
            # The answer is the job as enqueued, before any transition settles.
            answer = {"id": job.id, "status": JobStatus.IN_QUEUE.value}
            self._finish_op(now)
            return answer

    def submit_and_wait(
        self, endpoint_id: str, body: dict, wait_ms: int, loop: asyncio.AbstractEventLoop
    ) -> "asyncio.Future[dict | None]":
        with self._cond:
            now = self._begin()
            job = self._enqueue_new(endpoint_id, body, True, now)
            future: asyncio.Future[dict | None] = loop.create_future()
            waiter_id = next(self._waiter_ids)
            self._waiters[waiter_id] = _Waiter(job.id, loop, future)
            self._waiters_by_job.setdefault(job.id, set()).add(waiter_id)
            self._push(now + wait_ms, _Kind.WAIT_EXPIRY, job, waiter_id)
            future.add_done_callback(lambda done: self._drop_waiter(waiter_id, done))
            self._finish_op(now)
            return future

    def read_stream(
        self, endpoint_id: str, job_id: str, loop: asyncio.AbstractEventLoop
    ) -> "asyncio.Future[dict | None]":
        """A `/stream` read: the chunks no reader has claimed yet, with the job's status.

        Answers as soon as there is a chunk to claim or the job is terminal; otherwise waits
        for either, at most STREAM_READ_WAIT_MS, then answers an empty stream. Resolves to
        None if the job is removed meanwhile. A job issued on another endpoint is JobGone
        (404, probed for /stream), not JobUnknown.
        """
        with self._cond:
            now = self._begin()
            job = self._lookup(endpoint_id, job_id, foreign_is_gone=True)
            future: asyncio.Future[dict | None] = loop.create_future()
            claimed = self._claim_unread(job)
            if claimed or job.status in TERMINAL:
                self._deliver(loop, future, job, claimed)
            else:
                waiter_id = next(self._waiter_ids)
                self._waiters[waiter_id] = _Waiter(job.id, loop, future, kind="stream")
                self._waiters_by_job.setdefault(job.id, set()).add(waiter_id)
                self._push(now + STREAM_READ_WAIT_MS, _Kind.WAIT_EXPIRY, job, waiter_id)
                future.add_done_callback(lambda done: self._drop_waiter(waiter_id, done))
            self._finish_op(now)
            return future

    def watch_chunks(
        self, endpoint_id: str, job_id: str, position: int, loop: asyncio.AbstractEventLoop
    ) -> "asyncio.Future[dict | None]":
        """The OpenAI relay's read: `{"status", "chunks"}` with the chunks yielded past
        `position`, as soon as there are any or the job is terminal. There is no deadline
        (the job's own timeout and ttl end it). Resolves to None if the job is removed."""
        with self._cond:
            now = self._begin()
            job = self._lookup(endpoint_id, job_id)
            future: asyncio.Future[dict | None] = loop.create_future()
            if not self._answer_watch(job, position, loop, future):
                waiter_id = next(self._waiter_ids)
                self._waiters[waiter_id] = _Waiter(
                    job.id, loop, future, kind="openai", position=position
                )
                self._waiters_by_job.setdefault(job.id, set()).add(waiter_id)
                future.add_done_callback(lambda done: self._drop_waiter(waiter_id, done))
            self._finish_op(now)
            return future

    def status(self, endpoint_id: str, job_id: str) -> dict:
        with self._cond:
            now = self._begin_read()
            job = self._lookup(endpoint_id, job_id)
            self._status_reads[job_id] = self._status_reads.get(job_id, 0) + 1
            body = status_body(job)
            self._finish_op(now)
            return body

    def cancel(self, endpoint_id: str, job_id: str) -> dict:
        with self._cond:
            now = self._begin_read()
            job = self._lookup(endpoint_id, job_id)
            if job.status in TERMINAL:
                body = {"status": job.status.value}
            else:
                self._end(job, JobStatus.CANCELLED, now, output=None, error=None)
                body = status_body(job)
            self._finish_op(now)
            return body

    def retry(self, endpoint_id: str, job_id: str) -> dict:
        with self._cond:
            now = self._begin_read()
            job = self._lookup(endpoint_id, job_id)
            if job.status not in (JobStatus.FAILED, JobStatus.TIMED_OUT):
                raise NotRetryable(job_id)
            behavior = self._retry_overrides.pop(job_id, None)
            if behavior is None:
                behavior = self._behaviors.for_retry(endpoint_id, job_id, job.body)
            job.attempt += 1
            job.behavior = behavior
            job.output = None
            job.error = None
            # The new attempt streams afresh (`stream_failure_retry`); unread chunks of the
            # old one are dropped (assumed: live, the old attempt had been read to the end).
            self._yielded.pop(job_id, None)
            self._unread.pop(job_id, None)
            self._taken_by.pop(job_id, None)
            # status_body derives timing from these; a retried job must show none.
            job.started_ms = None
            job.ended_ms = None
            job.timeout_ms = None
            self._counter(endpoint_id)["retried"] += 1
            self._enqueue(job, now)
            answer = {"id": job.id, "status": JobStatus.IN_QUEUE.value}
            self._finish_op(now)
            return answer

    def purge(self, endpoint_id: str) -> int:
        with self._cond:
            now = self._begin_read()
            queued = [
                job
                for job in self._endpoint_jobs(endpoint_id)
                if job.removed_ms is None and job.status is JobStatus.IN_QUEUE
            ]
            for job in queued:
                self._remove(job, "purge", now)
            self._finish_op(now)
            return len(queued)

    def health(self, endpoint_id: str) -> dict:
        with self._cond:
            now = self._begin_read()
            counters = self._counter(endpoint_id)
            running = len(self._running.get(endpoint_id, ()))
            busy = self._busy(endpoint_id)
            in_queue = sum(
                job.removed_ms is None and job.status is JobStatus.IN_QUEUE
                for job in self._endpoint_jobs(endpoint_id)
            )
            record = self._store.endpoints.get(endpoint_id)
            workers_min = record["workers"]["min"] if record is not None else 0
            body = {
                "jobs": {
                    "completed": counters["completed"],
                    "failed": counters["failed"],
                    "inProgress": running,
                    "inQueue": in_queue,
                    "retried": counters["retried"],
                },
                # A slot held by a timed-out job's handler is a running worker with no job
                # in progress.
                "workers": {"idle": max(workers_min - busy, 0), "running": busy},
            }
            self._finish_op(now)
            return body

    def endpoint_write(
        self, endpoint_id: str, apply: Callable[[], None], *, deleted: bool = False
    ) -> None:
        with self._cond:
            now = self._begin_read()  # timers due before now run against the old record
            apply()
            if deleted:
                self._drop_endpoint(endpoint_id)
            else:
                self._claim(endpoint_id, now)
            self._finish_op(now)

    # --- external workers -----------------------------------------------------------

    def take(
        self, endpoint_id: str, worker_id: str, size: int, loop: asyncio.AbstractEventLoop
    ) -> "asyncio.Future[list[dict]]":
        """A worker's take poll: resolves with up to `size` jobs, `{"id", "input"}` each,
        as soon as external jobs are ready and the endpoint has free slots, or with `[]`
        when the endpoint is deleted, on reset or on shutdown. The caller bounds the wait
        and cancels the future; a claim that reaches a cancelled future goes back to the
        front of the queue, as does one passed to `return_take`."""
        with self._cond:
            future: asyncio.Future[list[dict]] = loop.create_future()
            if self._shut_down:
                future.set_result([])
                return future
            now = self._begin_read()
            record = self._store.endpoints.get(endpoint_id)
            if record is not None and record.get("type") == "QUEUE":
                self._seen_workers.setdefault(endpoint_id, {}).setdefault(worker_id, now)
            self._add_poll(_Poll(endpoint_id, worker_id, loop, future, "take", size))
            self._claim(endpoint_id, now)
            self._finish_op(now)
            return future

    def return_take(self, endpoint_id: str, worker_id: str, job_ids: list[str]) -> None:
        """Put back jobs a take claimed but could not deliver."""
        with self._cond:
            now = self._begin_read()
            self._unclaim_take(endpoint_id, worker_id, [(job_id, None) for job_id in job_ids])
            self._finish_op(now)

    def poll_stop(
        self, endpoint_id: str, worker_id: str, loop: asyncio.AbstractEventLoop
    ) -> "asyncio.Future[list[str]]":
        """A worker's stop poll: resolves with the ids of its attempts that ended by cancel,
        execution timeout or ttl, as soon as there are any, or with `[]` as `take` does.
        Ids that reach a cancelled future are kept for the next poll."""
        with self._cond:
            future: asyncio.Future[list[str]] = loop.create_future()
            if self._shut_down:
                future.set_result([])
                return future
            now = self._begin_read()
            poll_id = self._add_poll(_Poll(endpoint_id, worker_id, loop, future, "stop"))
            if self._stop_queues.get((endpoint_id, worker_id)):
                self._deliver_stops(poll_id)
            self._finish_op(now)
            return future

    def return_stops(self, endpoint_id: str, worker_id: str, job_ids: list[str]) -> None:
        """Put back stop signals a stop poll resolved with but could not deliver."""
        with self._cond:
            self._requeue_stops((endpoint_id, worker_id), job_ids)

    def post_chunk(self, endpoint_id: str, worker_id: str, job_id: str, chunk: object) -> None:
        """A streamed chunk from the worker holding the job's live attempt; else ignored."""
        with self._cond:
            now = self._begin_read()
            job = self._held(endpoint_id, worker_id, job_id)
            if job is not None:
                yielded = self._yielded.setdefault(job.id, [])
                yielded.append(copy.deepcopy(chunk))
                self._unread.setdefault(job.id, []).append(len(yielded) - 1)
                self._wake_readers(job)
            self._finish_op(now)

    def post_result(self, endpoint_id: str, worker_id: str, job_id: str, body: object) -> None:
        """The worker's result for the job's live attempt; the first one ends it.

        A truthy `error` ends it FAILED with that error as text (its `output`, if any, is
        kept for the control API); otherwise it ends COMPLETED with `output`. A body with
        neither, such as `{"stopPod": true}`, ends nothing. Results for an attempt that
        has ended, or that another worker holds, are ignored.
        """
        with self._cond:
            now = self._begin_read()
            job = self._held(endpoint_id, worker_id, job_id)
            if job is not None and isinstance(body, dict):
                output = copy.deepcopy(body.get("output"))
                error = body.get("error")
                if error:
                    text = _error_text(error)
                    self._end(job, JobStatus.FAILED, now, output=output, error=text, by_worker=True)
                elif "output" in body or "error" in body:
                    self._end(
                        job, JobStatus.COMPLETED, now, output=output, error=None, by_worker=True
                    )
            self._finish_op(now)

    def set_retry_behavior(self, job_id: str, behavior: Behavior) -> None:
        with self._cond:
            endpoint_id = self._issued.get(job_id)
            if endpoint_id is None:
                raise JobUnknown(job_id)
            self._lookup(endpoint_id, job_id)
            self._retry_overrides[job_id] = behavior

    def call_at(self, due_ms: int, callback: Callable[[int], None]) -> int:
        """Run `callback(due_ms)` at `due_ms` on the scheduler's clock; returns a timer id.

        The callback runs under the scheduler lock, during `advance`, the real-clock driver
        or any operation's settle. At one instant it runs after every other timer, and at
        most once. It must not raise: an exception propagates out of the settle and would
        stop the real-clock driver.
        """
        with self._cond:
            timer_id = next(self._call_ids)
            self._calls[timer_id] = callback
            timer = _Timer(due_ms, _Kind.CALL, self._next_seq(), "", 0, timer_id)
            heapq.heappush(self._timers, timer)
            self._cond.notify_all()
            return timer_id

    def cancel_call(self, timer_id: int) -> None:
        """Cancel a callback timer. Idempotent: an unknown, fired or cancelled id is ignored."""
        with self._cond:
            self._calls.pop(timer_id, None)
            self._cond.notify_all()

    def advance(self, ms: int) -> int:
        if not isinstance(self._clock, ManualClock):
            raise ClockNotManual("advance needs the manual clock")
        if ms < 0:
            raise ValueError(f"cannot advance by a negative amount: {ms}")
        with self._cond:
            target = self._clock.now_ms() + ms
            self._settle(target, inclusive=True)
            self._clock.set_ms(target)
            self._cond.notify_all()
            return target

    def advance_if_waiting(self) -> bool:
        """Advance to the next due timer if a waiter is registered, in one critical section,
        so the clock never moves after the last waiter is answered. Returns whether it
        moved. For drivers that run the manual clock while a request waits."""
        with self._cond:
            due = self.next_due_ms()
            if not self._waiters or due is None:
                return False
            self.advance(max(due - self._clock.now_ms(), 0))
            return True

    def next_due_ms(self) -> int | None:
        with self._cond:
            self._prune()
            return self._timers[0].due_ms if self._timers else None

    def pending_waiters(self, kind: WaiterKind | None = None) -> int:
        """Waiters registered now, of one kind or all."""
        with self._cond:
            if kind is None:
                return len(self._waiters)
            return sum(waiter.kind == kind for waiter in self._waiters.values())

    def pending_polls(self) -> int:
        """Worker take and stop polls waiting now; they are not waiters."""
        with self._cond:
            return len(self._polls)

    def snapshot(self, endpoint_id: str) -> list[dict]:
        with self._cond:
            return [self._record(job) for job in self._endpoint_jobs(endpoint_id)]

    def workers(self, endpoint_id: str) -> list[dict]:
        with self._cond:
            return [
                {"workerId": worker_id, "firstPollAt": first_poll_at}
                for worker_id, first_poll_at in self._seen_workers.get(endpoint_id, {}).items()
            ]

    def start(self) -> None:
        with self._cond:
            if self.is_manual or self._shut_down or self._thread is not None:
                return
            self._thread = threading.Thread(
                target=self._drive, name=DRIVER_THREAD_NAME, daemon=True
            )
            self._thread.start()

    def shutdown(self) -> None:
        with self._cond:
            self._shut_down = True
            for waiter_id in list(self._waiters):
                self._release(waiter_id, EmulatorShuttingDown("The emulator is shutting down."))
            self._end_polls(lambda poll: True)
            self._cond.notify_all()
            thread, self._thread = self._thread, None
        if thread is not None:
            thread.join(DRIVER_JOIN_S)

    def reset(self) -> None:
        with self._cond:
            for waiter_id in list(self._waiters):
                self._release(waiter_id, None)
            self._end_polls(lambda poll: True)
            self._clear()
            self._behaviors.reset()
            self._cond.notify_all()

    # --- operation framing ----------------------------------------------------------

    def _begin_read(self) -> int:
        now = self._clock.now_ms()
        self._settle(now, inclusive=False)
        return now

    def _begin(self) -> int:
        if self._shut_down:
            raise EmulatorShuttingDown("The emulator is shutting down.")
        return self._begin_read()

    def _finish_op(self, now: int) -> None:
        self._settle(now, inclusive=True)
        self._cond.notify_all()

    # --- driver ---------------------------------------------------------------------

    def _drive(self) -> None:
        with self._cond:
            while not self._shut_down:
                self._settle(self._clock.now_ms(), inclusive=True)
                self._prune()
                if self._timers:
                    delay_ms = max(self._timers[0].due_ms - self._clock.now_ms(), 0)
                    self._cond.wait(delay_ms / 1000)
                else:
                    self._cond.wait()

    # --- timers ---------------------------------------------------------------------

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _push(self, due_ms: int, kind: _Kind, job: Job, waiter_id: int = 0, chunk: int = 0) -> None:
        run = self._runs.get(job.id, 0)
        timer = _Timer(due_ms, kind, self._next_seq(), job.id, job.attempt, waiter_id, chunk, run)
        heapq.heappush(self._timers, timer)

    def _drain_key(self, timer: _Timer) -> tuple[str, tuple[str, int]] | None:
        """(endpoint id, drain key) if `timer` is the RELEASE of an attempt that still holds
        its slot; checked without the job, which may be gone by then."""
        if timer.kind is not _Kind.RELEASE:
            return None
        endpoint_id = self._issued.get(timer.job_id)
        key = (timer.job_id, timer.attempt)
        if endpoint_id is None or key not in self._draining.get(endpoint_id, ()):
            return None
        return endpoint_id, key

    def _is_live(self, timer: _Timer) -> bool:
        if timer.kind is _Kind.WAIT_EXPIRY:
            return timer.waiter_id in self._waiters
        if timer.kind is _Kind.CALL:
            return timer.waiter_id in self._calls
        if timer.kind is _Kind.RELEASE:
            return self._drain_key(timer) is not None
        job = self._jobs.get(timer.job_id)
        if job is None or job.removed_ms is not None or job.attempt != timer.attempt:
            return False
        if timer.kind in (_Kind.CHUNK, _Kind.FINISH, _Kind.TIMEOUT):
            return job.status is JobStatus.IN_PROGRESS and timer.run == self._runs.get(job.id, 0)
        if timer.kind is _Kind.READY:
            return job.status is JobStatus.IN_QUEUE
        if timer.kind is _Kind.RETENTION:
            return job.status in TERMINAL
        # TTL removes queued or running jobs only; a finished job is kept until retention.
        return job.status not in TERMINAL

    def _prune(self) -> None:
        while self._timers and not self._is_live(self._timers[0]):
            heapq.heappop(self._timers)

    def _settle(self, limit_ms: int, *, inclusive: bool) -> None:
        while True:
            self._prune()
            if not self._timers:
                return
            due = self._timers[0].due_ms
            if due > limit_ms or (due == limit_ms and not inclusive):
                return
            timer = heapq.heappop(self._timers)
            # advance() moves the manual clock to each timer's due time as it runs.
            if isinstance(self._clock, ManualClock) and due > self._clock.now_ms():
                self._clock.set_ms(due)
            self._fire(timer)

    def _fire(self, timer: _Timer) -> None:
        at = timer.due_ms
        if timer.kind is _Kind.CALL:
            callback = self._calls.pop(timer.waiter_id)
            callback(at)
            return
        if timer.kind is _Kind.WAIT_EXPIRY:
            job = self._jobs[timer.job_id]
            waiter = self._waiters[timer.waiter_id]
            if waiter.kind == "stream":
                self._detach(timer.waiter_id)
                self._deliver(waiter.loop, waiter.future, job, [])
            else:
                self._release(timer.waiter_id, status_body(job))
            return
        if timer.kind is _Kind.RELEASE:
            drained = self._drain_key(timer)
            assert drained is not None  # _settle fires only live timers
            endpoint_id, key = drained
            self._draining[endpoint_id].discard(key)
            self._claim(endpoint_id, at)
            return
        job = self._jobs[timer.job_id]
        if timer.kind is _Kind.CHUNK:
            execution = self._executions[job.id]
            assert execution.stream is not None  # CHUNK timers exist only for streams
            chunk = copy.deepcopy(execution.stream[timer.chunk])
            yielded = self._yielded.setdefault(job.id, [])
            yielded.append(chunk)
            self._unread.setdefault(job.id, []).append(len(yielded) - 1)
            self._wake_readers(job)
        elif timer.kind is _Kind.FINISH:
            execution = self._executions[job.id]
            status = JobStatus(execution.outcome)
            self._end(job, status, at, output=execution.output, error=execution.error)
        elif timer.kind is _Kind.TIMEOUT and self._is_external(job):
            # The worker is told through its stop channel, and the slot is free at once:
            # nothing acknowledges a stop (docs/plans, plan 5, decision 5).
            self._end(job, JobStatus.FAILED, at, output=None, error=None)
        elif timer.kind is _Kind.TIMEOUT:
            # Live, a job past its execution timeout ends FAILED, never TIMED_OUT, and the
            # next job waits for the worker (docs/design.md, "Probed rules"): the slot stays
            # busy for the rest of the scripted execution, at most TIMED_OUT_SLOT_HOLD_MS.
            assert job.started_ms is not None  # an IN_PROGRESS job has started
            remaining = job.started_ms + self._executions[job.id].duration_ms - at
            hold_ms = min(remaining, TIMED_OUT_SLOT_HOLD_MS)
            self._end(job, JobStatus.FAILED, at, output=None, error=None, hold_ms=hold_ms)
        elif timer.kind is _Kind.TTL:
            self._remove(job, "ttl", at)
        elif timer.kind is _Kind.READY:
            ready = self._external_ready if self._is_external(job) else self._ready
            heapq.heappush(ready.setdefault(job.endpoint_id, []), (job.queue_seq, job.id))
            self._claim(job.endpoint_id, at)
        else:
            self._remove(job, "retention", at)

    # --- jobs -----------------------------------------------------------------------

    def _enqueue_new(self, endpoint_id: str, body: dict, sync: bool, now: int) -> Job:
        record = self._store.endpoints.get(endpoint_id)
        if record is None:
            raise EndpointGone(endpoint_id)
        if record["workers"]["max"] == 0:
            raise EndpointPaused(endpoint_id)
        job_id = f"{uuid.uuid4()}-u1"
        job = Job(
            id=job_id,
            endpoint_id=endpoint_id,
            body=copy.deepcopy(body),
            sync=sync,
            submit_seq=self._next_seq(),
            queue_seq=0,  # set by _enqueue
            status=JobStatus.IN_QUEUE,
            submitted_ms=now,
            started_ms=None,
            ended_ms=None,
            behavior=self._behaviors.for_submission(endpoint_id, body),
            output=None,
            error=None,
            attempt=1,
            timeout_ms=None,
            history=[],
            removed_ms=None,
            removed_reason=None,
        )
        self._issued[job_id] = endpoint_id
        self._jobs[job_id] = job
        self._by_endpoint.setdefault(endpoint_id, []).append(job_id)
        self._enqueue(job, now)
        return job

    def _enqueue(self, job: Job, now: int) -> None:
        """Queue the job's current attempt: new FIFO key, READY and TTL from now."""
        job.status = JobStatus.IN_QUEUE
        job.queue_seq = self._next_seq()
        job.history.append((JobStatus.IN_QUEUE, now))
        self._push(now + job.behavior.queueDelayMs, _Kind.READY, job)
        self._push(now + _policy(job.body).get("ttl", DEFAULT_TTL_MS), _Kind.TTL, job)

    def _claim(self, endpoint_id: str, at: int) -> None:
        """Fill the endpoint's free slots with ready jobs, oldest first: a scripted job
        starts here, an external one goes to the oldest take poll with room (none waiting:
        it stays ready and scripted jobs behind it go on)."""
        record = self._store.endpoints.get(endpoint_id)
        if record is None:
            return
        running = self._running.setdefault(endpoint_id, set())
        takes = [
            (poll_id, poll)
            for poll_id, poll in self._polls.items()
            if poll.kind == "take" and poll.endpoint_id == endpoint_id
        ]
        claims: dict[int, list[Job]] = {poll_id: [] for poll_id, _ in takes}
        while self._busy(endpoint_id) < record["workers"]["max"]:
            scripted = self._peek_ready(self._ready.get(endpoint_id))
            open_take = next((item for item in takes if len(claims[item[0]]) < item[1].size), None)
            external = None
            if open_take is not None:
                external = self._peek_ready(self._external_ready.get(endpoint_id))
            if scripted is None and external is None:
                break
            if external is None or (
                scripted is not None and scripted.queue_seq < external.queue_seq
            ):
                assert scripted is not None
                heapq.heappop(self._ready[endpoint_id])
                self._start(scripted, record, at)
                running.add(scripted.id)
            else:
                assert open_take is not None
                poll_id, poll = open_take
                heapq.heappop(self._external_ready[endpoint_id])
                timeout_ms = self._begin_attempt(external, record, at)
                self._push(at + timeout_ms, _Kind.TIMEOUT, external)
                self._taken_by[external.id] = poll.worker_id
                # A stop still queued for an earlier attempt of this job must not reach
                # this one: the SDK stops whatever task runs under the job id.
                pending = self._stop_queues.get((endpoint_id, poll.worker_id))
                if pending and external.id in pending:
                    pending[:] = [job_id for job_id in pending if job_id != external.id]
                running.add(external.id)
                claims[poll_id].append(external)
        for poll_id, jobs in claims.items():
            if jobs:
                self._deliver_take(poll_id, jobs)

    def _peek_ready(self, ready: list[tuple[int, str]] | None) -> Job | None:
        """The oldest job still ready in `ready`, dropping stale entries; None if none."""
        while ready:
            queue_seq, job_id = ready[0]
            job = self._jobs.get(job_id)
            if (
                job is not None
                and job.removed_ms is None
                and job.status is JobStatus.IN_QUEUE
                and job.queue_seq == queue_seq
            ):
                return job
            heapq.heappop(ready)
        return None

    def _begin_attempt(self, job: Job, record: dict, at: int) -> int:
        """Move the job IN_PROGRESS and set its execution timeout, which it returns."""
        job.status = JobStatus.IN_PROGRESS
        job.started_ms = at
        job.history.append((JobStatus.IN_PROGRESS, at))
        policy_timeout = _policy(job.body).get("executionTimeout")
        if policy_timeout is not None:
            job.timeout_ms = policy_timeout
        elif record["timeout"] > 0:
            job.timeout_ms = record["timeout"]
        else:
            job.timeout_ms = DEFAULT_EXECUTION_TIMEOUT_MS
        return job.timeout_ms

    def _start(self, job: Job, record: dict, at: int) -> None:
        timeout_ms = self._begin_attempt(job, record, at)
        work = ExecutionInput(
            job_id=job.id,
            endpoint_id=job.endpoint_id,
            attempt=job.attempt,
            behavior=job.behavior.model_copy(deep=True),
        )
        execution = self._worker.execute(work)
        self._executions[job.id] = execution
        if execution.stream is not None:
            # Yield k of n is due at start + (k + 1)/n of the execution, the last as it ends;
            # a failing stream fails one interval after its last yield, so its n yields
            # take n + 1 intervals (`stream_failure_retry: first attempt status 2`).
            count = len(execution.stream)
            intervals = count + (execution.outcome is JobStatus.FAILED)
            for index in range(count):
                due = at + round((index + 1) * execution.duration_ms / intervals)
                self._push(due, _Kind.CHUNK, job, chunk=index)
        self._push(at + execution.duration_ms, _Kind.FINISH, job)
        self._push(at + timeout_ms, _Kind.TIMEOUT, job)

    def _end(
        self,
        job: Job,
        status: JobStatus,
        at: int,
        *,
        output: object,
        error: str | None,
        hold_ms: int = 0,
        by_worker: bool = False,
    ) -> None:
        """End the job. A running job's slot is freed, or with `hold_ms` > 0 held until a
        RELEASE timer that long from now. An external attempt ended by anything but its
        worker's result is signalled to stop."""
        was_running = job.status is JobStatus.IN_PROGRESS
        if was_running and self._is_external(job) and not by_worker:
            self._signal_stop(job)
        job.status = status
        job.ended_ms = at
        job.output = output
        job.error = error
        job.history.append((status, at))
        counters = self._counter(job.endpoint_id)
        if status is JobStatus.COMPLETED:
            counters["completed"] += 1
        elif status in (JobStatus.FAILED, JobStatus.TIMED_OUT):
            counters["failed"] += 1
        retention = RUNSYNC_RETENTION_MS if job.sync else RUN_RETENTION_MS
        self._push(at + retention, _Kind.RETENTION, job)
        self._wake_readers(job)
        self._release_job_waiters(job.id, status_body(job))
        if was_running and hold_ms > 0:
            self._running.get(job.endpoint_id, set()).discard(job.id)
            self._executions.pop(job.id, None)
            self._draining.setdefault(job.endpoint_id, set()).add((job.id, job.attempt))
            self._push(at + hold_ms, _Kind.RELEASE, job)
        elif was_running:
            self._free_slot(job, at)

    def _remove(self, job: Job, reason: Literal["ttl", "retention", "purge"], at: int) -> None:
        job.removed_ms = at
        job.removed_reason = reason
        self._retry_overrides.pop(job.id, None)
        self._yielded.pop(job.id, None)
        self._unread.pop(job.id, None)
        self._release_job_waiters(job.id, None)
        if job.status is JobStatus.IN_PROGRESS:
            if self._is_external(job):
                self._signal_stop(job)
            self._free_slot(job, at)

    def _free_slot(self, job: Job, at: int) -> None:
        self._running.get(job.endpoint_id, set()).discard(job.id)
        self._executions.pop(job.id, None)
        self._claim(job.endpoint_id, at)

    def _drop_endpoint(self, endpoint_id: str) -> None:
        # The deleted endpoint's jobs are forgotten, but their ids stay in `_issued`, so a
        # lookup on that endpoint id answers JobGone. Routes 404 the endpoint first anyway.
        for job_id in self._by_endpoint.pop(endpoint_id, []):
            self._jobs.pop(job_id, None)
            self._executions.pop(job_id, None)
            self._yielded.pop(job_id, None)
            self._unread.pop(job_id, None)
            self._status_reads.pop(job_id, None)
            self._retry_overrides.pop(job_id, None)
            self._taken_by.pop(job_id, None)
            self._runs.pop(job_id, None)
            self._release_job_waiters(job_id, None)
        self._end_polls(lambda poll: poll.endpoint_id == endpoint_id)
        self._seen_workers.pop(endpoint_id, None)
        for key in [key for key in self._stop_queues if key[0] == endpoint_id]:
            del self._stop_queues[key]
        self._ready.pop(endpoint_id, None)
        self._external_ready.pop(endpoint_id, None)
        self._running.pop(endpoint_id, None)
        self._draining.pop(endpoint_id, None)
        self._counters.pop(endpoint_id, None)
        self._behaviors.forget_endpoint(endpoint_id)

    def _lookup(self, endpoint_id: str, job_id: str, *, foreign_is_gone: bool = False) -> Job:
        issued_on = self._issued.get(job_id)
        if issued_on != endpoint_id:
            if foreign_is_gone and issued_on is not None:
                raise JobGone(job_id)
            raise JobUnknown(job_id)
        job = self._jobs.get(job_id)
        if job is None or job.removed_ms is not None:
            raise JobGone(job_id)
        return job

    def _endpoint_jobs(self, endpoint_id: str) -> list[Job]:
        # `_by_endpoint` is appended under the lock as ids are issued: submit_seq order.
        return [self._jobs[job_id] for job_id in self._by_endpoint.get(endpoint_id, [])]

    def _busy(self, endpoint_id: str) -> int:
        """Slots in use: running jobs plus timed-out attempts whose handler still runs."""
        return len(self._running.get(endpoint_id, ())) + len(self._draining.get(endpoint_id, ()))

    def _counter(self, endpoint_id: str) -> dict[str, int]:
        return self._counters.setdefault(endpoint_id, {"completed": 0, "failed": 0, "retried": 0})

    def _record(self, job: Job) -> dict:
        removed = None
        if job.removed_ms is not None:
            removed = {"atMs": job.removed_ms, "reason": job.removed_reason}
        return {
            "id": job.id,
            "endpointId": job.endpoint_id,
            "sync": job.sync,
            "status": job.status.value,
            "attempt": job.attempt,
            "request": _redacted(job.body),
            "behavior": job.behavior.model_dump(mode="json"),
            "output": copy.deepcopy(job.output),
            "error": job.error,
            "statusReads": self._status_reads.get(job.id, 0),
            # The worker that took the current attempt, for an external one.
            "workerId": self._taken_by.get(job.id),
            "history": [{"status": s.value, "atMs": at} for s, at in job.history],
            "removed": removed,
        }

    # --- stream reads ---------------------------------------------------------------

    def _claim_unread(self, job: Job) -> list[int]:
        """Take every unread chunk's position, oldest first."""
        unread = self._unread.get(job.id)
        if not unread:
            return []
        claimed = list(unread)
        unread.clear()
        return claimed

    def _answer_watch(
        self, job: Job, position: int, loop: asyncio.AbstractEventLoop, future: asyncio.Future
    ) -> bool:
        """Resolve an OpenAI watch if it has chunks past `position` or the job is terminal."""
        fresh = self._yielded.get(job.id, [])[position:]
        if not fresh and job.status not in TERMINAL:
            return False
        body = {"status": job.status.value, "chunks": fresh}
        try:
            loop.call_soon_threadsafe(_resolve, future, body)
        except RuntimeError:
            pass  # the watcher's loop is closed; nothing claims, so nothing is lost
        return True

    def _wake_readers(self, job: Job) -> None:
        """Answer waiting /stream readers, oldest first: each claims what is unread, and on
        a terminal job every reader answers (later ones with an empty stream). OpenAI
        watchers answer whenever they have chunks to read or the job is terminal."""
        terminal = job.status in TERMINAL
        for waiter_id in sorted(self._waiters_by_job.get(job.id, ())):
            waiter = self._waiters.get(waiter_id)
            if waiter is None:
                continue  # answered by a nested wake-up (a claim returned by _unclaim)
            if waiter.kind == "openai":
                if self._answer_watch(job, waiter.position, waiter.loop, waiter.future):
                    self._detach(waiter_id)
                continue
            if waiter.kind != "stream":
                continue
            claimed = self._claim_unread(job)
            if claimed or terminal:
                self._detach(waiter_id)
                self._deliver(waiter.loop, waiter.future, job, claimed)

    def _deliver(
        self,
        loop: asyncio.AbstractEventLoop,
        future: asyncio.Future,
        job: Job,
        claimed: list[int],
    ) -> None:
        """Resolve a /stream read on its loop. If the reader is gone by then, its claim goes
        back among the unread chunks in yield order, so a disconnect never loses a chunk."""
        yielded = self._yielded.get(job.id, [])
        body = {"status": job.status.value, "stream": [{"output": yielded[i]} for i in claimed]}
        attempt = job.attempt

        def resolve() -> None:
            if not future.done():
                future.set_result(body)
            elif claimed:
                self._unclaim(job.id, attempt, claimed)

        try:
            loop.call_soon_threadsafe(resolve)
        except RuntimeError:
            # The reader's loop is closed: nobody will read the claim, so return it now.
            self._unclaim(job.id, attempt, claimed)

    def _unclaim(self, job_id: str, attempt: int, claimed: list[int]) -> None:
        with self._cond:
            job = self._jobs.get(job_id)
            if job is None or job.removed_ms is not None or job.attempt != attempt:
                return
            unread = self._unread.setdefault(job_id, [])
            unread[:] = sorted({*unread, *claimed})
            self._wake_readers(job)

    # --- worker polls ---------------------------------------------------------------

    def _is_external(self, job: Job) -> bool:
        return job.behavior.worker == "external"

    def _held(self, endpoint_id: str, worker_id: str, job_id: str) -> Job | None:
        """The job if its live attempt is external and held by `worker_id`, else None."""
        job = self._jobs.get(job_id)
        if (
            job is None
            or job.endpoint_id != endpoint_id
            or job.removed_ms is not None
            or job.status is not JobStatus.IN_PROGRESS
            or not self._is_external(job)
            or self._taken_by.get(job_id) != worker_id
        ):
            return None
        return job

    def _add_poll(self, poll: _Poll) -> int:
        poll_id = next(self._waiter_ids)
        self._polls[poll_id] = poll
        poll.future.add_done_callback(lambda done: self._drop_poll(poll_id, done))
        return poll_id

    def _drop_poll(self, poll_id: int, future: asyncio.Future) -> None:
        """Done-callback, as `_drop_waiter`: forget a poll whose future is settled."""
        with self._cond:
            poll = self._polls.get(poll_id)
            if poll is not None and poll.future is future:
                del self._polls[poll_id]

    def _end_polls(self, matches: Callable[[_Poll], bool]) -> None:
        """Answer matching polls with nothing (`[]`)."""
        for poll_id in [poll_id for poll_id, poll in self._polls.items() if matches(poll)]:
            poll = self._polls.pop(poll_id)
            try:
                poll.loop.call_soon_threadsafe(_resolve, poll.future, [])
            except RuntimeError:
                pass  # the poll's loop is closed; it claimed nothing

    def _deliver_take(self, poll_id: int, jobs: list[Job]) -> None:
        """Resolve a take with the jobs it claimed that are still held when it resolves:
        a job cancelled, reset or deleted in between, or any after shutdown, never reaches
        the worker. If the poll is gone by then, the claim goes back to the front of the
        queue (plan 5, decision 8)."""
        poll = self._polls.pop(poll_id)
        body = [{"id": job.id, "input": copy.deepcopy(job.body.get("input"))} for job in jobs]
        claim = [(job.id, job.attempt) for job in jobs]
        endpoint_id, worker_id, future = poll.endpoint_id, poll.worker_id, poll.future

        def resolve() -> None:
            with self._cond:
                now = self._begin_read()
                if future.done():
                    self._unclaim_take(endpoint_id, worker_id, claim)
                elif self._shut_down:
                    future.set_result([])
                else:
                    held = {
                        job_id
                        for job_id, attempt in claim
                        if (job := self._held(endpoint_id, worker_id, job_id)) is not None
                        and job.attempt == attempt
                    }
                    future.set_result([item for item in body if item["id"] in held])
                self._finish_op(now)

        try:
            poll.loop.call_soon_threadsafe(resolve)
        except RuntimeError:
            self._unclaim_take(endpoint_id, worker_id, claim)

    def _unclaim_take(
        self, endpoint_id: str, worker_id: str, claim: Sequence[tuple[str, int | None]]
    ) -> None:
        """Return taken jobs to the external ready set at their old place, as if never
        taken; each (job id, attempt) still IN_PROGRESS under `worker_id`. The returned
        run's timers lapse; its ttl does not restart."""
        returned = False
        for job_id, attempt in claim:
            job = self._held(endpoint_id, worker_id, job_id)
            if job is None or (attempt is not None and job.attempt != attempt):
                continue
            job.status = JobStatus.IN_QUEUE
            job.started_ms = None
            job.timeout_ms = None
            if job.history and job.history[-1][0] is JobStatus.IN_PROGRESS:
                job.history.pop()
            self._running.get(endpoint_id, set()).discard(job_id)
            self._taken_by.pop(job_id, None)
            self._runs[job_id] = self._runs.get(job_id, 0) + 1
            ready = self._external_ready.setdefault(endpoint_id, [])
            heapq.heappush(ready, (job.queue_seq, job_id))
            returned = True
        if returned:
            self._claim(endpoint_id, self._clock.now_ms())

    def _signal_stop(self, job: Job) -> None:
        """Queue a stop for the worker holding the job's attempt and wake its stop poll."""
        worker_id = self._taken_by.get(job.id)
        if worker_id is None:
            return
        key = (job.endpoint_id, worker_id)
        self._stop_queues.setdefault(key, []).append(job.id)
        for poll_id, poll in self._polls.items():
            if poll.kind == "stop" and (poll.endpoint_id, poll.worker_id) == key:
                self._deliver_stops(poll_id)
                return

    def _deliver_stops(self, poll_id: int) -> None:
        """Resolve a stop poll with its worker's queued ids; ids that reach a poll that is
        gone go back to the front of the queue. An id whose job this worker took again
        (a retry) before the poll resolves is dropped: stops target only ended attempts,
        and the SDK stops whatever task runs under the job id."""
        poll = self._polls.pop(poll_id)
        key = (poll.endpoint_id, poll.worker_id)
        ids = self._stop_queues.pop(key, [])
        future = poll.future

        def resolve() -> None:
            with self._cond:
                live = [job_id for job_id in ids if self._held(*key, job_id) is None]
                if future.done():
                    self._requeue_stops(key, live)
                else:
                    future.set_result(live)

        try:
            poll.loop.call_soon_threadsafe(resolve)
        except RuntimeError:
            self._requeue_stops(key, ids)

    def _requeue_stops(self, key: tuple[str, str], ids: list[str]) -> None:
        """Return undelivered stop signals to the front of the worker's queue, keeping
        only those whose stopped attempt is still the job's latest: not after a reset,
        endpoint deletion or a retry."""
        worker_id = key[1]
        kept = [
            job_id
            for job_id in ids
            if (job := self._jobs.get(job_id)) is not None
            and self._taken_by.get(job_id) == worker_id
            and (job.removed_ms is not None or job.status in TERMINAL)
        ]
        if not kept:
            return
        queue = self._stop_queues.setdefault(key, [])
        queue[:0] = kept
        for poll_id, poll in self._polls.items():
            if poll.kind == "stop" and (poll.endpoint_id, poll.worker_id) == key:
                self._deliver_stops(poll_id)
                return

    # --- waiters --------------------------------------------------------------------

    def _release_job_waiters(self, job_id: str, value: dict | None) -> None:
        """Resolve the job's waiters with `value`; a terminal body goes to runsync waiters
        only (stream readers were answered by `_wake_readers`), None to every waiter."""
        for waiter_id in list(self._waiters_by_job.get(job_id, ())):
            if value is not None and self._waiters[waiter_id].kind != "runsync":
                continue
            self._release(waiter_id, value)

    def _release(self, waiter_id: int, value: dict | BaseException | None) -> None:
        """Detach a waiter under the lock and resolve its future on its own loop."""
        waiter = self._detach(waiter_id)
        if waiter is None:
            return
        try:
            if isinstance(value, BaseException):
                waiter.loop.call_soon_threadsafe(_fail, waiter.future, value)
            else:
                waiter.loop.call_soon_threadsafe(_resolve, waiter.future, value)
        except RuntimeError:
            # The waiter's loop is closed, so nothing can await its future any more.
            pass

    def _drop_waiter(self, waiter_id: int, future: asyncio.Future) -> None:
        """Done-callback: a cancelled (or resolved) future no longer needs its waiter.

        The callback runs later on the waiter's loop, so the id may by then belong to
        another waiter; detach only if the registered waiter still owns this future.
        """
        with self._cond:
            waiter = self._waiters.get(waiter_id)
            if waiter is not None and waiter.future is future:
                self._detach(waiter_id)

    def _detach(self, waiter_id: int) -> _Waiter | None:
        waiter = self._waiters.pop(waiter_id, None)
        if waiter is not None:
            siblings = self._waiters_by_job[waiter.job_id]
            siblings.discard(waiter_id)
            if not siblings:
                del self._waiters_by_job[waiter.job_id]
        return waiter

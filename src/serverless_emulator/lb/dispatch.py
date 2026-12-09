"""Worker registration and request dispatch for load-balanced endpoints."""

from __future__ import annotations

import asyncio
import builtins
import itertools
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING

import httpx

from serverless_emulator.errors import ProblemError
from serverless_emulator.jobs.scheduler import Scheduler
from serverless_emulator.lb.affinity import Affinity
from serverless_emulator.lb.behaviors import LbBehavior, LbBehaviors
from serverless_emulator.lb.log import RequestEntry, RequestLog, RequestOutcome
from serverless_emulator.lb.workers import LbWorker, default_health_url, health_from_status
from serverless_emulator.store import Store

if TYPE_CHECKING:
    from serverless_emulator.lb.health import LbTimings


def _default_client() -> httpx.Client:
    return httpx.Client(trust_env=False)


@dataclass
class Lease:
    """A dispatched request: either an external worker lease or a scripted response."""

    worker: LbWorker | None = None
    generation: int = 0
    behavior: LbBehavior | None = None
    _released: bool = field(default=False, init=False, repr=False, compare=False)


@dataclass(frozen=True)
class Ending:
    """A response produced by the platform rather than by a worker or script."""

    status: int
    title: str
    detail: str
    code: str | None = None
    # How the request log records it; metadata, so equality is about the response alone.
    outcome: RequestOutcome = field(default="no_workers", compare=False)


ENDPOINT_GONE = Ending(404, "Not Found", "endpoint not found")
PAUSED = Ending(
    409,
    "Conflict",
    "The endpoint is paused: its workers.max is 0.",
    "ENDPOINT_PAUSED",
    outcome="rejected",
)
RESET = Ending(503, "Service Unavailable", "The emulator was reset.")
SHUTDOWN = Ending(503, "Service Unavailable", "The emulator is shutting down.")
PROCESSING_TIMEOUT = Ending(
    504, "Gateway Timeout", "The worker did not respond in time.", outcome="timeout"
)
# Statuses and titles are probed. The probe redacts `detail`; these are the emulator's own
# wording, led by the reasons the public docs name.
AFFINITY_WORKER_GONE = Ending(
    404,
    "Not Found",
    "affinity_worker_gone: the requested worker is not registered on this endpoint.",
    outcome="rejected",
)
AFFINITY_TIMEOUT = Ending(
    400, "Bad Request", "worker_timeout: timed out waiting for worker.", outcome="timeout"
)


@dataclass
class _Waiter:
    endpoint_id: str
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future[Lease | Ending]
    value: Lease | Ending | None = None  # set for a pending scripted response
    timer_id: int | None = None  # a scripted delay or a strict-affinity deadline
    affinity: Affinity | None = None


class LbPlatform:
    """All LB state, guarded by the scheduler's condition (and thus `Store.lock`)."""

    def __init__(self, scheduler: Scheduler, store: Store, timings: LbTimings) -> None:
        self._scheduler = scheduler
        self._store = store
        self._timings = timings
        self.workers: dict[str, dict[str, LbWorker]] = {}
        self.client_factory: Callable[[], httpx.Client] = _default_client
        self._next_order = 1
        self._next_generation = 1
        self._behaviors = LbBehaviors()
        self.request_log = RequestLog()
        self._waiter_ids = itertools.count(1)
        self._waiters: dict[int, _Waiter] = {}
        # Unpinned and soft-affinity waiters, FIFO per endpoint.
        self._external_waiters: dict[str, deque[int]] = {}
        # Strict-affinity waiters, FIFO per (endpoint, worker id).
        self._strict_waiters: dict[tuple[str, str], deque[int]] = {}
        self._scripted_waiters: dict[str, set[int]] = {}
        self._track_ids = itertools.count(1)
        self._tracked: dict[int, tuple[str, Callable[[Ending], None]]] = {}
        # Armed processing deadlines of relayed requests, by scheduler timer id.
        self._deadlines: dict[int, str] = {}
        self._shut_down = False

    # --- workers --------------------------------------------------------------------

    def register(
        self,
        endpoint_id: str,
        worker_id: str,
        url: str,
        health_url: str | None,
        max_concurrency: int | None,
    ) -> LbWorker:
        with self._scheduler.lock:
            # The control route checked before reading and validating its body. Check again
            # here so deletion between that check and this write cannot register a worker.
            record = self._store.endpoints.get(endpoint_id)
            if record is None:
                raise ProblemError(404, "Not Found", "Endpoint not found.")
            if record["type"] != "LOAD_BALANCER":
                raise ProblemError(
                    409, "Conflict", "Worker routes apply to load-balanced endpoints only."
                )
            old = self.workers.get(endpoint_id, {}).get(worker_id)
            generation = self._next_generation
            self._next_generation += 1
            worker = LbWorker(
                endpoint_id=endpoint_id,
                worker_id=worker_id,
                url=url,
                health_url=default_health_url(url) if health_url is None else health_url,
                max_concurrency=max_concurrency,
                generation=generation,
                order=self._next_order if old is None else old.order,
                health="unhealthy",
                ever_ready=False,
                in_flight=0,
            )
            if old is None:
                self._next_order += 1
            self.workers.setdefault(endpoint_id, {})[worker_id] = worker
            self._workers_changed(endpoint_id)
            return replace(worker)

    def remove(self, endpoint_id: str, worker_id: str) -> bool:
        with self._scheduler.lock:
            registered = self.workers.get(endpoint_id, {})
            worker = registered.pop(worker_id, None)
            if worker is None:
                return False
            if not registered:
                self.workers.pop(endpoint_id, None)
            # Assumed: waiters pinned to a removed worker end at once, as an unknown id does.
            for waiter_id in list(self._strict_waiters.get((endpoint_id, worker_id), ())):
                waiter = self._detach(waiter_id)
                if waiter is not None:
                    self._send(waiter.loop, waiter.future, AFFINITY_WORKER_GONE)
            self._workers_changed(endpoint_id)
            return True

    def get(self, endpoint_id: str, worker_id: str) -> LbWorker | None:
        with self._scheduler.lock:
            worker = self.workers.get(endpoint_id, {}).get(worker_id)
            return replace(worker) if worker is not None else None

    def list(self, endpoint_id: str) -> builtins.list[LbWorker]:
        with self._scheduler.lock:
            return [
                replace(worker)
                for worker in sorted(
                    self.workers.get(endpoint_id, {}).values(), key=lambda item: item.order
                )
            ]

    def snapshot(self) -> builtins.list[LbWorker]:
        """Copies of all workers in registration order, for probes outside the lock."""
        with self._scheduler.lock:
            return [
                replace(worker)
                for worker in sorted(
                    (
                        worker
                        for registered in self.workers.values()
                        for worker in registered.values()
                    ),
                    key=lambda item: item.order,
                )
            ]

    def apply_health(
        self, endpoint_id: str, worker_id: str, generation: int, status: int | None
    ) -> None:
        """Apply a probe outcome (HTTP status, or None for a connection error or timeout).

        The status maps to health here, under the lock, so a probe that started before the
        worker's first ready answer cannot demote it.
        """
        with self._scheduler.lock:
            worker = self.workers.get(endpoint_id, {}).get(worker_id)
            if worker is None or worker.generation != generation:
                return
            health = health_from_status(status, worker.ever_ready)
            worker.health = health
            if health == "ready":
                worker.ever_ready = True
            self._workers_changed(endpoint_id)

    def _workers_changed(self, endpoint_id: str) -> None:
        self._dispatch(endpoint_id)

    # --- behaviors ------------------------------------------------------------------

    def set_default_behavior(self, endpoint_id: str, behavior: LbBehavior) -> None:
        with self._scheduler.lock:
            self._behaviors.set_default(endpoint_id, behavior)

    def clear_default_behavior(self, endpoint_id: str) -> None:
        with self._scheduler.lock:
            self._behaviors.clear_default(endpoint_id)

    def queue_behaviors(self, endpoint_id: str, behaviors: builtins.list[LbBehavior]) -> None:
        with self._scheduler.lock:
            self._behaviors.queue(endpoint_id, behaviors)

    # --- dispatch -------------------------------------------------------------------

    def acquire(
        self,
        endpoint_id: str,
        loop: asyncio.AbstractEventLoop,
        affinity: Affinity | None = None,
    ) -> asyncio.Future[Lease | Ending]:
        """Wait for a scripted response or a worker lease; `affinity` steers only the latter."""
        with self._scheduler.lock:
            future: asyncio.Future[Lease | Ending] = loop.create_future()
            if self._shut_down:
                self._send(loop, future, SHUTDOWN)
                return future
            record = self._store.endpoints.get(endpoint_id)
            if record is None or record["type"] != "LOAD_BALANCER":
                self._send(loop, future, ENDPOINT_GONE)
                return future
            if record["workers"]["max"] == 0:
                self._send(loop, future, PAUSED)
                return future

            behavior = self._behaviors.select(endpoint_id)
            if behavior.worker == "scripted":
                if behavior.delayMs == 0:
                    self._send(loop, future, Lease(behavior=behavior))
                    return future
                value: Lease | Ending = (
                    PROCESSING_TIMEOUT
                    if behavior.delayMs > self._timings.processing_timeout_ms
                    else Lease(behavior=behavior)
                )
                delay_ms = min(behavior.delayMs, self._timings.processing_timeout_ms)
                waiter_id = self._add_waiter(
                    _Waiter(endpoint_id, loop, future, value), scripted=True
                )
                waiter = self._waiters[waiter_id]
                waiter.timer_id = self._scheduler.call_at(
                    self._scheduler.now_ms() + delay_ms,
                    lambda _due_ms: self._scripted_done(waiter_id),
                )
                return future

            if affinity is not None and affinity.mode == "strict":
                key = (endpoint_id, affinity.worker_id)
                if affinity.worker_id not in self.workers.get(endpoint_id, {}):
                    self._send(loop, future, AFFINITY_WORKER_GONE)
                    return future
                waiter_id = self._add_waiter(_Waiter(endpoint_id, loop, future, affinity=affinity))
                self._strict_waiters.setdefault(key, deque()).append(waiter_id)
                self._waiters[waiter_id].timer_id = self._scheduler.call_at(
                    self._scheduler.now_ms() + self._timings.affinity_timeout_ms,
                    lambda _due_ms: self._affinity_expired(waiter_id),
                )
            else:
                waiter_id = self._add_waiter(_Waiter(endpoint_id, loop, future, affinity=affinity))
                self._external_waiters.setdefault(endpoint_id, deque()).append(waiter_id)
            self._dispatch(endpoint_id)
            return future

    def release(self, lease: Lease) -> None:
        """Release a worker lease once; scripted and stale-generation leases change nothing."""
        with self._scheduler.lock:
            leased_worker = lease.worker
            if leased_worker is None or lease._released:
                return
            lease._released = True
            worker = self.workers.get(leased_worker.endpoint_id, {}).get(leased_worker.worker_id)
            if worker is not None and worker.generation == lease.generation:
                worker.in_flight -= 1
            self._dispatch(leased_worker.endpoint_id)

    def pending(self) -> int:
        """Requests waiting for a worker or a scripted delay, or relayed and awaiting headers."""
        with self._scheduler.lock:
            return len(self._waiters) + len(self._deadlines)

    def log_request(self, entry: RequestEntry) -> None:
        """Log a request only while its endpoint still exists."""
        with self._scheduler.lock:
            if entry.endpoint_id in self._store.endpoints:
                self.request_log.record(entry.endpoint_id, entry)

    def requests(self, endpoint_id: str) -> builtins.list[RequestEntry]:
        with self._scheduler.lock:
            return self.request_log.entries(endpoint_id)

    def _add_waiter(self, waiter: _Waiter, *, scripted: bool = False) -> int:
        waiter_id = next(self._waiter_ids)
        self._waiters[waiter_id] = waiter
        if scripted:
            self._scripted_waiters.setdefault(waiter.endpoint_id, set()).add(waiter_id)
        waiter.future.add_done_callback(lambda done: self._drop_waiter(waiter_id, done))
        return waiter_id

    def _drop_waiter(self, waiter_id: int, future: asyncio.Future[Lease | Ending]) -> None:
        with self._scheduler.lock:
            waiter = self._waiters.get(waiter_id)
            if waiter is not None and waiter.future is future:
                self._detach(waiter_id)

    def _detach(self, waiter_id: int) -> _Waiter | None:
        waiter = self._waiters.pop(waiter_id, None)
        if waiter is None:
            return None
        if waiter.affinity is not None and waiter.affinity.mode == "strict":
            _dequeue(
                self._strict_waiters, (waiter.endpoint_id, waiter.affinity.worker_id), waiter_id
            )
        else:
            _dequeue(self._external_waiters, waiter.endpoint_id, waiter_id)
        scripted = self._scripted_waiters.get(waiter.endpoint_id)
        if scripted is not None:
            scripted.discard(waiter_id)
            if not scripted:
                self._scripted_waiters.pop(waiter.endpoint_id, None)
        if waiter.timer_id is not None:
            self._scheduler.cancel_call(waiter.timer_id)
        return waiter

    def _scripted_done(self, waiter_id: int) -> None:
        with self._scheduler.lock:
            waiter = self._detach(waiter_id)
            if waiter is None:
                return
            assert waiter.value is not None
            self._send(waiter.loop, waiter.future, waiter.value)

    def _affinity_expired(self, waiter_id: int) -> None:
        # Every change that frees a worker dispatches under this lock, so a waiter still
        # attached here is one its worker could not serve in time.
        with self._scheduler.lock:
            waiter = self._detach(waiter_id)
            if waiter is not None:
                self._send(waiter.loop, waiter.future, AFFINITY_TIMEOUT)

    def _queue_head(self, queued: deque[int] | None) -> int | None:
        """The id of the first live waiter in `queued`, dropping stale or done ones first.

        The head stays in place for `_detach`, which pops it in O(1).
        """
        while queued:
            waiter_id = queued[0]
            waiter = self._waiters.get(waiter_id)
            if waiter is None:
                queued.popleft()
            elif waiter.future.done():
                # Cancelled by a client that left; its done-callback has not run yet.
                self._detach(waiter_id)
            else:
                return waiter_id
        return None

    def _dispatch(self, endpoint_id: str) -> None:
        if self._shut_down:
            return
        record = self._store.endpoints.get(endpoint_id)
        if record is None or record["type"] != "LOAD_BALANCER" or record["workers"]["max"] == 0:
            return
        registered = self.workers.get(endpoint_id, {})
        active = sorted(
            (worker for worker in registered.values() if worker.health == "ready"),
            key=lambda worker: worker.order,
        )[: record["workers"]["max"]]
        while True:
            available = [
                worker
                for worker in active
                if worker.max_concurrency is None or worker.in_flight < worker.max_concurrency
            ]
            if not available:
                return
            # The oldest servable waiter goes first: the plain queue's head, or the head of
            # a strict queue whose worker is available.
            candidates: list[tuple[int, LbWorker | None]] = []
            plain = self._queue_head(self._external_waiters.get(endpoint_id))
            if plain is not None:
                candidates.append((plain, None))
            for worker in available:
                strict = self._queue_head(self._strict_waiters.get((endpoint_id, worker.worker_id)))
                if strict is not None:
                    candidates.append((strict, worker))
            if not candidates:
                return
            waiter_id, target = min(candidates, key=lambda item: item[0])
            waiter = self._waiters[waiter_id]
            if target is None:
                soft = waiter.affinity.worker_id if waiter.affinity is not None else None
                target = next((worker for worker in available if worker.worker_id == soft), None)
            if target is None:
                # Assumed (not probed): fewest in flight, ties to the earliest-registered.
                target = min(available, key=lambda item: (item.in_flight, item.order))
            target.in_flight += 1
            lease = Lease(worker=replace(target), generation=target.generation)
            self._detach(waiter_id)
            self._send(waiter.loop, waiter.future, lease)

    def _send(
        self,
        loop: asyncio.AbstractEventLoop,
        future: asyncio.Future[Lease | Ending],
        value: Lease | Ending,
    ) -> None:
        lease = value if isinstance(value, Lease) and value.worker is not None else None

        def resolve() -> None:
            if not future.done():
                future.set_result(value)
            elif lease is not None:
                # The client left after dispatch but before this callback ran. Nobody owns
                # the claim now, so return its worker slot instead of leaking in_flight.
                self.release(lease)

        try:
            loop.call_soon_threadsafe(resolve)
        except RuntimeError:
            if lease is not None:
                self.release(lease)

    # --- in-flight requests ---------------------------------------------------------

    def track(self, endpoint_id: str, cancel: Callable[[Ending], None]) -> int | Ending:
        """Register an in-flight request (uploading its body, or relayed to a worker) for
        lifecycle cancellation: endpoint deletion, reset and shutdown call `cancel` once.

        Returns the ending instead when the request is already over. `cancel` is called
        under the platform lock, so it must only schedule work on the request's event loop
        and must never raise.
        """
        with self._scheduler.lock:
            if self._shut_down:
                return SHUTDOWN
            record = self._store.endpoints.get(endpoint_id)
            if record is None or record["type"] != "LOAD_BALANCER":
                return ENDPOINT_GONE
            track_id = next(self._track_ids)
            self._tracked[track_id] = (endpoint_id, cancel)
            return track_id

    def untrack(self, track_id: int) -> None:
        """Forget an in-flight request; an unknown or already-ended id is ignored."""
        with self._scheduler.lock:
            self._tracked.pop(track_id, None)

    def _cancel_tracked(self, ending: Ending, endpoint_id: str | None = None) -> None:
        selected = [
            (track_id, cancel)
            for track_id, (tracked_endpoint, cancel) in self._tracked.items()
            if endpoint_id is None or tracked_endpoint == endpoint_id
        ]
        for track_id, _ in selected:
            self._tracked.pop(track_id, None)
        for _, cancel in selected:
            cancel(ending)

    def arm_deadline(self, endpoint_id: str, due_ms: int, on_timeout: Callable[[int], None]) -> int:
        """Arm a relayed request's processing deadline; it counts as pending until disarmed.

        `on_timeout` runs under the scheduler lock, after the deadline is disarmed.
        """
        with self._scheduler.lock:

            def fire(fired_ms: int) -> None:
                self._deadlines.pop(timer_id, None)
                on_timeout(fired_ms)

            timer_id = self._scheduler.call_at(due_ms, fire)
            self._deadlines[timer_id] = endpoint_id
            return timer_id

    def disarm_deadline(self, timer_id: int) -> None:
        """Cancel a processing deadline. Idempotent: a fired or unknown id is ignored."""
        with self._scheduler.lock:
            self._deadlines.pop(timer_id, None)
            self._scheduler.cancel_call(timer_id)

    def _disarm_deadlines(self, endpoint_id: str | None = None) -> None:
        for timer_id, armed_endpoint in list(self._deadlines.items()):
            if endpoint_id is None or armed_endpoint == endpoint_id:
                self.disarm_deadline(timer_id)

    # --- endpoint and emulator lifecycle --------------------------------------------

    def endpoint_changed(self, endpoint_id: str) -> None:
        with self._scheduler.lock:
            record = self._store.endpoints.get(endpoint_id)
            if record is None or record["type"] != "LOAD_BALANCER":
                self._forget_endpoint(endpoint_id)
            elif record["workers"]["max"] == 0:
                # Every waiter for a worker ends, in arrival order; scripted delays run on.
                waiting = [
                    *self._external_waiters.get(endpoint_id, ()),
                    *(
                        waiter_id
                        for (queued_endpoint, _), queued in self._strict_waiters.items()
                        if queued_endpoint == endpoint_id
                        for waiter_id in queued
                    ),
                ]
                for waiter_id in sorted(waiting):
                    waiter = self._detach(waiter_id)
                    if waiter is not None:
                        self._send(waiter.loop, waiter.future, PAUSED)
            else:
                self._dispatch(endpoint_id)

    def forget_endpoint(self, endpoint_id: str) -> None:
        with self._scheduler.lock:
            self._forget_endpoint(endpoint_id)

    def _forget_endpoint(self, endpoint_id: str) -> None:
        for waiter_id, waiter in list(self._waiters.items()):
            if waiter.endpoint_id == endpoint_id:
                detached = self._detach(waiter_id)
                if detached is not None:
                    self._send(detached.loop, detached.future, ENDPOINT_GONE)
        self._cancel_tracked(ENDPOINT_GONE, endpoint_id)
        self._disarm_deadlines(endpoint_id)
        self.workers.pop(endpoint_id, None)
        self._behaviors.forget_endpoint(endpoint_id)
        self.request_log.forget(endpoint_id)

    def reset(self) -> None:
        with self._scheduler.lock:
            self._end_all(RESET)
            self.workers.clear()
            self._behaviors.reset()
            self.request_log.clear()

    def shutdown(self) -> None:
        with self._scheduler.lock:
            self._shut_down = True
            self._end_all(SHUTDOWN)

    def _end_all(self, ending: Ending) -> None:
        for waiter_id in list(self._waiters):
            waiter = self._detach(waiter_id)
            if waiter is not None:
                self._send(waiter.loop, waiter.future, ending)
        self._cancel_tracked(ending)
        self._disarm_deadlines()


def _dequeue[K](queues: dict[K, deque[int]], key: K, waiter_id: int) -> None:
    """Remove `waiter_id` from `queues[key]`, dropping the queue once it is empty."""
    queued = queues.get(key)
    if queued is None:
        return
    # Dispatch detaches the head of a queue: drop it in O(1), so that draining a backlog is
    # linear. Any other waiter (a client that left) needs the scan.
    if queued and queued[0] == waiter_id:
        queued.popleft()
    elif waiter_id in queued:
        queued.remove(waiter_id)
    if not queued:
        queues.pop(key, None)

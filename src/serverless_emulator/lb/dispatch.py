"""The load-balancer worker registry; request dispatch is added by the next task."""

from __future__ import annotations

import builtins
from collections.abc import Callable

import httpx

from serverless_emulator.jobs.scheduler import Scheduler
from serverless_emulator.lb.workers import LbWorker, default_health_url, health_from_status


def _default_client() -> httpx.Client:
    return httpx.Client(trust_env=False)


class LbPlatform:
    """Worker records guarded by the scheduler's condition (and thus `Store.lock`)."""

    def __init__(self, scheduler: Scheduler) -> None:
        self._scheduler = scheduler
        self.workers: dict[str, dict[str, LbWorker]] = {}
        self.client_factory: Callable[[], httpx.Client] = _default_client
        self._next_order = 1

    def register(
        self,
        endpoint_id: str,
        worker_id: str,
        url: str,
        health_url: str | None,
        max_concurrency: int | None,
    ) -> LbWorker:
        with self._scheduler.lock:
            old = self.workers.get(endpoint_id, {}).get(worker_id)
            worker = LbWorker(
                endpoint_id=endpoint_id,
                worker_id=worker_id,
                url=url,
                health_url=default_health_url(url) if health_url is None else health_url,
                max_concurrency=max_concurrency,
                generation=1 if old is None else old.generation + 1,
                order=self._next_order if old is None else old.order,
                health="unhealthy",
                ever_ready=False,
                in_flight=0 if old is None else old.in_flight,
            )
            if old is None:
                self._next_order += 1
            self.workers.setdefault(endpoint_id, {})[worker_id] = worker
            self._workers_changed(endpoint_id)
            return worker

    def remove(self, endpoint_id: str, worker_id: str) -> bool:
        with self._scheduler.lock:
            registered = self.workers.get(endpoint_id, {})
            worker = registered.pop(worker_id, None)
            if worker is None:
                return False
            if not registered:
                self.workers.pop(endpoint_id, None)
            self._workers_changed(endpoint_id)
            return True

    def get(self, endpoint_id: str, worker_id: str) -> LbWorker | None:
        with self._scheduler.lock:
            return self.workers.get(endpoint_id, {}).get(worker_id)

    def list(self, endpoint_id: str) -> builtins.list[LbWorker]:
        with self._scheduler.lock:
            return sorted(self.workers.get(endpoint_id, {}).values(), key=lambda item: item.order)

    def snapshot(self) -> builtins.list[LbWorker]:
        """All workers in registration order, for health checks outside the registry lock."""
        with self._scheduler.lock:
            return sorted(
                (worker for registered in self.workers.values() for worker in registered.values()),
                key=lambda item: item.order,
            )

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
        """Task 4 (dispatch) fills this hook to re-select waiting requests."""

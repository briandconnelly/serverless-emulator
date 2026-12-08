"""Synchronous worker probes and the real-clock health polling thread."""

import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import httpx

from serverless_emulator.lb.dispatch import LbPlatform
from serverless_emulator.lb.workers import Health, LbWorker


@dataclass(frozen=True)
class LbTimings:
    processing_timeout_ms: int = 330_000
    health_interval_s: float = 1.0
    health_timeout_s: float = 5.0


def check_health(client: httpx.Client, worker: LbWorker, timeout_s: float) -> Health:
    try:
        response = client.get(worker.health_url, timeout=timeout_s)
    except httpx.HTTPError:
        return "unhealthy"
    if response.status_code == 200:
        return "ready"
    if response.status_code == 204:
        return "initializing"
    if worker.ever_ready:
        # Probed: a worker that answered 200 once stays routable on later non-200 HTTP answers.
        return "ready"
    return "unhealthy"


class HealthPoller:
    """Poll every worker generation on wall time, with at most one probe in flight for each."""

    def __init__(self, platform: LbPlatform, timings: LbTimings) -> None:
        self._platform = platform
        self._timings = timings
        self._stop_event = threading.Event()
        self._lifecycle_lock = threading.Lock()
        self._checks_lock = threading.Lock()
        self._in_flight: set[tuple[str, str, int]] = set()
        self._thread: threading.Thread | None = None
        self._client: httpx.Client | None = None
        self._executor: ThreadPoolExecutor | None = None

    def start(self) -> None:
        with self._lifecycle_lock:
            if self._thread is not None:
                return
            self._stop_event.clear()
            self._client = self._platform.client_factory()
            self._executor = ThreadPoolExecutor(max_workers=8, thread_name_prefix="lb-health-check")
            self._thread = threading.Thread(target=self._run, name="lb-health-poller", daemon=True)
            self._thread.start()

    def stop(self, timeout_s: float = 5.0) -> None:
        with self._lifecycle_lock:
            thread = self._thread
            if thread is None:
                return
            self._stop_event.set()
            thread.join(timeout_s)
            executor = self._executor
            client = self._client
            # Do not wait on in-flight probes: each ends within `health_timeout_s`.
            if executor is not None:
                executor.shutdown(wait=False, cancel_futures=True)
            if client is not None:
                client.close()
            self._thread = None
            self._executor = None
            self._client = None

    def _run(self) -> None:
        client = self._client
        executor = self._executor
        assert client is not None and executor is not None
        try:
            while not self._stop_event.wait(self._timings.health_interval_s):
                try:
                    workers = self._platform.snapshot()
                except Exception:
                    continue
                for worker in workers:
                    if self._stop_event.is_set():
                        return
                    key = (worker.endpoint_id, worker.worker_id, worker.generation)
                    with self._checks_lock:
                        if key in self._in_flight:
                            continue
                        self._in_flight.add(key)
                    try:
                        executor.submit(self._check, client, worker)
                    except RuntimeError:
                        with self._checks_lock:
                            self._in_flight.discard(key)
                        return
        except Exception:
            # A bad client, snapshot or executor must never escape the polling thread.
            return

    def _check(self, client: httpx.Client, worker: LbWorker) -> None:
        key = (worker.endpoint_id, worker.worker_id, worker.generation)
        try:
            health = check_health(client, worker, self._timings.health_timeout_s)
            self._platform.apply_health(
                worker.endpoint_id, worker.worker_id, worker.generation, health
            )
        except Exception:
            # Probe and platform failures are local to this check; later intervals retry.
            pass
        finally:
            with self._checks_lock:
                self._in_flight.discard(key)

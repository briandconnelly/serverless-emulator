"""Synchronous worker probes and the real-clock health polling thread."""

import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import httpx

from serverless_emulator.lb.dispatch import LbPlatform
from serverless_emulator.lb.workers import LbWorker

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class LbTimings:
    # The 1 s poll interval and the 5 s check timeout are assumed, not probed.
    processing_timeout_ms: int = 330_000
    # How long a strict-affinity request waits for its worker (probed: about 301 s).
    affinity_timeout_ms: int = 300_000
    health_interval_s: float = 1.0
    health_timeout_s: float = 5.0


def probe_health(client: httpx.Client, worker: LbWorker, timeout_s: float) -> int | None:
    """The HTTP status of a health probe, or None for a connection error or timeout.

    `LbPlatform.apply_health` maps it to a `Health` under the registry lock. Only the status
    line and headers are read: the body is never read, so a worker that stalls or streams
    forever after its headers cannot hold the probe (closing an unread response drops
    its connection).
    """
    try:
        with client.stream("GET", worker.health_url, timeout=timeout_s) as response:
            return response.status_code
    except httpx.HTTPError:
        return None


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
        while not self._stop_event.wait(self._timings.health_interval_s):
            try:
                self._poll_once(client, executor)
            except Exception:
                # Keep polling: one bad interval must not end health checks.
                logger.exception("load-balancer health poll failed")

    def _poll_once(self, client: httpx.Client, executor: ThreadPoolExecutor) -> None:
        for worker in self._platform.snapshot():
            if self._stop_event.is_set():
                return
            key = (worker.endpoint_id, worker.worker_id, worker.generation)
            with self._checks_lock:
                if key in self._in_flight:
                    continue
                self._in_flight.add(key)
            try:
                executor.submit(self._check, client, worker)
            except BaseException:
                with self._checks_lock:
                    self._in_flight.discard(key)
                if self._stop_event.is_set():  # the executor shut down under us
                    return
                raise

    def _check(self, client: httpx.Client, worker: LbWorker) -> None:
        key = (worker.endpoint_id, worker.worker_id, worker.generation)
        try:
            status = probe_health(client, worker, self._timings.health_timeout_s)
            self._platform.apply_health(
                worker.endpoint_id, worker.worker_id, worker.generation, status
            )
        except Exception:
            logger.exception(
                "load-balancer health check failed for %s/%s", worker.endpoint_id, worker.worker_id
            )
        finally:
            with self._checks_lock:
                self._in_flight.discard(key)

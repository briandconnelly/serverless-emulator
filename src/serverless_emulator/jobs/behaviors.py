import threading
from collections import deque
from typing import Protocol

from serverless_emulator.jobs.model import Behavior


class BehaviorSelector(Protocol):
    def for_submission(self, endpoint_id: str, body: dict) -> Behavior: ...

    def for_retry(self, endpoint_id: str, job_id: str, body: dict) -> Behavior: ...

    def reset(self) -> None: ...

    def forget_endpoint(self, endpoint_id: str) -> None: ...


class ScriptedBehaviors:
    """Per-endpoint scripted behaviors: queued ones first, then the default, then echo.

    Holds its own lock and never calls into the scheduler.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._defaults: dict[str, Behavior] = {}
        self._queues: dict[str, deque[Behavior]] = {}

    def set_default(self, endpoint_id: str, behavior: Behavior) -> None:
        with self._lock:
            self._defaults[endpoint_id] = behavior

    def queue(self, endpoint_id: str, behaviors: list[Behavior]) -> None:
        with self._lock:
            self._queues.setdefault(endpoint_id, deque()).extend(behaviors)

    def for_submission(self, endpoint_id: str, body: dict) -> Behavior:
        with self._lock:
            pending = self._queues.get(endpoint_id)
            if pending:
                return pending.popleft()
            default = self._defaults.get(endpoint_id)
        if default is not None:
            return default
        return Behavior(output=body.get("input"))

    def for_retry(self, endpoint_id: str, job_id: str, body: dict) -> Behavior:
        # Per-job retry overrides live in the scheduler; the rest follows the submission rule.
        return self.for_submission(endpoint_id, body)

    def reset(self) -> None:
        with self._lock:
            self._defaults.clear()
            self._queues.clear()

    def forget_endpoint(self, endpoint_id: str) -> None:
        with self._lock:
            self._defaults.pop(endpoint_id, None)
            self._queues.pop(endpoint_id, None)

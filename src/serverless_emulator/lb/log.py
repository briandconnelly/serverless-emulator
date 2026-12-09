"""Privacy-preserving request logs for load-balanced endpoints."""

from __future__ import annotations

import logging
from collections import deque
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from serverless_emulator.lb.dispatch import Ending

RequestOutcome = Literal[
    "completed", "no_workers", "timeout", "bad_gateway", "rejected", "client_disconnect"
]


@dataclass(frozen=True)
class RequestEntry:
    """One completed ingress request; `endpoint_id` is internal and is never serialized."""

    endpoint_id: str
    at: int
    method: str
    path: str
    query_names: list[str]
    header_names: list[str]
    auth_scheme: Literal["bearer", "bare"] | None
    body_length: int
    behavior: Literal["scripted", "external"] | None
    worker_id: str | None
    status: int | None
    response_length: int | None
    outcome: RequestOutcome
    duration_ms: int

    def to_json(self) -> dict[str, object]:
        return {
            "at": self.at,
            "method": self.method,
            "path": self.path,
            "queryNames": self.query_names,
            "headerNames": self.header_names,
            "authScheme": self.auth_scheme,
            "bodyLength": self.body_length,
            "behavior": self.behavior,
            "workerId": self.worker_id,
            "status": self.status,
            "responseLength": self.response_length,
            "outcome": self.outcome,
            "durationMs": self.duration_ms,
        }


class RequestLog:
    """Bounded per-endpoint logs; callers synchronize access with the scheduler lock."""

    def __init__(self) -> None:
        self._entries: dict[str, deque[RequestEntry]] = {}

    def record(self, endpoint_id: str, entry: RequestEntry) -> None:
        entries = self._entries.get(endpoint_id)
        if entries is None:
            entries = deque(maxlen=1000)
            self._entries[endpoint_id] = entries
        entries.append(entry)

    def entries(self, endpoint_id: str) -> list[RequestEntry]:
        return list(self._entries.get(endpoint_id, ()))

    def forget(self, endpoint_id: str) -> None:
        self._entries.pop(endpoint_id, None)

    def clear(self) -> None:
        self._entries.clear()


def ending_outcome(ending: Ending) -> Literal["timeout", "rejected", "no_workers"]:
    """Map a platform ending to its request outcome.

    504 is only the processing timeout and 409 only a paused endpoint; every other ending
    (the 503 reset/shutdown, the 404 for an endpoint deleted mid-wait) is `no_workers`.
    """
    if ending.status == 504:
        return "timeout"
    if ending.status == 409:
        return "rejected"
    return "no_workers"


def auth_scheme(header_value: str | None) -> Literal["bearer", "bare"] | None:
    if header_value is None:
        return None
    return "bearer" if header_value[:7].lower() == "bearer " else "bare"


class LbAccessFilter(logging.Filter):
    """Keep query strings out of uvicorn's access log for LB request paths."""

    def filter(self, record: logging.LogRecord) -> bool:
        args = record.args
        if isinstance(args, tuple) and len(args) > 2:
            path = args[2]
            if isinstance(path, str) and path.startswith("/_lb/v1/"):
                record.args = (*args[:2], path.split("?", 1)[0], *args[3:])
        return True

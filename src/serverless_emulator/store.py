import threading
from dataclasses import dataclass, field
from typing import Literal

Kind = Literal["templates", "endpoints"]


@dataclass
class Store:
    """In-memory resources. Hold `lock` around any multi-step read or write."""

    templates: dict[str, dict] = field(default_factory=dict)
    endpoints: dict[str, dict] = field(default_factory=dict)
    # id -> immutable creation sequence number, from a store-wide counter.
    seq: dict[str, int] = field(default_factory=dict)
    # Names of deleted endpoints, which stay reserved (management.rule.endpoint-name-reserved).
    reserved_endpoint_names: set[str] = field(default_factory=set)
    lock: threading.RLock = field(default_factory=threading.RLock)
    _counter: int = 0

    def add(self, kind: Kind, id: str, record: dict) -> None:
        with self.lock:
            self._counter += 1
            getattr(self, kind)[id] = record
            self.seq[id] = self._counter

    def remove(self, kind: Kind, id: str) -> None:
        with self.lock:
            getattr(self, kind).pop(id, None)
            self.seq.pop(id, None)

    def reset(self) -> None:
        with self.lock:
            self.templates.clear()
            self.endpoints.clear()
            self.seq.clear()
            self.reserved_endpoint_names.clear()
            self._counter = 0

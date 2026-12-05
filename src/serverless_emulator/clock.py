import threading
import time
from typing import Literal, Protocol


class Clock(Protocol):
    """Source of integer millisecond time for the scheduler."""

    def now_ms(self) -> int: ...


class RealClock:
    """Monotonic wall time in milliseconds."""

    def now_ms(self) -> int:
        return time.monotonic_ns() // 1_000_000


class ManualClock:
    """Test clock that moves only when `set_ms` is called, and never backwards."""

    def __init__(self, start_ms: int = 0) -> None:
        self._ms = start_ms
        self._lock = threading.Lock()

    def now_ms(self) -> int:
        with self._lock:
            return self._ms

    def set_ms(self, ms: int) -> None:
        with self._lock:
            if ms < self._ms:
                raise ValueError(f"manual clock cannot move backwards: {ms} < {self._ms}")
            self._ms = ms


def make_clock(kind: Literal["real", "manual"]) -> Clock:
    """Return a clock of the given kind; any other kind raises ValueError."""
    if kind == "real":
        return RealClock()
    if kind == "manual":
        return ManualClock()
    raise ValueError(f"unknown clock kind: {kind!r}")

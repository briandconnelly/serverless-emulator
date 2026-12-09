"""Worker affinity: the `X-Runpod-Worker-Id` request header."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

WORKER_ID_HEADER = "x-runpod-worker-id"

# `strict-resume` is strict: registered workers never scale down, so there is nothing to
# resume (partial).
_STRICT_MODES = frozenset({"strict", "strict-resume"})


@dataclass(frozen=True)
class Affinity:
    """Soft prefers `worker_id` and falls back; strict waits for it alone."""

    mode: Literal["soft", "strict"]
    worker_id: str


def parse_affinity(value: str | None) -> Affinity | None:
    """Parse a header value; None, empty or whitespace means no affinity.

    A first token `strict` or `strict-resume` (case-insensitive: assumed) followed by a
    worker id is strict; any other value, including a bare `strict`, names a soft worker.
    """
    if value is None or not value.strip():
        return None
    parts = value.split(maxsplit=1)
    if len(parts) == 2 and parts[0].lower() in _STRICT_MODES:
        return Affinity("strict", parts[1].strip())
    return Affinity("soft", value.strip())

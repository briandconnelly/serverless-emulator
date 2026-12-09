"""Scripted responses for load-balanced endpoints."""

from collections import deque
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, StrictInt, model_validator

from serverless_emulator.jobs.model import StrictNonNegativeInt

_EXTERNAL_FIELDS = ("delayMs", "status", "headers", "body", "workerId")


class LbBehavior(BaseModel):
    """A scripted response, or a request to select a registered external worker."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    worker: Literal["scripted", "external"] = "scripted"
    delayMs: StrictNonNegativeInt = 0
    # A 1xx is interim and cannot be the only response, so only final statuses are allowed.
    status: Annotated[StrictInt, Field(ge=200, le=599)] = 200
    headers: dict[str, str] = {}
    body: JsonValue = None
    workerId: str = "scripted"

    @model_validator(mode="after")
    def _check_external(self) -> "LbBehavior":
        if self.worker == "external":
            scripted = [
                name
                for name in _EXTERNAL_FIELDS
                if getattr(self, name) != type(self).model_fields[name].default
            ]
            if scripted:
                raise ValueError(
                    f"an external worker decides {', '.join(scripted)}; leave them unset"
                )
        return self


class LbBehaviors:
    """Per-endpoint defaults and one-shot queues, guarded by `LbPlatform`'s lock."""

    def __init__(self) -> None:
        self._defaults: dict[str, LbBehavior] = {}
        self._queues: dict[str, deque[LbBehavior]] = {}

    def set_default(self, endpoint_id: str, behavior: LbBehavior) -> None:
        self._defaults[endpoint_id] = behavior

    def clear_default(self, endpoint_id: str) -> None:
        self._defaults.pop(endpoint_id, None)

    def queue(self, endpoint_id: str, behaviors: list[LbBehavior]) -> None:
        self._queues.setdefault(endpoint_id, deque()).extend(behaviors)

    def select(self, endpoint_id: str) -> LbBehavior:
        pending = self._queues.get(endpoint_id)
        if pending:
            behavior = pending.popleft()
            if not pending:
                self._queues.pop(endpoint_id, None)
            return behavior
        default = self._defaults.get(endpoint_id)
        return default if default is not None else LbBehavior(worker="external")

    def forget_endpoint(self, endpoint_id: str) -> None:
        self._defaults.pop(endpoint_id, None)
        self._queues.pop(endpoint_id, None)

    def reset(self) -> None:
        self._defaults.clear()
        self._queues.clear()

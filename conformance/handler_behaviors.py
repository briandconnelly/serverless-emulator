"""`HandlerBehaviors`: the conformance handler (conformance/handler/handler.py) as a
`BehaviorSelector`, so job fixtures recorded live replay on the emulator offline.

No behavior waits in the queue: the live fixtures were recorded on a warmed worker.
"""

import math

from conformance.handler.handler import input_shape
from serverless_emulator.jobs.model import Behavior

# A failing job runs for 1 ms, so the first poll sees IN_PROGRESS, as `fail_status`
# recorded live.
FAILURE_MS = 1


def _failed(error: str) -> Behavior:
    return Behavior(outcome="FAILED", executionMs=FAILURE_MS, error=error)


def _seconds_ms(seconds: object) -> int | None:
    """`seconds` as whole ms, or None where the handler's `time.sleep` would raise."""
    if isinstance(seconds, bool) or not isinstance(seconds, int | float | str):
        return None
    try:
        value = float(seconds)
    except ValueError:
        return None
    if not math.isfinite(value) or value < 0:
        return None
    return round(value * 1000)


class HandlerBehaviors:
    """What the conformance handler does with a job's `input`:

    - `echo`: completes at once with `{"value": value}`;
    - `sleep`: completes after `seconds` with `{"value": value}`;
    - `fail`, an unknown mode, or no `input` object: fails.
    - an input without `mode`: completes at once with a description of the input's shape.

    Stateless, so `reset` and `forget_endpoint` do nothing.
    """

    def for_submission(self, endpoint_id: str, body: dict) -> Behavior:
        job_input = body.get("input")
        if not isinstance(job_input, dict):
            return _failed("input is missing")
        if "mode" not in job_input:
            return Behavior(output={"value": None, "inputShape": input_shape(job_input)})
        mode = job_input["mode"]
        output = {"value": job_input.get("value")}
        if mode == "fail":
            return _failed("conformance failure")
        if mode == "sleep":
            duration_ms = _seconds_ms(job_input.get("seconds", 0))
            if duration_ms is None:
                return _failed("invalid seconds")
            return Behavior(executionMs=duration_ms, output=output)
        if mode != "echo":
            return _failed(f"unknown mode {mode!r}")
        return Behavior(output=output)

    def for_retry(self, endpoint_id: str, job_id: str, body: dict) -> Behavior:
        return self.for_submission(endpoint_id, body)

    def reset(self) -> None:
        pass

    def forget_endpoint(self, endpoint_id: str) -> None:
        pass

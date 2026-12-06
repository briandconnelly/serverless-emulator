"""`HandlerBehaviors`: the conformance handler (conformance/handler/handler.py) as a
`BehaviorSelector`, so job fixtures recorded live replay on the emulator offline.

The handler's profile comes from the endpoint's env, as `worker_config` reads it; an
endpoint with `MODEL_NAME` set runs the vLLM image instead (`conformance.vllm_behaviors`).
No behavior waits in the queue: the live fixtures were recorded on a warmed worker.
"""

import math
from collections.abc import Mapping

from conformance.handler.handler import input_shape, openai_handler
from conformance.vllm_behaviors import vllm_behavior
from serverless_emulator.jobs.model import Behavior
from serverless_emulator.store import Store

# A failing or instant job runs for 1 ms, so the first poll sees IN_PROGRESS, as live
# (`fail_status`; `stream_errors: plain echo status 1 IN_PROGRESS`).
FAILURE_MS = 1
INSTANT_MS = 1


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


def _plain(job_input: dict) -> Behavior:
    if "mode" not in job_input:
        shape = input_shape(job_input)
        return Behavior(executionMs=INSTANT_MS, output={"value": None, "inputShape": shape})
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
    return Behavior(executionMs=INSTANT_MS, output=output)


def _yielded_once(plain: Behavior, aggregate: bool) -> Behavior:
    """A generator handler that yields the plain handler's result."""
    if plain.outcome == "FAILED":
        return plain
    return plain.model_copy(
        update={"output": None, "stream": [plain.output], "returnAggregateStream": aggregate}
    )


def _streamed(job_input: dict, aggregate: bool) -> Behavior:
    """`{"mode": "stream", count, seconds, failAfter?, marker}`, as `stream_handler` runs
    it: up to `count` chunks, each `seconds` after the last, failing right after chunk
    number `failAfter` (at once for 0)."""
    count, fail_after = job_input.get("count"), job_input.get("failAfter")
    seconds_ms = _seconds_ms(job_input.get("seconds", 0))
    if not isinstance(count, int) or seconds_ms is None or "marker" not in job_input:
        return _failed("invalid stream input")
    if fail_after == 0:
        return _failed("conformance failure")
    stream: list = []
    failed = False
    for i in range(count):
        stream.append({"i": i, "marker": job_input["marker"]})
        if i + 1 == fail_after:
            failed = True
            break
    return Behavior(
        # A failing stream fails one interval after its last chunk (Behavior's rule).
        executionMs=(len(stream) + failed) * seconds_ms,
        outcome="FAILED" if failed else "COMPLETED",
        error="conformance failure" if failed else None,
        stream=stream,
        returnAggregateStream=aggregate,
    )


class HandlerBehaviors:
    """What the conformance handler does with a job's `input`, by the endpoint's profile.

    Plain (no `CONFORMANCE_PROFILE`):
    - `echo`: completes after 1 ms with `{"value": value}`;
    - `sleep`: completes after `seconds` with `{"value": value}`;
    - `fail`, an unknown mode, or no `input` object: fails.
    - an input without `mode`: completes after 1 ms with a description of the input's
      shape.

    `stream`: `mode: "stream"` yields its chunks (`_streamed`); any other input yields
    the plain result once. `RETURN_AGGREGATE_STREAM=1` aggregates.
    `openai`: an input with `mode` yields the plain result once; any other yields the
    chat completion `openai_handler` builds. Always aggregated.

    `store` gives each endpoint's env; without one every endpoint is plain. Stateless
    otherwise, so `reset` and `forget_endpoint` do nothing.
    """

    def __init__(self, store: Store | None = None) -> None:
        self._store = store

    def _env(self, endpoint_id: str) -> Mapping[str, str]:
        if self._store is None:
            return {}
        with self._store.lock:
            record = self._store.endpoints.get(endpoint_id) or {}
            return dict(record.get("env") or {})

    def for_submission(self, endpoint_id: str, body: dict) -> Behavior:
        env = self._env(endpoint_id)
        if "MODEL_NAME" in env:
            return vllm_behavior(env["MODEL_NAME"], body)
        job_input = body.get("input")
        if not isinstance(job_input, dict):
            return _failed("input is missing")
        profile = env.get("CONFORMANCE_PROFILE")
        if profile == "openai":
            if "mode" in job_input:
                return _yielded_once(_plain(job_input), aggregate=True)
            return Behavior(
                stream=list(openai_handler({"input": job_input})), returnAggregateStream=True
            )
        if profile == "stream":
            aggregate = env.get("RETURN_AGGREGATE_STREAM") == "1"
            if job_input.get("mode") == "stream":
                return _streamed(job_input, aggregate)
            return _yielded_once(_plain(job_input), aggregate)
        return _plain(job_input)

    def for_retry(self, endpoint_id: str, job_id: str, body: dict) -> Behavior:
        return self.for_submission(endpoint_id, body)

    def reset(self) -> None:
        pass

    def forget_endpoint(self, endpoint_id: str) -> None:
        pass

"""Compare a fixture recorded on one target with one recorded on another.

`compare` checks the contract part of a fixture: the steps, in order, and per step the
method, normalized path, status, content type and normalized body (including list
lengths and `_droppedKeys`). `elapsedMs`, `timings`, `observedOn`, `source` and
`observations` are evidence for the probe, not contract, and are ignored.

`replay` runs a scenario in-process on a fresh emulator, for comparing it with a
committed fixture offline (tests/conformance/test_fixtures.py); `replay_jobs` does the
same for a job scenario under the manual clock, and `compare_jobs` compares its fixture.
"""

import threading
import time
from collections.abc import Callable
from urllib.parse import urlsplit

import httpx
from fastapi.testclient import TestClient

from conformance.handler_behaviors import HandlerBehaviors
from conformance.normalize import spec_allowlist
from conformance.run import DEFAULT_EMULATOR_IMAGE, ScenarioResult, run_scenario
from conformance.scenarios import SCENARIOS
from conformance.targets import Api, Capture, EmulatorTarget, RequestTarget, Target
from serverless_emulator.app import EmulatorState, create_api_app
from serverless_emulator.clock import ManualClock
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.jobs.scheduler import Scheduler
from serverless_emulator.spec import Spec
from serverless_emulator.store import Store

# Wall-clock bounds for a waiting request sent by ClockedTarget.
DRIVEN_WALL_S = 10.0
JOIN_SLICE_S = 0.005

STEP_FIELDS = ("method", "path", "status", "contentType")


def compare(expected: dict, actual: dict) -> list[str]:
    """Differences between two fixtures' steps, as `"step '<label>': ..."` lines with the
    expected value first (`"step 'create': status 201 != 200"`). Empty when they match."""
    differences: list[str] = []
    want = {step["label"]: step for step in expected["steps"]}
    got = {step["label"]: step for step in actual["steps"]}
    if len(want) != len(got):
        differences.append(f"step count {len(want)} != {len(got)}")
    differences += [f"step {label!r}: missing" for label in want if label not in got]
    differences += [f"step {label!r}: unexpected" for label in got if label not in want]
    common_want = [label for label in want if label in got]
    common_got = [label for label in got if label in want]
    if common_want != common_got:
        differences.append(f"step order {common_want} != {common_got}")
    for label in common_want:
        for name in STEP_FIELDS:
            if want[label].get(name) != got[label].get(name):
                differences.append(
                    f"step {label!r}: {name} {want[label].get(name)!r} != {got[label].get(name)!r}"
                )
        differences += [
            f"step {label!r}: {line}"
            for line in _diff(want[label].get("body"), got[label].get("body"), "body")
        ]
    return differences


def _diff(expected: object, actual: object, where: str) -> list[str]:
    if isinstance(expected, dict) and isinstance(actual, dict):
        out = [f"{where}.{key}: missing key" for key in expected if key not in actual]
        out += [f"{where}.{key}: unexpected key" for key in actual if key not in expected]
        for key in expected:
            if key in actual:
                out += _diff(expected[key], actual[key], f"{where}.{key}")
        return out
    if isinstance(expected, list) and isinstance(actual, list):
        if len(expected) != len(actual):
            return [f"{where}: list length {len(expected)} != {len(actual)}"]
        out = []
        for index, (want, got) in enumerate(zip(expected, actual, strict=True)):
            out += _diff(want, got, f"{where}[{index}]")
        return out
    # `type()` too, so `1` and `True` (equal in Python) differ.
    if expected != actual or type(expected) is not type(actual):
        return [f"{where}: {expected!r} != {actual!r}"]
    return []


def replay(name: str, spec: Spec) -> ScenarioResult:
    """Run scenario `name` in-process against a fresh emulator."""
    allowed_keys, literals = spec_allowlist(spec.document)
    app = create_api_app(EmulatorConfig(), EmulatorState(spec=spec))
    return run_scenario(
        EmulatorTarget(TestClient(app)),
        SCENARIOS[name],
        handler_image=DEFAULT_EMULATOR_IMAGE,
        allowed_keys=allowed_keys,
        literals=literals,
        source="serverless-emulator",
    )


def _strip_dropped(value: object) -> object:
    if isinstance(value, dict):
        return {k: _strip_dropped(v) for k, v in value.items() if k != "_droppedKeys"}
    if isinstance(value, list):
        return [_strip_dropped(item) for item in value]
    return value


def _absorb_named(expected: object, actual: object) -> object:
    """`actual` without keys the expected body counted only as dropped.

    A fixture recorded before the harness allowlisted a key shows it only in
    `_droppedKeys`. Where an expected object dropped `n` keys, up to `n` keys of the
    matching actual object that the expected one lacks are removed: the live body had
    keys there that the fixture could not name. Any further extra key stays and is
    reported. Example: `error` on `FAILED`, named by the 2026-12-06 probe.
    """
    if isinstance(expected, dict) and isinstance(actual, dict):
        allowance = expected.get("_droppedKeys", 0)
        out: dict = {}
        for key, value in actual.items():
            if key in expected:
                out[key] = _absorb_named(expected[key], value)
            elif key != "_droppedKeys" and isinstance(allowance, int) and allowance > 0:
                allowance -= 1
            else:
                out[key] = value
        return out
    if isinstance(expected, list) and isinstance(actual, list):
        paired = [_absorb_named(want, got) for want, got in zip(expected, actual, strict=False)]
        return paired + actual[len(expected) :]
    return actual


def compare_jobs(expected: dict, actual: dict) -> list[str]:
    """`compare` with `_droppedKeys` removed from every body on both sides: the live job
    API sends keys the design does not name (e.g. on status and health bodies), and the
    emulator never invents them. Keys the emulator names but an older fixture could only
    count as dropped are absorbed first (`_absorb_named`)."""
    want = {step["label"]: step.get("body") for step in expected["steps"]}
    absorbed = [
        {**step, "body": _absorb_named(want[step["label"]], step.get("body"))}
        if step["label"] in want
        else step
        for step in actual["steps"]
    ]

    def stripped(fixture: dict) -> dict:
        steps = [{**step, "body": _strip_dropped(step.get("body"))} for step in fixture["steps"]]
        return {**fixture, "steps": steps}

    return compare(stripped(expected), stripped({**actual, "steps": absorbed}))


class ClockedTarget:
    """An emulator target whose manual clock moves only while a request waits on a job.

    Requests that can wait (`/runsync`, `/stream/{id}`, and the OpenAI route, captured or
    not) are sent on a worker thread; while one is in flight and a waiter is registered,
    the clock jumps to the next due timer, so the request returns once its job ends, a
    chunk arrives or its wait expires. Requests are sequential, so every waiter belongs
    to the request in flight. An instant job may register and resolve its waiter in one
    critical section, so a finished thread with no waiter ever seen is normal. The clock
    never moves after the thread finishes. Every other request runs at fixed virtual time.
    """

    name = "emulator"

    def __init__(self, target: RequestTarget, scheduler: Scheduler) -> None:
        self._target = target
        self._scheduler = scheduler

    def stream(
        self,
        api: Api,
        method: str,
        path: str,
        *,
        json: object | None = None,
        headers: dict[str, str] | None = None,
        max_s: float,
        max_bytes: int,
        stop_after_first_event: bool = False,
    ) -> Capture:
        target = self._target
        if not isinstance(target, Target):
            raise NotImplementedError("this target does not support stream capture")
        return self._drive(
            path,
            lambda: target.stream(
                api,
                method,
                path,
                json=json,
                headers=headers,
                max_s=max_s,
                max_bytes=max_bytes,
                stop_after_first_event=stop_after_first_event,
            ),
        )

    def request(
        self,
        api: Api,
        method: str,
        path: str,
        *,
        json: object | None = None,
        headers: dict[str, str] | None = None,
        raw_body: bytes | None = None,
    ) -> httpx.Response:
        return self._drive(
            path,
            lambda: self._target.request(
                api, method, path, json=json, headers=headers, raw_body=raw_body
            ),
        )

    def _drive[T](self, path: str, send: Callable[[], T]) -> T:
        route = urlsplit(path).path
        if not (route.endswith("/runsync") or "/stream/" in route or "/openai/" in route):
            return send()
        results: list[T] = []
        errors: list[BaseException] = []

        def run() -> None:
            try:
                results.append(send())
            except BaseException as exc:  # re-raised on the calling thread
                errors.append(exc)

        thread = threading.Thread(target=run, name="clocked-request", daemon=True)
        thread.start()
        deadline = time.monotonic() + DRIVEN_WALL_S
        while thread.is_alive() and time.monotonic() < deadline:
            if not self._scheduler.advance_if_waiting():
                thread.join(JOIN_SLICE_S)
        thread.join(max(deadline - time.monotonic(), 0))
        if thread.is_alive():
            raise TimeoutError(f"{route} did not answer within {DRIVEN_WALL_S:g} s")
        if errors:
            raise errors[0]
        return results[0]


def replay_jobs(name: str, spec: Spec) -> ScenarioResult:
    """Run job scenario `name` in-process on a fresh emulator under the manual clock, with
    `HandlerBehaviors` standing in for the conformance handler. Scenario waits and poll
    intervals advance the virtual clock instead of sleeping."""
    allowed_keys, literals = spec_allowlist(spec.document)
    config = EmulatorConfig(clock="manual")
    store = Store()  # shared, so the handler stand-in can read each endpoint's env
    state = EmulatorState(
        spec=spec, store=store, clock=ManualClock(), behaviors=HandlerBehaviors(store)
    )
    scheduler = state.scheduler
    target = ClockedTarget(EmulatorTarget(TestClient(create_api_app(config, state))), scheduler)

    def sleep(seconds: float) -> None:
        scheduler.advance(round(seconds * 1000))

    return run_scenario(
        target,
        SCENARIOS[name],
        handler_image=DEFAULT_EMULATOR_IMAGE,
        allowed_keys=allowed_keys,
        literals=literals,
        source="serverless-emulator",
        sleep=sleep,
        clock=lambda: scheduler.now_ms() / 1000,
    )

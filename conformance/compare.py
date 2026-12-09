"""Compare a fixture recorded on one target with one recorded on another.

`compare` checks the contract part of a fixture: the steps, in order, and per step the
method, normalized path, status, content type and normalized body (including list
lengths and `_droppedKeys`). `elapsedMs`, `timings`, `observedOn`, `source` and
`observations` are evidence for the probe, not contract, and are ignored, except that
`compare_lb` also checks boolean LB observations and the numeric ones it is given.

`replay` runs a scenario in-process on a fresh emulator, for comparing it with a
committed fixture offline (tests/conformance/test_fixtures.py); `replay_jobs` does the
same for a job scenario under the manual clock, and `compare_jobs` compares its fixture.
LB scenarios replay through `conformance.lb_replay.replay_lb`; `compare_lb` compares them.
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
from conformance.targets import (
    Api,
    Capture,
    EmulatorTarget,
    QueueOnlyTarget,
    RequestTarget,
    StreamTarget,
)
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


# Keys the harness allowlisted after some fixtures were recorded, by the body's status:
# those fixtures count the key only in `_droppedKeys`. `error` on `FAILED` was named by the
# 2026-12-06 probe.
LATER_NAMED_KEYS = {"FAILED": frozenset({"error"})}


def _absorb_named(expected: object, actual: object) -> object:
    """`actual` without the later-named keys an older fixture could only count as dropped.

    Only a top-level job body is affected, only for the keys `LATER_NAMED_KEYS` lists for
    its status, and only when the expected body dropped at least that many keys. Any other
    extra key stays and is reported.
    """
    if not (isinstance(expected, dict) and isinstance(actual, dict)):
        return actual
    allowance = expected.get("_droppedKeys", 0)
    named = LATER_NAMED_KEYS.get(actual.get("status"), frozenset())
    absorbed = {key for key in named if key in actual and key not in expected}
    if not absorbed or not isinstance(allowance, int) or len(absorbed) > allowance:
        return actual
    return {key: value for key, value in actual.items() if key not in absorbed}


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


# A field-level exemption from the LB replay: the emulator addresses an LB endpoint by path
# prefix, `<origin>/_lb/v1/<id>`, where live gives it its own host. `compare_lb` reads this
# exact normalized prefix at the start of a `requestUrls` value as `<base>`; any other prefix
# is still a difference. Gap row "`requestUrls` host vs. path prefix" in
# docs/design-load-balanced.md, "Probed rules: load-balanced endpoints".
EMULATOR_LB_BASE = "<base>/_lb/v1/<id>"


def _lb_body(value: object, *, top: bool = True) -> object:
    """`value` with `addedHeaderNames` removed from a step body and every `requestUrls`
    value's emulator LB prefix read as `<base>`."""
    if isinstance(value, list):
        return [_lb_body(item, top=False) for item in value]
    if not isinstance(value, dict):
        return value
    out = {}
    for key, item in value.items():
        if top and key == "addedHeaderNames":
            continue
        if key == "requestUrls" and isinstance(item, dict):
            out[key] = {
                name: "<base>" + url.removeprefix(EMULATOR_LB_BASE)
                if isinstance(url, str) and url.startswith(EMULATOR_LB_BASE)
                else url
                for name, url in item.items()
            }
        else:
            out[key] = _lb_body(item, top=False)
    return out


def _lb_steps(fixture: dict) -> dict:
    steps = [{**step, "body": _lb_body(step.get("body"))} for step in fixture["steps"]]
    return {**fixture, "steps": steps}


def compare_lb(
    expected: dict, actual: dict, *, numeric_facts: frozenset[str] = frozenset()
) -> list[str]:
    """`compare_jobs` for LB fixtures, plus each step's `transport`, `headerCounts` and
    `cutShort`, every boolean fact in `observations`, and the facts in `numeric_facts`.

    Boolean observation facts are the probe's verdicts (streamed, answered, ready) and
    must match. Other facts are mostly raw timings and sizes, which a replay at another
    time scale cannot reproduce, so they are ignored unless listed in `numeric_facts`
    (`observation:fact`, e.g. a worker count), which must match exactly.

    `body.addedHeaderNames` is removed from both sides first: live adds CDN headers the
    emulator does not, and the `x-forwarded-*` subset has focused ingress tests. The
    emulator's LB `requestUrls` prefix reads as live's endpoint host (`EMULATOR_LB_BASE`).
    """
    want = _lb_steps(expected)
    got = _lb_steps(actual)
    differences = compare_jobs(want, got)
    actual_steps = {step["label"]: step for step in got["steps"]}
    for step in want["steps"]:
        other = actual_steps.get(step["label"])
        if other is None:
            continue
        for name in ("transport", "headerCounts", "cutShort"):
            if step.get(name) != other.get(name):
                differences.append(
                    f"step {step['label']!r}: {name} {step.get(name)!r} != {other.get(name)!r}"
                )
    actual_observations = actual.get("observations", {})
    for name, facts in expected.get("observations", {}).items():
        other_facts = actual_observations.get(name, {})
        for key, value in facts.items():
            other = other_facts.get(key)
            if isinstance(value, bool):
                differs = other is not value
            elif f"{name}:{key}" in numeric_facts:
                differs = type(other) is not type(value) or other != value
            else:
                continue
            if differs:
                differences.append(f"observation {name!r}: {key} {value!r} != {other!r}")
    return differences


class ClockedTarget(QueueOnlyTarget):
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
        if not isinstance(target, StreamTarget):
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

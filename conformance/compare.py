"""Compare a fixture recorded on one target with one recorded on another.

`compare` checks the contract part of a fixture: the steps, in order, and per step the
method, normalized path, status, content type and normalized body (including list
lengths and `_droppedKeys`). `elapsedMs`, `timings`, `observedOn`, `source` and
`observations` are evidence for the probe, not contract, and are ignored.

`replay` runs a scenario in-process on a fresh emulator, for comparing it with a
committed fixture offline (tests/conformance/test_fixtures.py).
"""

from fastapi.testclient import TestClient

from conformance.normalize import spec_allowlist
from conformance.run import DEFAULT_EMULATOR_IMAGE, ScenarioResult, run_scenario
from conformance.scenarios import SCENARIOS
from conformance.targets import EmulatorTarget
from serverless_emulator.app import EmulatorState, create_api_app
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.spec import Spec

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

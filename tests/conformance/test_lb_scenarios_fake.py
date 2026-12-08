"""LB scenarios against `FakeLbPlatform`.

Not conformance evidence: it only proves the scenarios run end to end without harness
errors, clean up, and produce fixtures that pass `redact_check`, before the live probe.
"""

import hashlib
import json

import pytest

from conformance.lb_handler.app import WORKER_MARKER
from conformance.lb_scenarios import LB_SCENARIOS, EchoSent, reduce_echo
from conformance.normalize import redact_check, spec_allowlist
from conformance.run import ScenarioResult, run_scenario
from serverless_emulator.spec import Spec
from tests.conformance.fake_lb import FakeLbPlatform

FAST = ["lb_crud", "lb_requests", "lb_health_url", "lb_kind_mismatch", "lb_paused"]


class _Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def _run(fake: FakeLbPlatform, spec: Spec, name: str) -> ScenarioResult:
    allowed_keys, literals = spec_allowlist(spec.document)
    clock = _Clock()
    return run_scenario(
        fake,
        LB_SCENARIOS[name],
        handler_image="conformance-handler:dev",
        allowed_keys=allowed_keys,
        literals=literals,
        source="fake",
        sleep=clock.sleep,
        clock=clock,
    )


@pytest.mark.parametrize("name", FAST)
def test_fast_lb_scenario_runs_and_cleans_up(spec: Spec, name: str) -> None:
    fake = FakeLbPlatform(spec)
    result = _run(fake, spec, name)
    assert result.error is None, result.error
    assert result.fixture is not None
    redact_check(result.fixture)
    assert result.cleanup_failures == []
    assert fake.endpoints == {}


def test_fast_scenarios_are_registered() -> None:
    assert all(LB_SCENARIOS[name].surface == "lb" for name in FAST)


def test_lb_cleanup_after_checkpoint_failure(spec: Spec) -> None:
    fake = FakeLbPlatform(spec, accept_patch_type=True)
    result = _run(fake, spec, "lb_crud")
    assert result.error is not None
    assert "patch type" in result.error
    assert result.cleanup_failures == []
    assert fake.endpoints == {}


def test_unexpected_create_success_is_cleaned_up(spec: Spec) -> None:
    fake = FakeLbPlatform(spec, accept_queue_delay_create=True)
    result = _run(fake, spec, "lb_crud")
    assert result.error is not None
    assert "create with QUEUE_DELAY" in result.error
    assert result.cleanup_failures == []
    assert fake.endpoints == {}


def _echo(**overrides: object) -> dict:
    body = b"abc"
    echo = {
        "method": "POST",
        "rawPath": "/echo?x=1",
        "queryNames": ["x"],
        "headerNames": ["host", "authorization", "x-conformance-probe", "content-length"],
        "authScheme": "bearer",
        "probeHeaders": ["p1"],
        "bodyLength": len(body),
        "bodySha256": hashlib.sha256(body).hexdigest(),
        "worker": "1a2b3c4d",
    }
    return {**echo, **overrides}


SENT = EchoSent(
    method="POST",
    path="/echo?x=1",
    query_names=["x"],
    header_names=["authorization", "x-conformance-probe"],
    probe_values=["p1"],
    body=b"abc",
)


def test_reduce_echo_preserved() -> None:
    facts = reduce_echo(SENT)(_echo())
    assert facts == {
        "method": "POST",
        "pathPreserved": True,
        "queryNamesPreserved": True,
        "probeHeadersPreserved": True,
        "authForwarded": True,
        "authScheme": "bearer",
        "addedHeaderNames": [],
        "bodyLengthMatches": True,
        "bodyShaMatches": True,
        "worker": "1a2b3c4d",
    }


def test_reduce_echo_rewritten_and_added() -> None:
    echo = _echo(
        rawPath="/echo/?x=1",
        headerNames=["host", "x-forwarded-for", "X_Odd.Name", "x-conformance-probe"],
        authScheme=None,
        bodyLength=2,
        bodySha256="0" * 64,
    )
    facts = reduce_echo(SENT)(echo)
    assert facts["pathPreserved"] is False
    assert facts["addedHeaderNames"] == ["<str>", "x-forwarded-for"]
    assert facts["authForwarded"] is False
    assert facts["bodyLengthMatches"] is False
    assert facts["bodyShaMatches"] is False


def test_lb_fixture_has_no_markers(spec: Spec) -> None:
    fake = FakeLbPlatform(spec)
    result = _run(fake, spec, "lb_requests")
    assert result.fixture is not None
    text = json.dumps(result.fixture)
    assert WORKER_MARKER not in text
    assert "fakeworker" not in text
    assert "fakelb" not in text
    steps = {step["label"]: step for step in result.fixture["steps"]}
    assert steps["echo bearer"]["body"]["worker"] == 1
    assert steps["echo bearer"]["body"]["authScheme"] == "bearer"
    assert steps["echo no auth"]["body"]["authForwarded"] is False
    assert steps["echo escaped path"]["body"]["pathPreserved"] is True
    assert steps["cookies"]["headerCounts"]["set-cookie"] == 2
    assert result.fixture["observations"]["response headers"]["workerIdOnEveryResponse"]

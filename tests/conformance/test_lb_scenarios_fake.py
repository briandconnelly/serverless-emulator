"""LB scenarios against `FakeLbPlatform`.

Not conformance evidence: it only proves the scenarios run end to end without harness
errors, clean up, and produce fixtures that pass `redact_check`, before the live probe.
"""

import hashlib
import json
import time

import pytest

from conformance.lb_handler.app import WORKER_MARKER
from conformance.lb_scenarios import HEALTH_TRIALS, LB_SCENARIOS, EchoSent, reduce_echo
from conformance.normalize import redact_check, spec_allowlist
from conformance.run import ScenarioResult, run_scenario
from serverless_emulator.spec import Spec
from tests.conformance.fake_lb import FakeLbPlatform

FAST = ["lb_crud", "lb_requests", "lb_health_url", "lb_kind_mismatch", "lb_paused"]
WORKER_TIME = [
    "lb_cold_start",
    "lb_bad_gateway",
    "lb_stream",
    "lb_payload",
    "lb_websocket",
    "lb_affinity",
]
SLOW = ["lb_no_workers", "lb_processing_timeout", "lb_affinity_timeout"]


class _Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds
        # Yield on wall time too, so a background request (the busy-worker hold) runs
        # before the waiting thread continues, as it would on a real clock.
        time.sleep(0.005)


def _run(fake: FakeLbPlatform, spec: Spec, name: str) -> ScenarioResult:
    allowed_keys, literals = spec_allowlist(spec.document)
    clock = _Clock()
    fake.clock = clock
    fake.sleep = clock.sleep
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


@pytest.mark.parametrize("name", FAST + WORKER_TIME + SLOW)
def test_lb_scenario_runs_and_cleans_up(spec: Spec, name: str) -> None:
    fake = FakeLbPlatform(spec)
    result = _run(fake, spec, name)
    assert result.error is None, result.error
    assert result.fixture is not None
    redact_check(result.fixture)
    assert result.cleanup_failures == []
    assert fake.endpoints == {}


def test_lb_scenarios_are_registered() -> None:
    assert set(LB_SCENARIOS) == set(FAST + WORKER_TIME + SLOW)
    assert all(s.surface == "lb" and s.live_cost for s in LB_SCENARIOS.values())
    assert [name for name, s in LB_SCENARIOS.items() if s.slow] == SLOW


def _observations(result: ScenarioResult) -> dict:
    assert result.fixture is not None
    return result.fixture["observations"]


def test_lb_health_url_records_each_trial(spec: Spec) -> None:
    observations = _observations(_run(FakeLbPlatform(spec), spec, "lb_health_url"))
    for trial in HEALTH_TRIALS:
        assert observations[f"health {trial}"] == {
            "ready": True,
            "status": 200,
            "healthAnsweredByWorker": True,
        }


def test_lb_health_url_records_a_worker_never_ready(spec: Spec) -> None:
    fake = FakeLbPlatform(spec, honor_health_path=False)
    result = _run(fake, spec, "lb_health_url")
    assert result.error is None, result.error
    observations = _observations(result)
    assert observations["health split port custom path"] == {"ready": False}
    assert observations["health same port custom path"] == {"ready": False}
    assert observations["health split port default path"]["ready"] is True
    assert fake.endpoints == {}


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
    repeated = steps["echo repeated query and headers"]["body"]
    assert repeated["probeHeadersPreserved"] is True
    assert repeated["queryNamesPreserved"] is True
    assert steps["cookies"]["headerCounts"]["set-cookie"] == 2
    assert result.fixture["observations"]["response headers"]["workerIdOnEveryResponse"]


def test_cold_start_uses_fake_clock(spec: Spec) -> None:
    result = _run(FakeLbPlatform(spec), spec, "lb_cold_start")
    assert result.fixture is not None, result.error
    assert result.fixture["observations"]["cold start"] == {
        "firstRequestStatus": 200,
        "firstRequestMs": 20_000,
        "servedAfterPingFailure": False,
    }
    steps = {step["label"]: step for step in result.fixture["steps"]}
    assert steps["first request"]["timings"]["requestMs"] == 20_000
    assert steps["after ping failure"]["status"] == 400


def test_dead_data_port_returns_bad_gateway(spec: Spec) -> None:
    result = _run(FakeLbPlatform(spec), spec, "lb_bad_gateway")
    assert result.fixture is not None, result.error
    attempts = [
        step for step in result.fixture["steps"] if step["label"].startswith("echo with dead")
    ]
    assert [step["status"] for step in attempts] == [502, 502, 502]
    assert [step["elapsedMs"] for step in attempts] == [0, 10_000, 20_000]


@pytest.mark.parametrize("buffer_sse", [False, True])
def test_sse_streamed_observation(spec: Spec, buffer_sse: bool) -> None:
    result = _run(FakeLbPlatform(spec, buffer_sse=buffer_sse), spec, "lb_stream")
    assert result.fixture is not None, result.error
    observations = result.fixture["observations"]
    assert observations["sse streamed"]["streamed"] is not buffer_sse
    assert observations["slow body"]["headersBeforeBody"] is True


def test_payload_records_sizes_and_matches(spec: Spec) -> None:
    result = _run(FakeLbPlatform(spec), spec, "lb_payload")
    assert result.fixture is not None, result.error
    steps = {step["label"]: step for step in result.fixture["steps"]}
    assert steps["upload 29 MiB known length"]["body"] == {
        "bodyLengthMatches": True,
        "bodyShaMatches": True,
        "workerSawBytes": True,
    }
    for label in ("upload 31 MiB known length", "upload 31 MiB chunked"):
        assert steps[label]["status"] == 400
        assert steps[label]["body"]["workerSawBytes"] is False
    observations = result.fixture["observations"]
    assert observations["download 29 MiB"] == {
        "bytesReceived": 29 * 1024 * 1024,
        "cutShort": False,
        "status": 200,
    }
    assert observations["download 31 MiB"]["status"] == 400


def test_websocket_records_handshake_close_and_idle(spec: Spec) -> None:
    result = _run(FakeLbPlatform(spec), spec, "lb_websocket")
    assert result.fixture is not None, result.error
    steps = {step["label"]: step for step in result.fixture["steps"]}
    assert steps["ws echo"]["body"]["received"] == [["text", 5], ["binary", 5]]
    assert steps["ws subprotocol"]["body"]["subprotocolSelected"] is True
    assert steps["ws refused"]["status"] == 403
    assert steps["ws server close 4001"]["body"]["closeCode"] == 4001
    assert steps["ws client close"]["body"]["closedBy"] == "client"
    assert result.fixture["observations"]["ws idle 90 s"]["idleSurvived"] is True


def test_affinity_header_value_never_recorded(spec: Spec) -> None:
    result = _run(FakeLbPlatform(spec), spec, "lb_affinity")
    assert result.fixture is not None, result.error
    rendered = json.dumps(result.fixture)
    assert "fakeworker" not in rendered
    assert "fake-marker-" not in rendered
    assert "conformance-unknown-worker" not in rendered
    steps = {step["label"]: step for step in result.fixture["steps"]}
    assert steps["whoami"]["headerCounts"]["x-runpod-worker-id"] == 1
    assert steps["soft to worker 1"]["body"]["worker"] == 1
    assert steps["strict to worker 2"]["body"]["worker"] == 2
    assert steps["strict to unknown"]["status"] == 404
    assert steps["strict-resume to worker 2"]["body"]["worker"] == 2
    assert result.fixture["observations"]["affinity"] == {
        "workersDiscovered": 2,
        "workersSeen": 2,
        "responseHeaderPresent": True,
    }


def test_affinity_discovers_a_second_worker_behind_sticky_routing(spec: Spec) -> None:
    result = _run(FakeLbPlatform(spec, sticky_routing=True), spec, "lb_affinity")
    assert result.error is None, result.error
    assert result.fixture is not None
    assert result.fixture["observations"]["affinity"] == {
        "workersDiscovered": 2,
        "workersSeen": 1,
        "responseHeaderPresent": True,
    }
    steps = {step["label"]: step for step in result.fixture["steps"]}
    assert steps["strict to worker 2"]["body"]["worker"] == 2


def test_slow_scenarios_record_timeouts_without_failing(spec: Spec) -> None:
    results = {name: _run(FakeLbPlatform(spec), spec, name) for name in SLOW}
    no_workers = results["lb_no_workers"].fixture
    assert no_workers is not None
    assert no_workers["steps"][-1]["transport"] == "timeout"
    affinity = results["lb_affinity_timeout"].fixture
    assert affinity is not None
    strict_wait = affinity["observations"]["strict wait"]
    assert strict_wait["responseHeaderPresent"] is True
    # The fake holds the worker, so the strict request waits for the hold to end.
    assert strict_wait["strictEndedBeforeHold"] is False
    assert strict_wait["strictWaitedMs"] > 0
    assert "fakeworker" not in json.dumps(affinity)

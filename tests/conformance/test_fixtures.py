"""The emulator against the committed live fixtures, offline (design, "Verification" 2
and 5).

Management fixtures replay on a fresh emulator. Job fixtures replay under the manual
clock with `HandlerBehaviors` standing in for the live handler (`conformance.compare.
replay_jobs`). A scenario without a fixture (not yet recorded live) is not replayed;
`--promote` is the only writer of fixtures/.
"""

import copy
import json
import threading
from functools import cache
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from conformance.compare import (
    ClockedTarget,
    compare,
    compare_jobs,
    compare_lb,
    replay,
    replay_jobs,
)
from conformance.handler_behaviors import HandlerBehaviors
from conformance.lb_replay import replay_lb
from conformance.run import ALL_SCENARIOS, FIXTURES_DIR
from conformance.targets import EmulatorTarget
from serverless_emulator.app import EmulatorState, create_api_app
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.jobs.behaviors import ScriptedBehaviors
from serverless_emulator.jobs.model import Behavior
from serverless_emulator.jobs.scheduler import STREAM_READ_WAIT_MS
from serverless_emulator.registry import FEATURES, Status
from serverless_emulator.spec import Spec, load_spec


def _load(path: Path) -> dict:
    return json.loads(path.read_text())


ALL_FIXTURES = {
    fixture["scenario"]: fixture for fixture in map(_load, sorted(FIXTURES_DIR.glob("*.json")))
}
MANAGEMENT_FIXTURES = {
    name: fixture
    for name, fixture in ALL_FIXTURES.items()
    if ALL_SCENARIOS[name].surface == "management"
}
JOB_FIXTURES = {
    name: fixture for name, fixture in ALL_FIXTURES.items() if ALL_SCENARIOS[name].surface == "jobs"
}
LB_FIXTURES = {
    name: fixture for name, fixture in ALL_FIXTURES.items() if ALL_SCENARIOS[name].surface == "lb"
}
LB_REPLAYED = (
    "lb_crud",
    "lb_paused",
    "lb_requests",
    "lb_health_url",
    "lb_kind_mismatch",
    "lb_cold_start",
    "lb_bad_gateway",
    "lb_stream",
    "lb_payload",
    "lb_websocket",
    "lb_affinity",
    "lb_no_workers",
    "lb_processing_timeout",
    "lb_affinity_timeout",
)
# LB steps removed from both sides before comparing; each needs a reason and a gap in
# docs/design-load-balanced.md, like JOB_STEP_EXEMPT. No whole steps so far. One
# field-level exemption: `requestUrls` read through `EMULATOR_LB_BASE` in
# conformance/compare.py (gap row "`requestUrls` host vs. path prefix" in
# design-load-balanced.md, "Probed rules: load-balanced endpoints").
LB_STEP_EXEMPT: frozenset[str] = frozenset()
# Boolean LB observation facts (`scenario:observation:fact`) removed from both sides
# before comparing; each needs a reason and a gap in docs/design-load-balanced.md.
LB_OBSERVATION_EXEMPT = frozenset(
    {
        # Live gives each LB endpoint its own host; the emulator's base is a path prefix
        # (gap row "`requestUrls` host vs. path prefix").
        "lb_crud:lb defaults:baseIsEndpointHost",
    }
)
# Numeric LB observation facts (`observation:fact`) compared exactly, per scenario: counts
# that do not depend on the replay's time scale.
LB_NUMERIC_FACTS: dict[str, frozenset[str]] = {
    "lb_affinity": frozenset({"affinity:workersSeen", "affinity:workersDiscovered"}),
}
# LB steps (`scenario:step`) whose integer `body.worker` ordinal reads as `<ordinal>` on both
# sides; a missing or non-integer ordinal still differs. Which ready worker unpinned traffic
# reaches is assumed (fewest in flight, then registration order). Live sent it to the worker
# the scenario discovered second, which ordinals assigned at first sight cannot reproduce
# under any registration order: discovery always sees the unpinned worker first.
LB_WORKER_ORDINAL_EXEMPT = frozenset(
    {
        "lb_affinity:whoami",
        *(f"lb_affinity:whoami {n}" for n in range(2, 7)),
        "lb_affinity:soft to unknown",
    }
)

# Job steps removed from both sides before comparing, each a known gap in docs/design.md.
JOB_STEP_EXEMPT = frozenset(
    {
        # Live answered `IN_PROGRESS` after a cold start; the emulator has none.
        "run_without_input:runsync without input",
        # Live started the queued job about 10 s after the occupier was cancelled; the
        # emulator frees the slot at the cancel ("Slot after a cancel").
        *(
            f"stream_lifecycle:lifecycle reader {reader} read {n}"
            for reader, n in (("A", 1), ("A", 2), ("B", 1), ("A", 3), ("A", 4), ("B", 2))
        ),
        # Live let the stream run past its 5 s limit; the emulator ends it at the limit
        # ("Timeout enforcement on a streaming job").
        *(f"stream_cancel_timeout:timeout trial reader A read {n}" for n in range(3, 10)),
        *(f"stream_cancel_timeout:timeout trial status {n}" for n in range(3, 10)),
        # Live set `gpu.minCudaVersion` (value masked) with no CUDA field sent; the
        # emulator leaves it null ("A CUDA floor on GPU endpoints from a template").
        "openai_vllm:create endpoint",
        "openai_vllm:create paused endpoint",
    }
)


def _without_exempt_steps(name: str, fixture: dict) -> dict:
    exempt = {
        ref.partition(":")[2]
        for ref in JOB_STEP_EXEMPT | LB_STEP_EXEMPT
        if ref.startswith(f"{name}:")
    }
    return {**fixture, "steps": [s for s in fixture["steps"] if s["label"] not in exempt]}


def _without_exempt_observations(name: str, fixture: dict) -> dict:
    exempt = [ref.split(":", 2)[1:] for ref in LB_OBSERVATION_EXEMPT if ref.startswith(f"{name}:")]
    observations = {
        observation: {
            key: value for key, value in facts.items() if [observation, key] not in exempt
        }
        for observation, facts in fixture.get("observations", {}).items()
    }
    return {**fixture, "observations": observations}


def _without_exempt_ordinals(name: str, fixture: dict) -> dict:
    exempt = {
        ref.partition(":")[2] for ref in LB_WORKER_ORDINAL_EXEMPT if ref.startswith(f"{name}:")
    }

    def masked(step: dict) -> dict:
        body = step.get("body")
        if step["label"] not in exempt or not isinstance(body, dict):
            return step
        worker = body.get("worker")
        if not isinstance(worker, int) or isinstance(worker, bool):
            return step
        return {**step, "body": {**body, "worker": "<ordinal>"}}

    return {**fixture, "steps": [masked(step) for step in fixture["steps"]]}


def _lb_comparable(name: str, fixture: dict) -> dict:
    fixture = _without_exempt_observations(name, _without_exempt_steps(name, fixture))
    return _without_exempt_ordinals(name, fixture)


@cache
def _differences(name: str) -> tuple[str, ...]:
    """Replay scenario `name` on a fresh emulator and compare it with its fixture."""
    if name in LB_FIXTURES:
        result = replay_lb(name, _spec())
        assert result.error is None, f"{name}: {result.error}"
        assert result.fixture is not None
        return tuple(
            compare_lb(
                _lb_comparable(name, LB_FIXTURES[name]),
                _lb_comparable(name, result.fixture),
                numeric_facts=LB_NUMERIC_FACTS.get(name, frozenset()),
            )
        )
    if name in JOB_FIXTURES:
        result = replay_jobs(name, _spec())
        assert result.error is None, f"{name}: {result.error}"
        assert result.fixture is not None
        return tuple(
            compare_jobs(
                _without_exempt_steps(name, JOB_FIXTURES[name]),
                _without_exempt_steps(name, result.fixture),
            )
        )
    result = replay(name, _spec())
    assert result.error is None, f"{name}: {result.error}"
    assert result.fixture is not None
    return tuple(compare(MANAGEMENT_FIXTURES[name], result.fixture))


@cache
def _spec() -> Spec:
    return load_spec()


def test_management_fixtures_were_recorded_live() -> None:
    # The replay set is non-empty and holds only promoted live recordings.
    assert set(MANAGEMENT_FIXTURES) >= {
        "template_crud",
        "endpoint_crud_queue",
        "management_errors",
        "management_rules",
        "cuda_patch_conflict",
        "template_delete_bound",
    }
    assert {f["source"] for f in MANAGEMENT_FIXTURES.values()} == {"public Runpod API"}


@pytest.mark.parametrize("name", sorted(MANAGEMENT_FIXTURES))
def test_management_fixtures_match_emulator(name: str) -> None:
    assert list(_differences(name)) == []


def test_job_fixtures_were_recorded_live() -> None:
    assert set(JOB_FIXTURES) >= {
        "stream_lifecycle",
        "stream_late_reader",
        "stream_aggregate",
        "stream_failure_retry",
        "stream_cancel_timeout",
        "stream_errors",
        "openai_custom_worker",
        "openai_shaped_worker",
        "openai_vllm",
        "run_status_lifecycle",
        "runsync_wait_expiry",
        "fail_status",
        "purge_queue",
        "execution_timeout_then_retry",
        "endpoint_timeout_precedence",
        "ttl_started_job",
    }
    assert {f["source"] for f in JOB_FIXTURES.values()} == {"public Runpod API"}


@pytest.mark.parametrize("name", sorted(JOB_FIXTURES))
def test_job_fixtures_match_emulator(name: str) -> None:
    assert list(_differences(name)) == []


def test_lb_replay_covers_every_fixture() -> None:
    assert set(LB_FIXTURES) == set(LB_REPLAYED)


def test_ordinal_exemption_still_compares_presence() -> None:
    name, label = "lb_affinity", "whoami"
    assert f"{name}:{label}" in LB_WORKER_ORDINAL_EXEMPT
    expected = LB_FIXTURES[name]
    actual = copy.deepcopy(expected)
    (step,) = [s for s in actual["steps"] if s["label"] == label]
    step["body"]["worker"] = step["body"]["worker"] % 2 + 1  # the other ordinal
    assert compare_lb(_lb_comparable(name, expected), _lb_comparable(name, actual)) == []
    del step["body"]["worker"]
    assert compare_lb(_lb_comparable(name, expected), _lb_comparable(name, actual)) == [
        f"step {label!r}: body.worker: missing key"
    ]
    step["body"]["worker"] = "1"
    assert compare_lb(_lb_comparable(name, expected), _lb_comparable(name, actual)) != []


@pytest.mark.parametrize("name", LB_REPLAYED)
def test_lb_fixtures_match_emulator(name: str) -> None:
    assert list(_differences(name)) == []


def test_exemptions_are_live() -> None:
    for exempt, fixtures in ((JOB_STEP_EXEMPT, JOB_FIXTURES), (LB_STEP_EXEMPT, LB_FIXTURES)):
        for ref in exempt:
            scenario, sep, label = ref.partition(":")
            assert sep and scenario in fixtures, ref
            assert label in [step["label"] for step in fixtures[scenario]["steps"]], ref
    for ref in LB_OBSERVATION_EXEMPT:
        scenario, observation, fact = ref.split(":")
        assert scenario in LB_REPLAYED, ref
        assert isinstance(LB_FIXTURES[scenario]["observations"][observation][fact], bool), ref
    for ref in LB_WORKER_ORDINAL_EXEMPT:
        scenario, sep, label = ref.partition(":")
        assert sep and scenario in LB_REPLAYED, ref
        steps = [step for step in LB_FIXTURES[scenario]["steps"] if step["label"] == label]
        assert len(steps) == 1, ref
        assert isinstance(steps[0]["body"]["worker"], int), ref
    for scenario, facts in LB_NUMERIC_FACTS.items():
        for ref in facts:
            observation, _, fact = ref.partition(":")
            value = LB_FIXTURES[scenario]["observations"][observation][fact]
            assert isinstance(value, int) and not isinstance(value, bool), (scenario, ref)


def test_supported_features_have_fixture_steps() -> None:
    fixtures = {**MANAGEMENT_FIXTURES, **JOB_FIXTURES, **LB_FIXTURES}
    supported = [f for f in FEATURES if f.status is Status.SUPPORTED]
    surfaces = {f.surface for f in supported}
    assert surfaces == {"management", "jobs", "lb"}
    for feature in supported:
        assert feature.fixture_steps, f"{feature.id} has no fixture_steps"
        for ref in feature.fixture_steps:
            scenario, sep, label = ref.partition(":")
            assert sep and scenario in fixtures, f"{feature.id}: no fixture for {ref!r}"
            assert ref not in JOB_STEP_EXEMPT | LB_STEP_EXEMPT | LB_WORKER_ORDINAL_EXEMPT, (
                f"{feature.id}: {ref!r} is not compared"
            )
            labels = [step["label"] for step in fixtures[scenario]["steps"]]
            assert label in labels, f"{feature.id}: {ref!r} is not a fixture step"
            assert _differences(scenario) == (), f"{feature.id}: {scenario} does not replay"


# --- timeout and ttl probes (Task 11) ---------------------------------------------------


def _replayed_observations(name: str) -> dict:
    """Run a probe scenario on the emulator; its checkpoints must hold there too."""
    result = replay_jobs(name, _spec())
    assert result.error is None, f"{name}: {result.error}"
    assert result.checkpoints
    assert all(ok for _, ok in result.checkpoints)
    assert result.cleanup_failures == []
    assert result.fixture is not None
    return result.fixture["observations"]


# The probes key their verdicts on `TIMED_OUT`, which live never answered (a timeout ends
# FAILED), so those booleans read false on both targets; the statuses and timings carry the
# answer (design, "Probed rules").


def test_timeout_probe_reads_the_emulator_rules() -> None:
    observed = _replayed_observations("execution_timeout_then_retry")
    live = JOB_FIXTURES["execution_timeout_then_retry"]["observations"]
    enforcement = observed["execution timeout enforcement"]
    for trial in ("endpointOnly", "policyOnly"):
        assert live["execution timeout enforcement"][trial]["status"] == "FAILED"
        assert enforcement[trial]["status"] == "FAILED"
        assert enforcement[trial]["executionTime"] == 10_000  # exactly the limit
    # The policy-only job waits out the endpoint-only job's held slot (25 s after its
    # timeout; live: 20 083).
    assert enforcement["policyOnly"]["delayTime"] == 25_000
    assert observed["endpoint timeout settings"] == {
        "createdTimeout": 10_000,
        "patch0ResponseTimeout": 0,
        "patch0GetTimeout": 0,
    }
    assert "worker wait" not in observed  # only a TIMED_OUT trial waits
    retry = observed["retry after timeout"]
    assert retry["retryHttpStatus"] == 200 and retry["nonTerminalSeenAfterRetry"]
    assert retry["retriedPolicyOnlyTrial"] and not retry["timedOutJobFound"]
    assert retry["statusesAfterRetry"] == live["retry after timeout"]["statusesAfterRetry"]
    # A fresh deadline per attempt; delayTime from the original submission (at 10 000) to
    # the end of the first attempt's held slot (timeout at 45 000 + 25 000; live: 63 593).
    assert retry["retryAttempt"] == {
        "status": "FAILED",
        "delayTime": 60_000,
        "executionTime": 10_000,
    }


def test_precedence_probe_reads_policy_wins_on_the_emulator() -> None:
    precedence = _replayed_observations("endpoint_timeout_precedence")["timeout precedence"]
    live = JOB_FIXTURES["endpoint_timeout_precedence"]["observations"]["timeout precedence"]
    for trial, status, execution_ms in (
        ("endpoint10000Policy30000", "COMPLETED", 20_000),
        ("endpoint30000Policy10000", "FAILED", 10_000),
    ):
        assert live[trial]["status"] == status
        assert precedence[trial]["status"] == status
        assert precedence[trial]["executionTime"] == execution_ms


def test_started_ttl_probe_sees_the_emulator_remove_the_job() -> None:
    ttl = _replayed_observations("ttl_started_job")["ttl on a started job"]
    assert ttl["inProgressBeforeTtl"] and not ttl["inconclusive"]
    # Removed like live (`ttl_started_job: status at 30 s`); the ttl origin is still open.
    assert ttl["httpStatusAtRead"] == 404
    assert ttl["atRead"] == {"status": None}


# --- handler behaviors -----------------------------------------------------------------


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ({}, Behavior(outcome="FAILED", executionMs=1, error="input is missing")),
        (
            {"input": {"mode": "fail"}},
            Behavior(outcome="FAILED", executionMs=1, error="conformance failure"),
        ),
        (
            {"input": {"mode": "dance"}},
            Behavior(outcome="FAILED", executionMs=1, error="unknown mode 'dance'"),
        ),
        (
            {"input": {"mode": "sleep", "seconds": 2.5, "value": 7}},
            Behavior(executionMs=2500, output={"value": 7}),
        ),
        ({"input": {"mode": "echo", "value": "x"}}, Behavior(executionMs=1, output={"value": "x"})),
        (
            {"input": {"value": [1]}},
            Behavior(executionMs=1, output={"value": None, "inputShape": {"value": "array"}}),
        ),
        ({"input": {}}, Behavior(executionMs=1, output={"value": None, "inputShape": {}})),
    ],
)
def test_handler_behaviors_mirror_the_handler(body: dict, expected: Behavior) -> None:
    behaviors = HandlerBehaviors()
    assert behaviors.for_submission("e", body) == expected
    assert behaviors.for_retry("e", "j", body) == expected


# --- compare_jobs ----------------------------------------------------------------------


def test_compare_jobs_ignores_dropped_keys_at_any_depth() -> None:
    expected, actual = _fixture(), _fixture()
    expected["steps"][0]["body"]["_droppedKeys"] = 2
    expected["steps"][1]["body"]["templates"][0]["_droppedKeys"] = 4
    original = copy.deepcopy(expected)
    assert compare_jobs(expected, actual) == []
    assert expected == original
    actual["steps"][1]["body"]["extra"] = 1
    assert compare_jobs(expected, actual) == [
        f"step {actual['steps'][1]['label']!r}: body.extra: unexpected key"
    ]


def test_compare_jobs_absorbs_keys_an_older_fixture_counted_as_dropped() -> None:
    # A fixture recorded before `error` was allowlisted shows it only as a dropped key.
    expected, actual = _fixture(), _fixture()
    for fixture in (expected, actual):
        fixture["steps"][0]["body"]["status"] = "FAILED"
    expected["steps"][0]["body"]["_droppedKeys"] = 2
    actual["steps"][0]["body"]["error"] = "job failed"
    assert compare_jobs(expected, actual) == []
    # Only that key: any other extra key is reported, dropped keys or not.
    actual["steps"][0]["body"]["output"] = 1
    assert compare_jobs(expected, actual) == ["step 'create': body.output: unexpected key"]


def test_compare_jobs_absorbs_error_only_on_failed_bodies() -> None:
    expected, actual = _fixture(), _fixture()
    for fixture in (expected, actual):
        fixture["steps"][0]["body"]["status"] = "COMPLETED"
    expected["steps"][0]["body"]["_droppedKeys"] = 1
    actual["steps"][0]["body"]["error"] = "job failed"
    assert compare_jobs(expected, actual) == ["step 'create': body.error: unexpected key"]


# --- ClockedTarget ---------------------------------------------------------------------


def _clocked(spec: Spec, behavior: Behavior) -> tuple[ClockedTarget, EmulatorState, str]:
    config = EmulatorConfig(clock="manual")
    behaviors = ScriptedBehaviors()
    state = EmulatorState.create(config, spec, behaviors=behaviors)
    client = EmulatorTarget(TestClient(create_api_app(config, state)))
    target = ClockedTarget(client, state.scheduler)
    body = {
        "name": "conformance-clocked",
        "type": "QUEUE",
        "workers": {"min": 0, "max": 1},
        "image": "conformance-handler:dev",
        "cpu": [{"id": "cpu3c", "vcpuCount": 2}],
        "scaling": {"type": "QUEUE_DELAY", "queueDelay": 4},
    }
    endpoint_id = target.request("management", "POST", "/v2/serverless", json=body).json()["id"]
    behaviors.set_default(endpoint_id, behavior)
    return target, state, endpoint_id


def test_clocked_target_advances_virtual_time_for_runsync(spec: Spec) -> None:
    target, state, endpoint_id = _clocked(spec, Behavior(executionMs=4000, output=1))
    response = target.request("jobs", "POST", f"/v2/{endpoint_id}/runsync", json={"input": 1})
    assert response.json()["status"] == "COMPLETED"
    assert state.scheduler.now_ms() == 4000  # advanced exactly to the finish, no further


def test_clocked_target_stops_at_wait_expiry(spec: Spec) -> None:
    target, state, endpoint_id = _clocked(spec, Behavior(executionMs=10_000))
    path = f"/v2/{endpoint_id}/runsync?wait=2000"
    response = target.request("jobs", "POST", path, json={"input": 1})
    assert response.json()["status"] == "IN_PROGRESS"
    assert state.scheduler.now_ms() == 2000


def test_clocked_target_does_not_advance_for_instant_jobs_or_other_requests(spec: Spec) -> None:
    target, state, endpoint_id = _clocked(spec, Behavior(output=1))
    response = target.request("jobs", "POST", f"/v2/{endpoint_id}/runsync", json={"input": 1})
    assert response.json()["status"] == "COMPLETED"
    assert target.request("jobs", "POST", f"/v2/{endpoint_id}/run", json={}).status_code == 200
    assert state.scheduler.now_ms() == 0


def test_clocked_target_drives_a_stream_read_to_the_next_chunk(spec: Spec) -> None:
    target, state, endpoint_id = _clocked(spec, Behavior(executionMs=4000, stream=["a", "b"]))
    job_id = target.request("jobs", "POST", f"/v2/{endpoint_id}/run", json={}).json()["id"]
    read = target.request("jobs", "GET", f"/v2/{endpoint_id}/stream/{job_id}")
    assert read.json() == {"status": "IN_PROGRESS", "stream": [{"output": "a"}]}
    assert state.scheduler.now_ms() == 2000  # the first chunk, no further
    read = target.request("jobs", "GET", f"/v2/{endpoint_id}/stream/{job_id}")
    assert read.json() == {"status": "IN_PROGRESS", "stream": [{"output": "b"}]}
    assert state.scheduler.now_ms() == 4000


def test_clocked_target_drives_a_stream_read_to_its_wait_expiry(spec: Spec) -> None:
    target, state, endpoint_id = _clocked(spec, Behavior(executionMs=60_000, stream=["a"]))
    job_id = target.request("jobs", "POST", f"/v2/{endpoint_id}/run", json={}).json()["id"]
    read = target.request("jobs", "GET", f"/v2/{endpoint_id}/stream/{job_id}")
    assert read.json() == {"status": "IN_PROGRESS", "stream": []}
    assert state.scheduler.now_ms() == STREAM_READ_WAIT_MS


def test_clocked_target_drives_an_sse_capture_to_the_end(spec: Spec) -> None:
    events = ["data: 1\n\n", "data: 2\n\n", "data: [DONE]\n\n"]
    target, state, endpoint_id = _clocked(spec, Behavior(executionMs=3000, stream=events))
    path = f"/v2/{endpoint_id}/openai/v1/chat/completions"
    capture = target.stream("jobs", "POST", path, json={"stream": True}, max_s=5, max_bytes=4096)
    assert capture.status == 200
    assert not capture.cut_short
    assert [line for _, line in capture.lines] == ["data: 1", "", "data: 2", "", "data: [DONE]", ""]
    assert state.scheduler.now_ms() == 3000


def test_clocked_target_reraises_the_runsync_exception(spec: Spec) -> None:
    class Broken:
        name = "broken"

        def request(self, *args: object, **kwargs: object) -> httpx.Response:
            raise httpx.ConnectError("no route")

    state = EmulatorState.create(EmulatorConfig(clock="manual"), spec)
    target = ClockedTarget(Broken(), state.scheduler)
    with pytest.raises(httpx.ConnectError):
        target.request("jobs", "POST", "/v2/e/runsync", json={})
    assert not any(t.name == "clocked-request" for t in threading.enumerate())


# --- compare ---------------------------------------------------------------------------


def _fixture() -> dict:
    def step(label: str, method: str, path: str, status: int, body: object) -> dict:
        content_type = "application/problem+json" if status >= 400 else "application/json"
        return {
            "label": label,
            "method": method,
            "path": path,
            "status": status,
            "contentType": content_type,
            "body": body,
            "elapsedMs": 10,
        }

    return {
        "scenario": "s",
        "observedOn": "2026-12-05",
        "source": "public Runpod API",
        "steps": [
            step("create", "POST", "/v2/templates", 201, {"id": "<id>", "name": "<str>"}),
            step("list", "GET", "/v2/templates", 200, {"templates": [{"id": "<id>"}]}),
            step(
                "bad",
                "POST",
                "/v2/templates",
                422,
                {"title": "Unprocessable Entity", "errors": ["<str>", "<str>"]},
            ),
        ],
        "observations": {"defaults": {"disk": 0}},
    }


def test_compare_equal_fixtures_and_ignores_evidence() -> None:
    expected, actual = _fixture(), _fixture()
    actual["observedOn"], actual["source"] = "2026-12-06", "serverless-emulator"
    actual["steps"][0]["elapsedMs"] = 999
    actual["steps"][0]["timings"] = {"delayTime": 1}
    actual["observations"] = {"defaults": {"disk": 50}}
    assert compare(expected, actual) == []


def test_compare_reports_status_mismatch() -> None:
    expected, actual = _fixture(), _fixture()
    actual["steps"][0]["status"] = 200
    assert compare(expected, actual) == ["step 'create': status 201 != 200"]


def test_compare_reports_step_order_change() -> None:
    expected, actual = _fixture(), _fixture()
    actual["steps"][0], actual["steps"][1] = actual["steps"][1], actual["steps"][0]
    differences = compare(expected, actual)
    assert differences
    assert any("order" in d for d in differences), differences


def test_compare_reports_missing_and_extra_steps() -> None:
    expected, actual = _fixture(), _fixture()
    actual["steps"][2]["label"] = "renamed"
    differences = compare(expected, actual)
    assert any("'bad'" in d and "missing" in d for d in differences), differences
    assert any("'renamed'" in d and "unexpected" in d for d in differences), differences


def test_compare_reports_list_length_change() -> None:
    expected, actual = _fixture(), _fixture()
    actual["steps"][2]["body"]["errors"] = ["<str>"]
    assert compare(expected, actual) == ["step 'bad': body.errors: list length 2 != 1"]
    expected, actual = _fixture(), _fixture()
    actual["steps"][1]["body"]["templates"].append({"id": "<id>"})
    assert compare(expected, actual) == ["step 'list': body.templates: list length 1 != 2"]


def test_compare_reports_body_and_request_fields() -> None:
    expected, actual = _fixture(), _fixture()
    actual["steps"][0]["body"]["_droppedKeys"] = 1
    del actual["steps"][0]["body"]["name"]
    actual["steps"][1]["path"] = "/v2/serverless"
    actual["steps"][2]["contentType"] = "application/json"
    original = copy.deepcopy(actual)
    assert sorted(compare(expected, actual)) == sorted(
        [
            "step 'create': body._droppedKeys: unexpected key",
            "step 'create': body.name: missing key",
            "step 'list': path '/v2/templates' != '/v2/serverless'",
            "step 'bad': contentType 'application/problem+json' != 'application/json'",
        ]
    )
    assert actual == original  # compare does not mutate its inputs


# --- OpenAI route observations ------------------------------------------------------------


@pytest.mark.parametrize("name", ["openai_custom_worker", "openai_shaped_worker", "openai_vllm"])
def test_openai_health_deltas_match_the_fixture(name: str) -> None:
    """`compare` ignores observations, so check the job counts each call left behind:
    accepted calls add one job, refused calls none, failures count as failed."""
    result = replay_jobs(name, _spec())
    assert result.error is None and result.fixture is not None
    live = JOB_FIXTURES[name]["observations"]
    replayed = result.fixture["observations"]
    deltas = sorted(key for key in live if key.endswith("health delta"))
    assert deltas == sorted(key for key in replayed if key.endswith("health delta"))
    for key in deltas:
        assert (replayed[key] or {}).get("jobs") == (live[key] or {}).get("jobs"), key
    if name == "openai_vllm":
        for fixture in (JOB_FIXTURES[name], result.fixture):
            (step,) = [s for s in fixture["steps"] if s["label"] == "chat disconnect"]
            assert step["cutShort"] is True

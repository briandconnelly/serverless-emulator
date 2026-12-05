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

from conformance.compare import ClockedTarget, compare, compare_jobs, replay, replay_jobs
from conformance.handler_behaviors import HandlerBehaviors
from conformance.run import FIXTURES_DIR
from conformance.scenarios import SCENARIOS
from conformance.targets import EmulatorTarget
from serverless_emulator.app import EmulatorState, create_api_app
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.jobs.behaviors import ScriptedBehaviors
from serverless_emulator.jobs.model import Behavior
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
    if SCENARIOS[name].surface == "management"
}
JOB_FIXTURES = {
    name: fixture for name, fixture in ALL_FIXTURES.items() if SCENARIOS[name].surface == "jobs"
}

# Supported rows evidenced only by a live observation that no committed fixture holds.
# endpoint-name-reserved: design, "Probed rules" ("observed live, not fixtured"). The
# `endpoint_name_reserved` scenario records it on the next live run; remove the entry
# and fill the row's fixture_steps once that fixture is promoted.
LIVE_ONLY_UNFIXTURED = frozenset({"management.rule.endpoint-name-reserved"})

# Job scenarios not replayed: the live API enforced no 5 s timeout on a 10 s job; the
# emulator enforces the assumed rule (design, "Probed rules"). Task 11 re-records these
# scenarios.
JOB_SCENARIO_EXEMPT = frozenset({"execution_timeout_then_retry", "endpoint_timeout_precedence"})
# Job steps removed from both sides before comparing: live answered `IN_PROGRESS` after a
# cold start; the emulator has none.
JOB_STEP_EXEMPT = frozenset({"run_without_input:runsync without input"})
# Supported job rows settled by an assumed rule that no fixture shows: the execution
# timeout was never enforced live (design, "Probed rules").
ASSUMED_UNFIXTURED = frozenset({"jobs.policy.executionTimeout"})


def _without_exempt_steps(name: str, fixture: dict) -> dict:
    exempt = {ref.partition(":")[2] for ref in JOB_STEP_EXEMPT if ref.startswith(f"{name}:")}
    return {**fixture, "steps": [s for s in fixture["steps"] if s["label"] not in exempt]}


@cache
def _differences(name: str) -> tuple[str, ...]:
    """Replay scenario `name` on a fresh emulator and compare it with its fixture."""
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
    assert set(JOB_FIXTURES) - JOB_SCENARIO_EXEMPT >= {
        "run_status_lifecycle",
        "runsync_wait_expiry",
        "fail_status",
        "purge_queue",
    }
    assert {f["source"] for f in JOB_FIXTURES.values()} == {"public Runpod API"}


@pytest.mark.parametrize("name", sorted(set(JOB_FIXTURES) - JOB_SCENARIO_EXEMPT))
def test_job_fixtures_match_emulator(name: str) -> None:
    assert list(_differences(name)) == []


def test_exemptions_are_live() -> None:
    assert JOB_SCENARIO_EXEMPT <= set(JOB_FIXTURES)
    for ref in JOB_STEP_EXEMPT:
        scenario, sep, label = ref.partition(":")
        assert sep and scenario in JOB_FIXTURES, ref
        assert scenario not in JOB_SCENARIO_EXEMPT, ref
        assert label in [step["label"] for step in JOB_FIXTURES[scenario]["steps"]], ref


def test_supported_features_have_fixture_steps() -> None:
    fixtures = {**MANAGEMENT_FIXTURES, **JOB_FIXTURES}
    unfixtured = LIVE_ONLY_UNFIXTURED | ASSUMED_UNFIXTURED
    supported = [f for f in FEATURES if f.status is Status.SUPPORTED]
    assert {f.surface for f in supported} == {"management", "jobs"}
    for feature in supported:
        if feature.id in unfixtured:
            # Once fixtured, the row must cite its steps and leave the exemption list.
            assert feature.fixture_steps == (), f"{feature.id}: drop it from its exemption list"
            continue
        assert feature.fixture_steps, f"{feature.id} has no fixture_steps"
        for ref in feature.fixture_steps:
            scenario, sep, label = ref.partition(":")
            assert sep and scenario in fixtures, f"{feature.id}: no fixture for {ref!r}"
            assert scenario not in JOB_SCENARIO_EXEMPT, f"{feature.id}: {ref!r} is not replayed"
            assert ref not in JOB_STEP_EXEMPT, f"{feature.id}: {ref!r} is not compared"
            labels = [step["label"] for step in fixtures[scenario]["steps"]]
            assert label in labels, f"{feature.id}: {ref!r} is not a fixture step"
            assert _differences(scenario) == (), f"{feature.id}: {scenario} does not replay"
    supported_ids = {f.id for f in supported}
    assert LIVE_ONLY_UNFIXTURED <= supported_ids
    assert ASSUMED_UNFIXTURED <= {f.id for f in supported if f.assumed}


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


def test_timeout_probe_reads_the_emulator_rules() -> None:
    observed = _replayed_observations("execution_timeout_then_retry")
    enforcement = observed["execution timeout enforcement"]
    assert enforcement["policyOnlyTimedOut"] and enforcement["endpointOnlyTimedOut"]
    assert enforcement["policyOnly"]["executionTime"] == 10_000
    assert observed["endpoint timeout settings"] == {
        "createdTimeout": 10_000,
        "patch0ResponseTimeout": 0,
        "patch0GetTimeout": 0,
    }
    # The emulator frees the slot at the timeout, so no wait is needed.
    wait = observed["worker wait"]
    assert wait["afterEndpointOnlyIdle"] and wait["afterEndpointOnlySeconds"] == 0
    assert wait["afterPolicyOnlyIdle"] and wait["afterPolicyOnlySeconds"] == 0
    retry = observed["retry after timeout"]
    assert retry["timedOutJobFound"] and retry["retryHttpStatus"] == 200
    assert retry["retriedPolicyOnlyTrial"] and retry["nonTerminalSeenAfterRetry"]
    # The emulator restarts the deadline on each attempt (design, assumed).
    assert retry["retryAttempt"] == {"status": "TIMED_OUT", "delayTime": 0, "executionTime": 10_000}
    assert retry["statusesAfterRetry"][-1] == {"status": "TIMED_OUT"}


def test_precedence_probe_reads_policy_wins_on_the_emulator() -> None:
    precedence = _replayed_observations("endpoint_timeout_precedence")["timeout precedence"]
    assert precedence["endpoint10000Policy30000"]["status"] == "COMPLETED"
    assert precedence["endpoint30000Policy10000"]["status"] == "TIMED_OUT"
    verdicts = ("jobPolicyWins", "endpointWins", "shorterWins", "longerWinsOrNoneEnforced")
    assert [precedence[v] for v in verdicts] == [True, False, False, False]


def test_started_ttl_probe_sees_the_emulator_remove_the_job() -> None:
    ttl = _replayed_observations("ttl_started_job")["ttl on a started job"]
    assert ttl["inProgressBeforeTtl"] and not ttl["inconclusive"]
    # The emulator counts ttl from submission, also for a running job (design, assumed).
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
        ({"input": {"mode": "echo", "value": "x"}}, Behavior(output={"value": "x"})),
        ({"input": {"value": [1]}}, Behavior(output={"value": [1]})),
        ({"input": {}}, Behavior(output={"value": None})),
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
    actual["steps"][0]["body"]["extra"] = 1
    assert compare_jobs(expected, actual) == ["step 'create': body.extra: unexpected key"]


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


def test_clocked_target_reraises_the_runsync_exception(spec: Spec) -> None:
    class Broken:
        name = "broken"

        def request(self, *args: object, **kwargs: object) -> httpx.Response:
            raise httpx.ConnectError("no route")

    state = EmulatorState.create(EmulatorConfig(clock="manual"), spec)
    target = ClockedTarget(Broken(), state.scheduler)
    with pytest.raises(httpx.ConnectError):
        target.request("jobs", "POST", "/v2/e/runsync", json={})
    assert not any(t.name == "clocked-runsync" for t in threading.enumerate())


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

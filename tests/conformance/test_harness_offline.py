import httpx
import pytest
from fastapi.testclient import TestClient

from conformance.normalize import redact_check, spec_allowlist
from conformance.run import REPO, ScenarioResult, main, run_scenario
from conformance.scenarios import SCENARIOS, Recorder
from conformance.targets import EmulatorTarget
from serverless_emulator.app import EmulatorState, create_api_app
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.spec import Spec

MANAGEMENT = sorted(name for name, s in SCENARIOS.items() if s.surface == "management")


def test_scenario_names_cover_the_brief() -> None:
    assert set(MANAGEMENT) >= {
        "template_crud",
        "endpoint_crud_queue",
        "management_errors",
        "management_rules",
        "cuda_patch_conflict",
        "template_delete_bound",
    }
    assert all(s.live_cost and "\n" not in s.live_cost for s in SCENARIOS.values())
    assert [name for name, s in SCENARIOS.items() if s.slow] == ["run_retention"]


def _run(name: str, spec: Spec, config: EmulatorConfig, state: EmulatorState) -> ScenarioResult:
    allowed_keys, literals = spec_allowlist(spec.document)
    return run_scenario(
        EmulatorTarget(TestClient(create_api_app(config, state))),
        SCENARIOS[name],
        handler_image="conformance-handler:dev",
        allowed_keys=allowed_keys,
        literals=literals,
        source="serverless-emulator",
    )


# Each supported management.rule row's step (Ruling R4) and the 400 detail it must
# provoke on the emulator, so the step exercises the rule rather than, say, a schema 422.
RULE_STEPS = {
    "management_rules": {
        "rule compute-exactly-one: create with gpu and cpu": "exactly one of gpu or cpu",
        "rule compute-exactly-one: create with neither gpu nor cpu": "exactly one of gpu or cpu",
        "rule compute-family-immutable: patch cpu endpoint with gpu": "compute family",
        "rule cuda-exclusive: create with allowedCudaVersions and minCudaVersion": (
            "mutually exclusive"
        ),
        "rule idle-timeout-request-count: create with idleTimeout on REQUEST_COUNT": (
            "idleTimeout does not apply"
        ),
        "rule cpu-vcpu-power-of-two: create with vcpuCount 6": "power of two",
        "rule mounts-one-kind: create with network and global volumes": "one kind of volume",
        "rule network-volumes-agree: create with disagreeing networkVolumes": "must agree",
        "rule args-shape: create template with args of neither shape": "args must be",
        "rule args-command-agree: create template with args disagreeing with cmd": "same command",
    },
    "cuda_patch_conflict": {
        "patch allowedCudaVersions without clearing minCudaVersion": "mutually exclusive",
    },
    "template_delete_bound": {
        "delete bound template while endpoint exists": "in use by a pod or serverless endpoint",
    },
}


@pytest.mark.parametrize("name", sorted(RULE_STEPS))
def test_rule_steps_hit_their_rule(
    name: str, spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    result = _run(name, spec, config, state)
    steps = {step.label: step for step in result.raw_steps}
    for label, detail in RULE_STEPS[name].items():
        step = steps[label]
        assert step.status == 400, label
        assert isinstance(step.body, dict)
        assert detail in step.body["detail"], label


def test_recorder_keeps_created_list_items_and_timings() -> None:
    allowed = frozenset({"templates", "id", "pagination", "nextCursor", "hasNextPage"})
    allowed |= {"status", "delayTime", "executionTime"}
    ticks = iter([0.0, 0.25, 0.5])
    rec = Recorder(allowed, {"status": frozenset({"COMPLETED"})}, clock=lambda: next(ticks))
    rec.register_id("mine")
    listed = {
        "templates": [{"id": "mine"}, {"id": "someone-elses"}],
        "pagination": {"nextCursor": "opaque", "hasNextPage": True},
    }
    rec.step("list", httpx.Response(200, json=listed), "GET", "/v2/templates")
    job = {"id": "mine", "status": "COMPLETED", "delayTime": 12, "executionTime": 340}
    rec.step("status", httpx.Response(200, json=job), "GET", "/v2/e/status/mine")
    with pytest.raises(ValueError, match="duplicate"):
        rec.step("list", httpx.Response(200, json={}), "GET", "/v2/templates")

    first, second = rec.fixture("s")["steps"]
    assert first["body"] == {
        "templates": [{"id": "<id>"}],
        "pagination": {"nextCursor": "<masked>", "hasNextPage": "<masked>"},
    }
    assert first["elapsedMs"] == 250
    assert second["path"] == "/v2/<str>/status/<id>"
    assert second["body"]["delayTime"] == "<int>"
    assert second["timings"] == {"delayTime": 12, "executionTime": 340}


def test_unlisted_literals_report_only_label_like_values() -> None:
    rec = Recorder(frozenset({"status"}), {"status": frozenset({"COMPLETED"})})
    body = {"status": "IN_LIMBO", "requestUrls": {"status": "https://host.test/v2/abc/status"}}
    rec.step("s", httpx.Response(200, json=body), "GET", "/v2/x")
    rec.step("t", httpx.Response(200, json={"status": "free text with abc123"}), "GET", "/v2/x")
    # URLs, ids and free text never reach the console.
    assert rec.unlisted_literals() == {("status", "IN_LIMBO")}


def test_cli_refuses_raw_dir_inside_checkout_and_unflagged_slow_scenarios() -> None:
    assert main(["--target", "emulator", "--raw-dir", str(REPO / "raw")]) == 2
    assert main(["--target", "emulator", "--scenario", "run_retention"]) == 2


@pytest.mark.parametrize("name", MANAGEMENT)
def test_management_scenarios_run_offline(
    name: str, spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    result = _run(name, spec, config, state)
    assert result.error is None
    assert result.checkpoints, "every scenario declares checkpoints"
    assert all(ok for _, ok in result.checkpoints), result.checkpoints
    assert result.cleanup_failures == []
    # Cleanup removed everything the scenario created.
    assert state.store.endpoints == {}
    assert state.store.templates == {}
    assert result.fixture is not None
    assert result.fixture["scenario"] == name
    assert result.fixture["steps"]
    redact_check(result.fixture)

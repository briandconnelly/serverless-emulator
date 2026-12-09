import json
import re
import stat
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from conformance.lb_scenarios import LB_SCENARIOS
from conformance.normalize import redact_check, spec_allowlist
from conformance.run import (
    REPO,
    ScenarioResult,
    _select,
    cleanup,
    main,
    run_scenario,
    write_cleanup_report,
)
from conformance.scenarios import (
    SCENARIOS,
    Recorder,
    Scenario,
    ScenarioContext,
    _Run,
    stream_retry_summary,
)
from conformance.targets import Api, EmulatorTarget, Target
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
        "rule args-command-agree: create template with args disagreeing with cmd": "same command",
    },
    "cuda_patch_conflict": {
        "patch allowedCudaVersions without clearing minCudaVersion": "mutually exclusive",
    },
    "endpoint_name_reserved": {
        "rule endpoint-name-reserved: create endpoint with a deleted endpoint's name": (
            "names must be unique"
        ),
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


class _FailingDeletes:
    """Passes requests through, except that every DELETE answers 500."""

    name = "failing-deletes"

    def __init__(self, inner: EmulatorTarget) -> None:
        self._inner = inner

    def request(self, api: Api, method: str, path: str, **kwargs: Any) -> httpx.Response:
        if method == "DELETE":
            return httpx.Response(500, json={})
        return self._inner.request(api, method, path, **kwargs)


def _create_template(target: EmulatorTarget, name: str) -> str:
    response = target.request(
        "management", "POST", "/v2/templates", json={"name": name, "image": "i"}
    )
    return response.json()["id"]


def test_cleanup_sweeps_creates_without_an_id(config: EmulatorConfig, state: EmulatorState) -> None:
    target = EmulatorTarget(TestClient(create_api_app(config, state)))
    _create_template(target, "conformance-s")  # as if the 2xx had carried no id
    _create_template(target, "conformance-other")  # not this run's: left alone
    ctx = ScenarioContext(handler_image="i")
    ctx.attempted += [("template", "conformance-s"), ("template", "conformance-s-missing")]
    ctx.untracked += [("template", "conformance-s"), ("template", "conformance-s-missing")]

    failures = cleanup(target, ctx, "conformance-s")

    assert [t["name"] for t in state.store.templates.values()] == ["conformance-other"]
    assert [(f.kind, f.name, f.resource_id) for f in failures] == [
        ("template", "conformance-s-missing", None)
    ]


def test_resource_names_carry_a_per_run_token(config: EmulatorConfig, state: EmulatorState) -> None:
    def names_sent(ctx: ScenarioContext) -> list[str]:
        target = EmulatorTarget(TestClient(create_api_app(config, state)))
        run = _Run("s", target, Recorder(frozenset(), {}), ctx)
        return [run.resource_name(), run.resource_name("a")]

    first, second = ScenarioContext(handler_image="i"), ScenarioContext(handler_image="i")
    assert first.token != second.token
    assert re.fullmatch(r"[0-9a-f]{6,8}", first.token)
    names = names_sent(first)
    assert names == [f"conformance-s-{first.token}", f"conformance-s-{first.token}-a"]
    assert not set(names) & set(names_sent(second))


def test_sweep_ignores_same_prefix_names_it_did_not_send(
    config: EmulatorConfig, state: EmulatorState
) -> None:
    target = EmulatorTarget(TestClient(create_api_app(config, state)))
    ctx = ScenarioContext(handler_image="i")
    mine = f"conformance-s-{ctx.token}"
    _create_template(target, mine)  # as if the 2xx had carried no id
    _create_template(target, "conformance-s-0badc0de")  # an earlier run's: left alone
    ctx.attempted.append(("template", mine))

    assert cleanup(target, ctx, "conformance-s") == []
    assert [t["name"] for t in state.store.templates.values()] == ["conformance-s-0badc0de"]


def test_fixtures_never_hold_the_run_token(
    spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    allowed_keys, literals = spec_allowlist(spec.document)
    tokens: list[str] = []

    def scenario(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
        tokens.append(ctx.token)
        run = _Run("t", target, rec, ctx)
        run.template("create template")

    result = run_scenario(
        EmulatorTarget(TestClient(create_api_app(config, state))),
        Scenario("t", "management", scenario, "free"),
        handler_image="i",
        allowed_keys=allowed_keys,
        literals=literals,
        source="serverless-emulator",
    )

    assert result.error is None
    assert result.fixture is not None
    assert tokens[0] not in json.dumps(result.fixture)


def test_cleanup_failures_hide_ids_but_report_file_has_them(
    config: EmulatorConfig, state: EmulatorState, tmp_path: Path
) -> None:
    inner = EmulatorTarget(TestClient(create_api_app(config, state)))
    template_id = _create_template(inner, "conformance-s")
    ctx = ScenarioContext(handler_image="i")
    ctx.created.append(("template", template_id))
    ctx.names[template_id] = "conformance-s"

    (failure,) = cleanup(_FailingDeletes(inner), ctx, "conformance-s")

    assert str(failure) == "template conformance-s: HTTP 500"
    assert template_id not in str(failure)
    report = write_cleanup_report(tmp_path, [failure])
    assert stat.S_IMODE(report.stat().st_mode) == 0o600
    assert f"template\t{template_id}\tconformance-s\tHTTP 500" in report.read_text()


class _FlakyDeletes:
    """Passes requests through, except that the first `failures` DELETEs raise."""

    name = "flaky-deletes"

    def __init__(self, inner: EmulatorTarget, failures: int) -> None:
        self._inner = inner
        self.remaining = failures
        self.deletes = 0

    def request(self, api: Api, method: str, path: str, **kwargs: Any) -> httpx.Response:
        if method == "DELETE":
            self.deletes += 1
            if self.remaining:
                self.remaining -= 1
                raise httpx.ReadError("connection closed")
        return self._inner.request(api, method, path, **kwargs)


def _tracked_template(inner: EmulatorTarget) -> ScenarioContext:
    template_id = _create_template(inner, "conformance-s")
    ctx = ScenarioContext(handler_image="i")
    ctx.created.append(("template", template_id))
    ctx.names[template_id] = "conformance-s"
    return ctx


def test_cleanup_retries_a_delete_that_hits_a_transport_error_once(
    config: EmulatorConfig, state: EmulatorState
) -> None:
    inner = EmulatorTarget(TestClient(create_api_app(config, state)))
    target = _FlakyDeletes(inner, failures=1)

    assert cleanup(target, _tracked_template(inner), "conformance-s") == []
    assert target.deletes == 2
    assert state.store.templates == {}


def test_cleanup_reports_a_delete_that_fails_twice(
    config: EmulatorConfig, state: EmulatorState
) -> None:
    inner = EmulatorTarget(TestClient(create_api_app(config, state)))
    target = _FlakyDeletes(inner, failures=2)

    (failure,) = cleanup(target, _tracked_template(inner), "conformance-s")

    assert target.deletes == 2  # one retry, not a loop
    assert str(failure) == "template conformance-s: ReadError"
    assert len(state.store.templates) == 1


def test_cleanup_does_not_retry_an_http_error_status(
    config: EmulatorConfig, state: EmulatorState
) -> None:
    inner = EmulatorTarget(TestClient(create_api_app(config, state)))
    deletes: list[str] = []

    class Counting(_FailingDeletes):
        def request(self, api: Api, method: str, path: str, **kwargs: Any) -> httpx.Response:
            if method == "DELETE":
                deletes.append(path)
            return super().request(api, method, path, **kwargs)

    (failure,) = cleanup(Counting(inner), _tracked_template(inner), "conformance-s")
    assert len(deletes) == 1
    assert failure.reason == "HTTP 500"


def test_endpoint_paused_is_in_the_closed_code_set(spec: Spec) -> None:
    allowed_keys, literals = spec_allowlist(spec.document)
    assert "ENDPOINT_PAUSED" in literals["code"]
    rec = Recorder(allowed_keys, literals)
    body = {"title": "Conflict", "status": 409, "detail": "d", "code": "ENDPOINT_PAUSED"}
    rec.step("paused", httpx.Response(409, json=body), "POST", "/v2/x/run")
    assert rec.unlisted_literals() == set()
    assert rec.fixture("s")["steps"][0]["body"]["code"] == "ENDPOINT_PAUSED"


def test_interrupted_scenario_still_cleans_up(
    spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    def interrupted(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
        body = {"name": "conformance-x", "image": "i"}
        assert target.request("management", "POST", "/v2/templates", json=body).status_code == 201
        ctx.attempted.append(("template", "conformance-x"))
        ctx.untracked.append(("template", "conformance-x"))
        raise KeyboardInterrupt

    allowed_keys, literals = spec_allowlist(spec.document)
    result = run_scenario(
        EmulatorTarget(TestClient(create_api_app(config, state))),
        Scenario("x", "management", interrupted, "free"),
        handler_image="i",
        allowed_keys=allowed_keys,
        literals=literals,
        source="serverless-emulator",
    )
    assert result.interrupted
    assert result.cleanup_failures == []
    assert state.store.templates == {}


def test_run_scenario_passes_its_clock_to_recorder_and_context(
    spec: Spec, config: EmulatorConfig, state: EmulatorState
) -> None:
    now = [100.0]
    seen: list[float] = []

    def timed(target: Target, rec: Recorder, ctx: ScenarioContext) -> None:
        seen.append(ctx.clock())
        now[0] += 2.5
        rec.step("list", target.request("management", "GET", "/v2/templates"), "GET", "/x")

    allowed_keys, literals = spec_allowlist(spec.document)
    result = run_scenario(
        EmulatorTarget(TestClient(create_api_app(config, state))),
        Scenario("x", "management", timed, "free"),
        handler_image="i",
        allowed_keys=allowed_keys,
        literals=literals,
        source="serverless-emulator",
        clock=lambda: now[0],
    )
    assert seen == [100.0]
    assert result.fixture is not None
    assert result.fixture["steps"][0]["elapsedMs"] == 2500


def test_promote_accepts_only_scenario_names(tmp_path: Path) -> None:
    assert main(["--promote", "../../etc/passwd", "--raw-dir", str(tmp_path)]) == 2
    (tmp_path / "template_crud.json").write_text(
        json.dumps({"scenario": "management_errors", "source": "public Runpod API", "steps": []})
    )
    assert main(["--promote", "template_crud", "--raw-dir", str(tmp_path)]) == 2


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


def test_stream_retry_summary_counts_the_read_right_after_retry() -> None:
    # The live run: the first attempt streamed 0 and 1, the read right after /retry
    # waited for the new attempt's chunk 0, and the retry reads then saw chunk 1.
    summary = stream_retry_summary([0, 1], 200, True, [0], [1])
    assert summary["retryAttemptOrdinals"] == [0, 1]
    assert summary["retryReadStartedAtZero"] is True
    assert summary["immediateOrdinalOverlap"] == [0]
    assert stream_retry_summary([0, 1], 200, False, [], [])["retryAttemptOrdinals"] is None


def test_emulator_target_refuses_lb_scenarios(capsys: pytest.CaptureFixture) -> None:
    assert main(["--target", "emulator", "--scenario", "lb_crud"]) == 2
    assert (
        "load-balanced scenarios replay offline (tests/conformance/test_fixtures.py)"
        in capsys.readouterr().err
    )


def test_real_target_needs_lb_image(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    monkeypatch.setenv("RUNPOD_API_KEY", "conformance-test-key")
    monkeypatch.delenv("CONFORMANCE_LB_HANDLER_IMAGE", raising=False)
    assert main(["--target", "real", "--scenario", "lb_crud"]) == 2
    assert "needs CONFORMANCE_LB_HANDLER_IMAGE" in capsys.readouterr().err


def test_default_selection_excludes_lb() -> None:
    default = _select([], include_slow=True, include_gpu=True)
    assert isinstance(default, list)
    assert default
    assert all(s.surface != "lb" for s in default)
    assert _select(["lb_crud"], include_slow=False, include_gpu=False) == [LB_SCENARIOS["lb_crud"]]


def test_lb_slow_scenarios_need_include_slow() -> None:
    assert isinstance(_select(["lb_no_workers"], include_slow=False, include_gpu=False), str)
    assert _select(["lb_no_workers"], include_slow=True, include_gpu=False) == [
        LB_SCENARIOS["lb_no_workers"]
    ]

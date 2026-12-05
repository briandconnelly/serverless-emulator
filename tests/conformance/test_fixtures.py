"""The emulator against the committed live fixtures, offline (design, "Verification" 2
and 5).

Only management fixtures are replayed: the job API answers 501 until Plan 2, so `jobs.*`
registry rows are exempt until then. A scenario without a fixture (not yet recorded
live) is not replayed; `--promote` is the only writer of fixtures/.
"""

import copy
import json
from functools import cache
from pathlib import Path

import pytest

from conformance.compare import compare, replay
from conformance.run import FIXTURES_DIR
from conformance.scenarios import SCENARIOS
from serverless_emulator.registry import FEATURES, Status
from serverless_emulator.spec import Spec, load_spec


def _load(path: Path) -> dict:
    return json.loads(path.read_text())


MANAGEMENT_FIXTURES = {
    fixture["scenario"]: fixture
    for fixture in map(_load, sorted(FIXTURES_DIR.glob("*.json")))
    if SCENARIOS[fixture["scenario"]].surface == "management"
}

# Supported rows evidenced only by a live observation that no committed fixture holds.
# endpoint-name-reserved: design, "Probed rules" ("observed live, not fixtured"). The
# `endpoint_name_reserved` scenario records it on the next live run; remove the entry
# and fill the row's fixture_steps once that fixture is promoted.
LIVE_ONLY_UNFIXTURED = frozenset({"management.rule.endpoint-name-reserved"})


@cache
def _differences(name: str) -> tuple[str, ...]:
    """Replay scenario `name` on a fresh emulator and compare it with its fixture."""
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


def test_supported_features_have_fixture_steps() -> None:
    supported = [f for f in FEATURES if f.surface == "management" and f.status is Status.SUPPORTED]
    for feature in supported:
        if feature.id in LIVE_ONLY_UNFIXTURED:
            # Once fixtured, the row must cite its steps and leave the exemption list.
            assert feature.fixture_steps == (), f"{feature.id}: drop it from LIVE_ONLY_UNFIXTURED"
            continue
        assert feature.fixture_steps, f"{feature.id} has no fixture_steps"
        for ref in feature.fixture_steps:
            scenario, sep, label = ref.partition(":")
            assert sep and scenario in MANAGEMENT_FIXTURES, f"{feature.id}: no fixture for {ref!r}"
            labels = [step["label"] for step in MANAGEMENT_FIXTURES[scenario]["steps"]]
            assert label in labels, f"{feature.id}: {ref!r} is not a fixture step"
            assert _differences(scenario) == (), f"{feature.id}: {scenario} does not replay"
    assert LIVE_ONLY_UNFIXTURED <= {f.id for f in supported}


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

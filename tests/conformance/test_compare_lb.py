"""Contract comparison for load-balanced conformance fixtures."""

import copy

from conformance.compare import compare_lb


def _fixture() -> dict:
    return {
        "scenario": "lb_example",
        "observedOn": "2026-12-08",
        "source": "public Runpod API",
        "steps": [
            {
                "label": "request",
                "method": "GET",
                "path": "/echo",
                "status": 200,
                "contentType": "application/json",
                "body": {
                    "worker": 1,
                    "addedHeaderNames": ["x-forwarded-for"],
                    "_droppedKeys": 1,
                },
                "transport": "connect",
                "headerCounts": {"set-cookie": 0, "x-runpod-worker-id": 1},
                "cutShort": False,
                "elapsedMs": 10,
            }
        ],
        "observations": {},
    }


def test_compare_lb_reports_transport_and_header_counts() -> None:
    expected, actual = _fixture(), _fixture()
    actual["steps"][0]["transport"] = "timeout"
    actual["steps"][0]["headerCounts"]["x-runpod-worker-id"] = 0
    assert compare_lb(expected, actual) == [
        "step 'request': transport 'connect' != 'timeout'",
        "step 'request': headerCounts {'set-cookie': 0, 'x-runpod-worker-id': 1} != "
        "{'set-cookie': 0, 'x-runpod-worker-id': 0}",
    ]


def test_compare_lb_ignores_added_header_names_and_dropped_keys() -> None:
    expected, actual = _fixture(), _fixture()
    expected["steps"][0]["body"]["addedHeaderNames"] = ["cdn-loop", "x-forwarded-for"]
    actual["steps"][0]["body"]["addedHeaderNames"] = ["x-forwarded-proto"]
    actual["steps"][0]["body"]["_droppedKeys"] = 4
    assert compare_lb(expected, actual) == []


def test_compare_lb_reports_cut_short() -> None:
    expected, actual = _fixture(), _fixture()
    actual["steps"][0]["cutShort"] = True
    assert compare_lb(expected, actual) == ["step 'request': cutShort False != True"]


def test_compare_lb_does_not_mutate_inputs() -> None:
    expected, actual = _fixture(), _fixture()
    originals = copy.deepcopy((expected, actual))
    compare_lb(expected, actual)
    assert (expected, actual) == originals


def _endpoint_step(base: str) -> dict:
    return {
        "label": "create endpoint",
        "method": "POST",
        "path": "/v2/serverless",
        "status": 201,
        "contentType": "application/json",
        "body": {"requestUrls": {"base": base, "health": f"{base}/ping"}},
    }


def test_compare_lb_reads_the_emulator_lb_prefix_as_the_endpoint_host() -> None:
    expected = {**_fixture(), "steps": [_endpoint_step("<base>")]}
    actual = {**_fixture(), "steps": [_endpoint_step("<base>/_lb/v1/<id>")]}
    original = copy.deepcopy(actual)
    assert compare_lb(expected, actual) == []
    assert actual == original
    # Only the `requestUrls` prefix: any other base still differs.
    actual["steps"][0]["body"]["requestUrls"]["base"] = "<base>/v2/<id>"
    assert compare_lb(expected, actual) == [
        "step 'create endpoint': body.requestUrls.base: '<base>' != '<base>/v2/<id>'"
    ]


def test_compare_lb_reports_any_other_ingress_prefix() -> None:
    # Exact: a renamed (or masked) first segment is still a difference.
    expected = {**_fixture(), "steps": [_endpoint_step("<base>")]}
    actual = {**_fixture(), "steps": [_endpoint_step("<base>/<str>/v1/<id>")]}
    assert compare_lb(expected, actual) == [
        "step 'create endpoint': body.requestUrls.base: '<base>' != '<base>/<str>/v1/<id>'",
        "step 'create endpoint': body.requestUrls.health: '<base>/ping' != "
        "'<base>/<str>/v1/<id>/ping'",
    ]


def test_compare_lb_reports_boolean_observations() -> None:
    expected, actual = _fixture(), _fixture()
    expected["observations"] = {
        "sse streamed": {"streamed": True, "events": 3},
        "slow body": {"headersBeforeBody": True},
        "missing": {"seen": False},
    }
    actual["observations"] = {
        "sse streamed": {"streamed": False, "events": 9},
        "slow body": {"headersBeforeBody": True},
    }
    assert compare_lb(expected, actual) == [
        "observation 'sse streamed': streamed True != False",
        "observation 'missing': seen False != None",
    ]


def test_compare_lb_ignores_non_boolean_observations() -> None:
    expected, actual = _fixture(), _fixture()
    expected["observations"] = {"timing": {"requestMs": 200148, "status": None}}
    actual["observations"] = {"timing": {"requestMs": 2001, "status": 200}}
    assert compare_lb(expected, actual) == []


def test_compare_lb_reports_listed_numeric_facts() -> None:
    expected, actual = _fixture(), _fixture()
    expected["observations"] = {"affinity": {"workersSeen": 1, "workersDiscovered": 2}}
    actual["observations"] = {"affinity": {"workersSeen": 2, "workersDiscovered": 7}}
    assert compare_lb(expected, actual, numeric_facts=frozenset({"affinity:workersSeen"})) == [
        "observation 'affinity': workersSeen 1 != 2"
    ]
    # Exact, and a listed fact that is missing differs too.
    actual["observations"] = {"affinity": {"workersDiscovered": 2}}
    assert compare_lb(expected, actual, numeric_facts=frozenset({"affinity:workersSeen"})) == [
        "observation 'affinity': workersSeen 1 != None"
    ]

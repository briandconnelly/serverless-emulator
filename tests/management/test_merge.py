"""PATCH merge semantics: `merge_patch`, the merge tables and both PATCH pipelines."""

import json
from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient

from serverless_emulator.app import EmulatorState
from serverless_emulator.management.merge import (
    ENDPOINT_MERGE_TABLE,
    TEMPLATE_MERGE_TABLE,
    merge_patch,
)
from serverless_emulator.spec import Spec

ENDPOINT = "#/components/schemas/Endpoint"
TEMPLATE = "#/components/schemas/Template"
QUEUE_DELAY = {"type": "QUEUE_DELAY", "queueDelay": 4}
REQUEST_COUNT = {"type": "REQUEST_COUNT", "requestCount": 2}
GPU_BODY = {
    "name": "gpu-ep",
    "image": "example/worker:1",
    "type": "QUEUE",
    "gpu": {"pools": ["ADA_24", "ADA_48"], "excludedTypes": ["NVIDIA L40"], "count": 2},
    "scaling": QUEUE_DELAY,
}


def create_endpoint(client: TestClient, body: dict) -> dict:
    response = client.post("/v2/serverless", json=body)
    assert response.status_code == 201, response.text
    return response.json()


def patch_endpoint(client: TestClient, endpoint_id: str, body: dict, status: int = 200) -> dict:
    response = client.patch(f"/v2/serverless/{endpoint_id}", json=body)
    assert response.status_code == status, response.text
    return response.json()


def patch_template(client: TestClient, template_id: str, body: dict, status: int = 200) -> dict:
    response = client.patch(f"/v2/templates/{template_id}", json=body)
    assert response.status_code == status, response.text
    return response.json()


# --- merge_patch ---------------------------------------------------------------------


def test_merge_omitted_unchanged() -> None:
    current = {
        "name": "a",
        "workers": {"min": 1, "max": 5, "idleTimeout": 30},
        "gpu": {"pools": ["ADA_24"], "count": 2, "minCudaVersion": "12.4"},
    }
    merged = merge_patch(current, {"workers": {"max": 7}}, ENDPOINT_MERGE_TABLE)
    assert merged == {**current, "workers": {"min": 1, "max": 7, "idleTimeout": 30}}
    assert current["workers"]["max"] == 5  # input not mutated
    assert merge_patch(current, {}, ENDPOINT_MERGE_TABLE) == current


def test_patch_excluded_types_only_keeps_pools() -> None:
    # The schema's `dependentRequired` makes this a 422 over HTTP; merge_patch itself
    # merges a group sibling and keeps the anchor.
    current = {"gpu": {"pools": ["ADA_24"], "excludedTypes": ["NVIDIA L40"]}}
    merged = merge_patch(current, {"gpu": {"excludedTypes": ["NVIDIA L4"]}}, ENDPOINT_MERGE_TABLE)
    assert merged == {"gpu": {"pools": ["ADA_24"], "excludedTypes": ["NVIDIA L4"]}}


def _nested(path: str, value: object) -> dict:
    head, _, rest = path.partition(".")
    return {head: _nested(rest, value) if rest else value}


def _get(record: dict, path: str) -> object:
    node: object = record
    for part in path.split("."):
        assert isinstance(node, dict) and part in node, path
        node = node[part]
    return node


CLEAR_ROWS = [
    pytest.param(table, path, rule.removeprefix("clear-on:"), id=f"{name}:{path}")
    for name, table in (("endpoint", ENDPOINT_MERGE_TABLE), ("template", TEMPLATE_MERGE_TABLE))
    for path, rule in table.items()
    if rule.startswith("clear-on:")
]


@pytest.mark.parametrize(("table", "path", "sentinel"), CLEAR_ROWS)
def test_merge_clear_sentinels(table: dict, path: str, sentinel: str) -> None:
    value = json.loads(sentinel)
    # A non-sentinel stored value, of the field's type where it matters.
    stored = {type(None): 120, str: "set", list: [{"volumeId": "v1"}]}[type(value)]
    current = {**_nested(path, stored), "untouched": 1}
    merged = merge_patch(current, _nested(path, value), table)
    with pytest.raises(AssertionError):
        _get(merged, path)
    assert merged["untouched"] == 1


def test_both_cuda_clear_sentinels_in_table() -> None:
    assert ENDPOINT_MERGE_TABLE["gpu.allowedCudaVersions"] == "clear-on:[]"
    assert ENDPOINT_MERGE_TABLE["gpu.minCudaVersion"] == 'clear-on:""'
    assert TEMPLATE_MERGE_TABLE["allowedCudaVersions"] == "clear-on:[]"


def _schema_paths(spec: Spec, schema: dict, table: dict, prefix: str = "") -> Iterator[str]:
    """Property paths of `schema`, descending only where the table merges an object."""
    stack = [schema]
    properties: dict[str, dict] = {}
    while stack:
        node = stack.pop()
        if "$ref" in node:
            stack.append(spec._lookup(node["$ref"]))
        stack.extend(node.get("allOf", []))
        properties.update(node.get("properties", {}))
    for name, sub in properties.items():
        path = f"{prefix}{name}"
        yield path
        if table.get(path) == "merge-object":
            yield from _schema_paths(spec, sub, table, f"{path}.")


@pytest.mark.parametrize(
    ("ref", "table"),
    [
        ("#/components/schemas/UpdateEndpointRequest", ENDPOINT_MERGE_TABLE),
        ("#/components/schemas/UpdateTemplateRequest", TEMPLATE_MERGE_TABLE),
    ],
)
def test_merge_table_covers_update_schemas(spec: Spec, ref: str, table: dict) -> None:
    paths = set(_schema_paths(spec, spec._lookup(ref), table))
    assert paths == set(table)


# --- endpoint PATCH ------------------------------------------------------------------


def test_patch_omitted_gpu_siblings_kept(client: TestClient) -> None:
    created = create_endpoint(client, GPU_BODY)
    body = patch_endpoint(client, created["id"], {"gpu": {"minCudaVersion": "12.4"}})
    assert body["gpu"] == {
        "pools": ["ADA_24", "ADA_48"],
        "excludedTypes": ["NVIDIA L40"],
        "count": 2,
        "allowedCudaVersions": [],
        "minCudaVersion": "12.4",
    }
    body = patch_endpoint(client, created["id"], {"gpu": {"count": 1}})
    assert body["gpu"]["minCudaVersion"] == "12.4"
    assert body["gpu"]["excludedTypes"] == ["NVIDIA L40"]


def test_patch_pools_only_clears_excluded_types(client: TestClient, spec: Spec) -> None:
    created = create_endpoint(client, GPU_BODY)
    body = patch_endpoint(client, created["id"], {"gpu": {"pools": ["ADA_80_PRO"]}})
    assert spec.validate(ENDPOINT, body) == []
    assert body["gpu"]["pools"] == ["ADA_80_PRO"]
    assert "excludedTypes" not in body["gpu"]
    assert body["gpu"]["count"] == 2
    kept = patch_endpoint(
        client,
        created["id"],
        {"gpu": {"pools": ["ADA_24"], "excludedTypes": ["NVIDIA L4"]}},
    )
    assert kept["gpu"]["excludedTypes"] == ["NVIDIA L4"]


def test_patch_excluded_types_without_pools_422(client: TestClient) -> None:
    created = create_endpoint(client, GPU_BODY)
    patch_endpoint(client, created["id"], {"gpu": {"excludedTypes": ["NVIDIA L4"]}}, 422)


def test_patch_worker_counts_kept(client: TestClient) -> None:
    created = create_endpoint(client, {**GPU_BODY, "workers": {"min": 1, "max": 6}})
    body = patch_endpoint(client, created["id"], {"workers": {"idleTimeout": 60}})
    assert body["workers"] == {"min": 1, "max": 6, "idleTimeout": 60, "initTimeout": None}
    body = patch_endpoint(client, created["id"], {"workers": {"initTimeout": 600}})
    assert body["workers"]["initTimeout"] == 600
    body = patch_endpoint(client, created["id"], {"workers": {"initTimeout": None}})
    assert body["workers"] == {"min": 1, "max": 6, "idleTimeout": 60, "initTimeout": None}


def test_patch_scaler_switch_hides_defaulted_idle_timeout(client: TestClient, spec: Spec) -> None:
    created = create_endpoint(client, GPU_BODY)
    assert created["workers"]["idleTimeout"] == 10  # defaulted
    switched = patch_endpoint(client, created["id"], {"scaling": REQUEST_COUNT})
    assert spec.validate(ENDPOINT, switched) == []
    assert "idleTimeout" not in switched["workers"]
    # Switching back shows the stored value again (mapping table, assumed).
    back = patch_endpoint(client, created["id"], {"scaling": QUEUE_DELAY})
    assert back["workers"]["idleTimeout"] == 10
    # A REQUEST_COUNT create stores the (hidden) default; QUEUE_DELAY shows it.
    rc = create_endpoint(client, {**GPU_BODY, "scaling": REQUEST_COUNT})
    assert "idleTimeout" not in rc["workers"]
    assert (
        patch_endpoint(client, rc["id"], {"scaling": QUEUE_DELAY})["workers"]["idleTimeout"] == 10
    )


def test_patch_scaler_switch_with_idle_timeout_in_body_400(client: TestClient) -> None:
    created = create_endpoint(client, GPU_BODY)
    change = {"scaling": REQUEST_COUNT, "workers": {"idleTimeout": 30}}
    problem = patch_endpoint(client, created["id"], change, 400)
    assert problem["detail"] == (
        "workers.idleTimeout does not apply to a QUEUE endpoint scaling on REQUEST_COUNT."
    )
    got = client.get(f"/v2/serverless/{created['id']}").json()
    assert got["scaling"] == QUEUE_DELAY
    assert got["workers"]["idleTimeout"] == 10


def test_patch_scaler_switch_keeps_explicit_idle_timeout_hidden(
    client: TestClient, spec: Spec
) -> None:
    # EndpointWorkers.idleTimeout: "rejected on create/update and omitted from responses
    # for that combination" -- a stored value is kept but hidden, not rejected.
    created = create_endpoint(client, {**GPU_BODY, "workers": {"idleTimeout": 30}})
    switched = patch_endpoint(client, created["id"], {"scaling": REQUEST_COUNT})
    assert spec.validate(ENDPOINT, switched) == []
    assert "idleTimeout" not in switched["workers"]
    assert "idleTimeout" not in client.get(f"/v2/serverless/{created['id']}").json()["workers"]
    back = patch_endpoint(client, created["id"], {"scaling": QUEUE_DELAY})
    assert back["workers"]["idleTimeout"] == 30


def test_patch_mounts_lists_merge_and_detach(client: TestClient) -> None:
    created = create_endpoint(
        client, {**GPU_BODY, "mounts": {"network": [{"volumeId": "v1"}]}, "dataCenterIds": ["D1"]}
    )
    body = patch_endpoint(client, created["id"], {"mounts": {}})
    assert body["mounts"]["network"] == [{"volumeId": "v1"}]
    body = patch_endpoint(
        client, created["id"], {"mounts": {"network": [], "global": [{"volumeId": "g1"}]}}
    )
    assert body["mounts"] == {"network": [], "global": [{"volumeId": "g1"}], "external": []}
    assert body["networkVolumes"] == []
    assert body["dataCenterIds"] == ["D1"]
    body = patch_endpoint(client, created["id"], {"dataCenterIds": []})
    assert body["dataCenterIds"] == []


def test_patch_network_volumes_detach(client: TestClient) -> None:
    created = create_endpoint(client, {**GPU_BODY, "networkVolumes": ["v1"]})
    body = patch_endpoint(client, created["id"], {"networkVolumes": []})
    assert body["networkVolumes"] == []
    assert body["mounts"]["network"] == []


def test_patch_endpoint_command_clears(client: TestClient) -> None:
    created = create_endpoint(client, {**GPU_BODY, "entrypoint": ["/start.sh"], "cmd": ["--fast"]})
    body = patch_endpoint(client, created["id"], {"cmd": []})
    assert (body["args"], body["entrypoint"], body["cmd"]) == (
        '{"entrypoint":["/start.sh"]}',
        ["/start.sh"],
        [],
    )
    body = patch_endpoint(client, created["id"], {"args": ""})
    assert (body["args"], body["entrypoint"], body["cmd"]) == ("", [], [])


def test_patch_rename_renames_bound_template(client: TestClient, state: EmulatorState) -> None:
    created = create_endpoint(client, GPU_BODY)
    patch_endpoint(client, created["id"], {"name": "renamed"})
    bound_id = state.store.endpoints[created["id"]]["bound_template_id"]
    bound = client.get(f"/v2/templates/{bound_id}").json()
    assert bound["name"] == f"renamed (endpoint {created['id']})"


# --- template PATCH ------------------------------------------------------------------


def test_template_patch_merge(client: TestClient, spec: Spec) -> None:
    created = client.post(
        "/v2/templates",
        json={
            "name": "t",
            "image": "example/worker:1",
            "env": {"A": "1", "B": "2"},
            "mounts": {"persistent": {"size": 20, "path": "/workspace"}},
            "allowedCudaVersions": ["12.8"],
        },
    ).json()
    body = patch_template(client, created["id"], {"env": {"C": "3"}, "mounts": {}})
    assert spec.validate(TEMPLATE, body) == []
    assert body["env"] == {"C": "3"}  # replaced (PATCH semantics)
    assert body["mounts"] == {"persistent": {"size": 20, "path": "/workspace"}}
    assert body["allowedCudaVersions"] == ["12.8"]
    body = patch_template(
        client, created["id"], {"mounts": {"persistent": {"size": 30, "path": "/data"}}}
    )
    assert body["mounts"] == {"persistent": {"size": 30, "path": "/data"}}
    body = patch_template(client, created["id"], {"allowedCudaVersions": []})
    assert body["allowedCudaVersions"] == []
    assert body == {
        **created,
        "env": {"C": "3"},
        "mounts": body["mounts"],
        "allowedCudaVersions": [],
    }


def test_template_patch_command_clears(client: TestClient) -> None:
    created = client.post(
        "/v2/templates",
        json={
            "name": "t",
            "image": "example/worker:1",
            "entrypoint": ["/start.sh"],
            "cmd": ["--fast"],
        },
    ).json()
    body = patch_template(client, created["id"], {"cmd": []})
    assert (body["args"], body["entrypoint"], body["cmd"]) == (
        '{"entrypoint":["/start.sh"]}',
        ["/start.sh"],
        [],
    )
    body = patch_template(client, created["id"], {"entrypoint": []})
    assert (body["args"], body["entrypoint"], body["cmd"]) == ("", [], [])
    body = patch_template(client, created["id"], {"args": "python main.py"})
    assert body["cmd"] == ["python", "main.py"]
    body = patch_template(client, created["id"], {"args": ""})
    assert (body["args"], body["entrypoint"], body["cmd"]) == ("", [], [])

"""Spec prose rules (`management.rule.*`): one test per supported rule, plus warnings.

`endpoint-name-reserved` is tested with the endpoints API (tests/management/test_endpoints.py).
"""

import dataclasses

import pytest
from fastapi.testclient import TestClient

from serverless_emulator.app import EmulatorState, create_api_app
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.management.rules import RULES
from serverless_emulator.registry import FEATURES, Status, get_feature

PROBLEM = "application/problem+json"
QUEUE_DELAY = {"type": "QUEUE_DELAY", "queueDelay": 4}
REQUEST_COUNT = {"type": "REQUEST_COUNT", "requestCount": 2}
GPU_BODY = {
    "name": "gpu-ep",
    "image": "example/worker:1",
    "type": "QUEUE",
    "gpu": {"pools": ["ADA_24"]},
    "scaling": QUEUE_DELAY,
}
CPU_BODY = {
    "name": "cpu-ep",
    "image": "example/worker:1",
    "type": "QUEUE",
    "cpu": [{"id": "cpu3c", "vcpuCount": 4}],
    "scaling": QUEUE_DELAY,
}
TEMPLATE = {"name": "t", "image": "example/worker:1"}
CUDA_DETAIL = (
    "A non-empty gpu.allowedCudaVersions and gpu.minCudaVersion are mutually exclusive; "
    "on PATCH, clear the one the endpoint already carries in the same request."
)
WARNING = "X-Emulator-Warning"


def create(client: TestClient, body: dict) -> dict:
    response = client.post("/v2/serverless", json=body)
    assert response.status_code == 201, response.text
    return response.json()


def problem(response, status: int = 400) -> str:
    assert response.status_code == status, response.text
    assert response.headers["content-type"] == PROBLEM
    return response.json()["detail"]


def patch(client: TestClient, endpoint_id: str, body: dict):
    return client.patch(f"/v2/serverless/{endpoint_id}", json=body)


# --- registry ------------------------------------------------------------------------


def test_every_rule_has_registry_row() -> None:
    for rule in RULES:
        assert rule.feature_id.startswith("management.rule.")
        get_feature(rule.feature_id)
    rule_rows = {f.id for f in FEATURES if f.id.startswith("management.rule.")}
    # Every rule row is checked by RULES, except name reservation (needs the store).
    assert rule_rows - {r.feature_id for r in RULES} == {"management.rule.endpoint-name-reserved"}


# --- CUDA ----------------------------------------------------------------------------


def test_cuda_create_both_400(client: TestClient) -> None:
    body = {
        **GPU_BODY,
        "gpu": {"pools": ["ADA_24"], "allowedCudaVersions": ["12.8"], "minCudaVersion": "12.4"},
    }
    assert problem(client.post("/v2/serverless", json=body)) == CUDA_DETAIL
    # An explicit [] states no constraint and may accompany a floor.
    ok = {
        **GPU_BODY,
        "gpu": {"pools": ["ADA_24"], "allowedCudaVersions": [], "minCudaVersion": "12.4"},
    }
    assert create(client, ok)["gpu"]["minCudaVersion"] == "12.4"


def test_cuda_patch_without_clear_400(client: TestClient) -> None:
    allowed = create(
        client, {**GPU_BODY, "gpu": {"pools": ["ADA_24"], "allowedCudaVersions": ["12.8"]}}
    )
    assert problem(patch(client, allowed["id"], {"gpu": {"minCudaVersion": "12.4"}})) == (
        CUDA_DETAIL
    )
    floor = create(client, {**GPU_BODY, "gpu": {"pools": ["ADA_24"], "minCudaVersion": "12.4"}})
    assert problem(patch(client, floor["id"], {"gpu": {"allowedCudaVersions": ["12.8"]}})) == (
        CUDA_DETAIL
    )
    # Both sent in one PATCH.
    both = {"gpu": {"allowedCudaVersions": ["12.8"], "minCudaVersion": "12.6"}}
    assert problem(patch(client, create(client, GPU_BODY)["id"], both)) == CUDA_DETAIL


@pytest.mark.parametrize(
    ("initial", "change", "expected"),
    [
        (
            {"allowedCudaVersions": ["12.8"]},
            {"minCudaVersion": "12.4", "allowedCudaVersions": []},
            {"allowedCudaVersions": [], "minCudaVersion": "12.4"},
        ),
        (
            {"minCudaVersion": "12.4"},
            {"allowedCudaVersions": ["12.8"], "minCudaVersion": ""},
            {"allowedCudaVersions": ["12.8"], "minCudaVersion": None},
        ),
    ],
    ids=["clear-allowed", "clear-floor"],
)
def test_cuda_patch_with_clear_ok(
    client: TestClient, initial: dict, change: dict, expected: dict
) -> None:
    created = create(client, {**GPU_BODY, "gpu": {"pools": ["ADA_24"], **initial}})
    response = patch(client, created["id"], {"gpu": change})
    assert response.status_code == 200, response.text
    gpu = response.json()["gpu"]
    assert {key: gpu[key] for key in expected} == expected


# --- compute family ------------------------------------------------------------------


def test_rule_compute_exactly_one(client: TestClient) -> None:
    neither = {key: value for key, value in GPU_BODY.items() if key != "gpu"}
    detail = "Specify exactly one of gpu or cpu."
    assert problem(client.post("/v2/serverless", json=neither)) == detail
    both = {**GPU_BODY, "cpu": CPU_BODY["cpu"]}
    assert problem(client.post("/v2/serverless", json=both)) == detail


@pytest.mark.parametrize(
    ("create_body", "change"),
    [
        (CPU_BODY, {"gpu": {"count": 2}}),
        (CPU_BODY, {"gpu": {"pools": ["ADA_24"]}}),
        (GPU_BODY, {"cpu": [{"id": "cpu3c", "vcpuCount": 2}]}),
        (GPU_BODY, {"gpu": {"count": 2}, "cpu": [{"id": "cpu3c", "vcpuCount": 2}]}),
    ],
    ids=["count-on-cpu", "pools-on-cpu", "cpu-on-gpu", "both"],
)
def test_rule_compute_family_immutable(
    client: TestClient, state: EmulatorState, create_body: dict, change: dict
) -> None:
    created = create(client, create_body)
    before = client.get(f"/v2/serverless/{created['id']}").json()
    assert problem(patch(client, created["id"], change)) == (
        "Endpoint compute family cannot be changed: send gpu only to a GPU endpoint and cpu "
        "only to a CPU endpoint, never both."
    )
    assert client.get(f"/v2/serverless/{created['id']}").json() == before
    stored = state.store.endpoints[created["id"]]
    assert ("gpu" in stored) != ("cpu" in stored)


# --- workers -------------------------------------------------------------------------


def test_rule_idle_timeout_request_count(client: TestClient) -> None:
    detail = "workers.idleTimeout does not apply to a QUEUE endpoint scaling on REQUEST_COUNT."
    body = {**GPU_BODY, "scaling": REQUEST_COUNT}
    rejected = client.post("/v2/serverless", json={**body, "workers": {"idleTimeout": 10}})
    assert problem(rejected) == detail
    created = create(client, body)
    assert problem(patch(client, created["id"], {"workers": {"idleTimeout": 10}})) == detail
    switched = {"scaling": QUEUE_DELAY, "workers": {"idleTimeout": 20}}
    assert patch(client, created["id"], switched).json()["workers"]["idleTimeout"] == 20


def test_rule_lb_scaling_request_count(client: TestClient) -> None:
    body = {
        **CPU_BODY,
        "type": "LOAD_BALANCER",
        "scaling": REQUEST_COUNT,
    }
    created = create(client, body)
    detail = "LOAD_BALANCER endpoints must scale on REQUEST_COUNT."
    assert problem(patch(client, created["id"], {"scaling": QUEUE_DELAY})) == detail
    assert patch(client, created["id"], {"scaling": REQUEST_COUNT}).status_code == 200


# --- cpu -----------------------------------------------------------------------------


def test_rule_cpu_vcpu_power_of_two(client: TestClient) -> None:
    detail = "cpu[].vcpuCount must be a power of two."
    bad = {**CPU_BODY, "cpu": [{"id": "cpu3c", "vcpuCount": 6}]}
    assert problem(client.post("/v2/serverless", json=bad)) == detail
    created = create(client, CPU_BODY)
    assert problem(patch(client, created["id"], {"cpu": [{"id": "cpu3c", "vcpuCount": 3}]})) == (
        detail
    )
    assert (
        patch(client, created["id"], {"cpu": [{"id": "cpu3c", "vcpuCount": 8}]}).status_code == 200
    )


# --- mounts --------------------------------------------------------------------------


def test_rule_mounts_one_kind(client: TestClient) -> None:
    detail = (
        "An endpoint can carry only one kind of volume (network, global or external); to "
        "switch kinds, send [] for the current kind and the new list in the same request."
    )
    both = {**GPU_BODY, "mounts": {"network": [{"volumeId": "v1"}], "global": [{"volumeId": "g"}]}}
    assert problem(client.post("/v2/serverless", json=both)) == detail
    created = create(client, {**GPU_BODY, "mounts": {"network": [{"volumeId": "v1"}]}})
    assert problem(patch(client, created["id"], {"mounts": {"external": [{"volumeId": "x"}]}})) == (
        detail
    )
    assert problem(patch(client, created["id"], {"mounts": {"global": [{"volumeId": "g"}]}})) == (
        detail
    )
    switch = {"mounts": {"network": [], "global": [{"volumeId": "g"}]}}
    assert patch(client, created["id"], switch).status_code == 200


def test_rule_network_volumes_agree(client: TestClient) -> None:
    detail = (
        "mounts.network and the deprecated networkVolumes must agree exactly when sent together."
    )
    disagree = {**GPU_BODY, "networkVolumes": ["v1"], "mounts": {"network": [{"volumeId": "v2"}]}}
    assert problem(client.post("/v2/serverless", json=disagree)) == detail
    agree = {**GPU_BODY, "networkVolumes": ["v1"], "mounts": {"network": [{"volumeId": "v1"}]}}
    created = create(client, agree)
    assert created["networkVolumes"] == ["v1"]
    change = {"networkVolumes": [], "mounts": {"network": [{"volumeId": "v1"}]}}
    assert problem(patch(client, created["id"], change)) == detail


# --- command (templates and endpoints) -----------------------------------------------


@pytest.mark.parametrize("resource", ["templates", "serverless"])
def test_rule_args_command_agree(client: TestClient, resource: str) -> None:
    base = TEMPLATE if resource == "templates" else GPU_BODY
    url = f"/v2/{resource}"
    detail = "args and entrypoint/cmd must describe the same command when sent together."
    conflict = {**base, "args": "python main.py", "cmd": ["python", "other.py"]}
    assert problem(client.post(url, json=conflict)) == detail
    entry = {**base, "args": '{"cmd":["serve"]}', "entrypoint": ["/start.sh"]}
    assert problem(client.post(url, json=entry)) == detail
    # A read-modify-write client sends back what it received.
    created = client.post(url, json={**base, "args": "python main.py"}).json()
    echo = {key: created[key] for key in ("args", "entrypoint", "cmd") if key in created}
    assert client.patch(f"{url}/{created['id']}", json=echo).status_code == 200
    stale = {"args": "python new.py", "cmd": created["cmd"]}
    assert problem(client.patch(f"{url}/{created['id']}", json=stale)) == detail


@pytest.mark.parametrize("resource", ["templates", "serverless"])
@pytest.mark.parametrize(
    "args", ['{"foo":1}', '{"cmd":"serve"}', '{"entrypoint":[1]}'], ids=["key", "str", "int"]
)
def test_args_of_any_shape_accepted(client: TestClient, resource: str, args: str) -> None:
    # Fixture management_rules: `{"foo": 1}` is accepted live (no args-shape rule) and
    # shows neither entrypoint nor cmd.
    base = TEMPLATE if resource == "templates" else GPU_BODY
    response = client.post(f"/v2/{resource}", json={**base, "args": args})
    assert response.status_code == 201, response.text
    assert response.json()["args"] == args
    assert not {"entrypoint", "cmd"} & response.json().keys()
    # Unsplittable shell string: whitespace split (inferred, not probed).
    body = {**base, "name": "unsplittable", "args": "echo 'x"}
    unsplittable = client.post(f"/v2/{resource}", json=body)
    assert unsplittable.status_code == 201, unsplittable.text
    assert unsplittable.json()["cmd"] == ["echo", "'x"]


# --- template deletion ---------------------------------------------------------------


def test_delete_referenced_source_template(client: TestClient) -> None:
    # Fixture template_delete_bound: a source template is copied, not bound, so deleting it
    # while the endpoint exists succeeds.
    source = client.post("/v2/templates", json={**TEMPLATE, "serverless": True}).json()
    create(client, {**GPU_BODY, "templateId": source["id"]})
    assert client.delete(f"/v2/templates/{source['id']}").status_code == 204


# --- unchecked rules -----------------------------------------------------------------


def _warning(response) -> str:
    assert response.status_code in (200, 201), response.text
    return response.headers.get(WARNING, "")


@pytest.mark.parametrize("strict", [True, False])
def test_unsupported_rule_warns(config: EmulatorConfig, state: EmulatorState, strict: bool) -> None:
    client = TestClient(
        create_api_app(dataclasses.replace(config, strict=strict), state),
        headers={"Authorization": "Bearer test"},
    )
    ecr = "123456789012.dkr.ecr.us-east-1.amazonaws.com/worker:1"
    ecr_text = get_feature("management.rule.ecr-delegation").description
    created = client.post("/v2/serverless", json={**GPU_BODY, "image": ecr})
    assert ecr_text in _warning(created)
    plain = client.post("/v2/serverless", json=GPU_BODY)
    assert ecr_text not in _warning(plain)
    # A PATCH that changes neither image nor registry is not checked.
    endpoint_id = created.json()["id"]
    assert ecr_text not in _warning(
        client.patch(f"/v2/serverless/{endpoint_id}", json={"name": "n"})
    )
    with_registry = client.patch(f"/v2/serverless/{endpoint_id}", json={"registry": "cred-1"})
    assert ecr_text not in _warning(with_registry)

    excluded = {**GPU_BODY, "gpu": {"pools": ["ADA_24"], "excludedTypes": ["NVIDIA L4"]}}
    text = get_feature("management.rule.gpu-excluded-types-catalog").description
    assert text in _warning(client.post("/v2/serverless", json=excluded))

    flash = get_feature("management.rule.flashboot-tier-limit").description
    assert flash in _warning(
        client.post("/v2/serverless", json={**GPU_BODY, "flashboot": "FLASHBOOT"})
    )
    assert flash not in _warning(client.post("/v2/serverless", json=GPU_BODY))

    per_dc = get_feature("management.rule.network-volume-per-data-center").description
    two = {**GPU_BODY, "networkVolumes": ["v1", "v2"]}
    assert per_dc in _warning(client.post("/v2/serverless", json=two))

    flavor = get_feature("management.rule.cpu-vcpu-flavor").description
    assert flavor in _warning(client.post("/v2/serverless", json=CPU_BODY))


def test_unsupported_rule_triggered_by_omitted_field_warns(client: TestClient) -> None:
    # `disk` omitted: the CPU disk bound still applies to the default disk.
    text = get_feature("management.rule.cpu-disk-limit").description
    response = client.post("/v2/serverless", json=CPU_BODY)
    assert "disk" not in CPU_BODY
    assert text in _warning(response)
    assert text not in _warning(client.post("/v2/serverless", json=GPU_BODY))
    endpoint_id = response.json()["id"]
    assert text not in _warning(patch(client, endpoint_id, {"name": "n"}))
    assert text in _warning(patch(client, endpoint_id, {"disk": 40}))


def test_unchecked_rules_are_not_supported() -> None:
    for rule in RULES:
        status = get_feature(rule.feature_id).status
        assert (status is Status.SUPPORTED) == (rule.trigger is None), rule.feature_id

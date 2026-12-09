import dataclasses

import pytest
from fastapi.testclient import TestClient

from serverless_emulator.app import EmulatorState, create_api_app
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.spec import Spec

ENDPOINT = "#/components/schemas/Endpoint"
LIST = "#/components/schemas/ListEndpointsResponse"
PROBLEM = "application/problem+json"

QUEUE_SCALING = {"type": "QUEUE_DELAY", "queueDelay": 4}
GPU_BODY = {
    "name": "gpu-ep",
    "image": "example/worker:1",
    "type": "QUEUE",
    "gpu": {"pools": ["ADA_24"]},
    "scaling": QUEUE_SCALING,
}
CPU_BODY = {
    "name": "cpu-ep",
    "image": "example/worker:1",
    "type": "QUEUE",
    "cpu": [{"id": "cpu3c", "vcpuCount": 4}, {"id": "cpu3g", "vcpuCount": 2}],
    "scaling": QUEUE_SCALING,
}
LB_BODY = {
    "name": "lb-ep",
    "image": "example/worker:1",
    "type": "LOAD_BALANCER",
    "cpu": [{"id": "cpu3c", "vcpuCount": 2}],
    "scaling": {"type": "REQUEST_COUNT", "requestCount": 2},
}
SERVERLESS_TEMPLATE = {
    "name": "source",
    "image": "example/from-template:1",
    "args": "python handler.py",
    "disk": 30,
    "ports": ["8000/http"],
    "env": {"A": "template", "B": "template"},
    "registry": "cred-1",
    "allowedCudaVersions": ["12.8"],
    "serverless": True,
}


def create(client: TestClient, body: dict) -> dict:
    response = client.post("/v2/serverless", json=body)
    assert response.status_code == 201, response.text
    return response.json()


def create_template(client: TestClient, body: dict) -> str:
    response = client.post("/v2/templates", json=body)
    assert response.status_code == 201, response.text
    return response.json()["id"]


def make_client(config: EmulatorConfig, state: EmulatorState, **headers: str) -> TestClient:
    return TestClient(
        create_api_app(config, state), headers={"Authorization": "Bearer test", **headers}
    )


def assert_problem(response, status: int) -> dict:
    assert response.status_code == status, response.text
    assert response.headers["content-type"] == PROBLEM
    return response.json()


def test_create_queue_endpoint_cpu(client: TestClient, spec: Spec) -> None:
    created = create(client, CPU_BODY)
    assert spec.validate(ENDPOINT, created) == []
    assert created["type"] == "QUEUE"
    # docs.runpod.io CPU types table: cpu3c 2 GB per vCPU, cpu3g 4 GB per vCPU.
    assert created["cpu"] == [
        {"id": "cpu3c", "vcpuCount": 4, "memory": 8},
        {"id": "cpu3g", "vcpuCount": 2, "memory": 8},
    ]
    assert "gpu" not in created
    assert created["workers"] == {"min": 0, "max": 3, "idleTimeout": 10, "initTimeout": None}
    # Probed defaults (fixture endpoint_crud_queue): timeout 0, disk 10; unset ports, env,
    # registry, entrypoint and cmd omitted; tags, userId and version present.
    assert created["timeout"] == 0
    assert created["flashboot"] == "OFF"
    assert created["dataCenterIds"] == []
    assert created["networkVolumes"] == []
    assert (created["args"], created["disk"]) == ("", 10)
    assert not {"ports", "env", "registry", "entrypoint", "cmd"} & created.keys()
    assert (created["tags"], created["version"]) == ([], 1)
    assert isinstance(created["userId"], str)


def test_create_queue_endpoint_gpu(client: TestClient, spec: Spec) -> None:
    created = create(client, GPU_BODY)
    assert spec.validate(ENDPOINT, created) == []
    assert created["type"] == "QUEUE"
    assert created["gpu"] == {
        "pools": ["ADA_24"],
        "count": 1,
        "allowedCudaVersions": [],
        "minCudaVersion": None,
    }
    assert "cpu" not in created
    assert set(created["requestUrls"]) == {
        "run",
        "runSync",
        "status",
        "stream",
        "cancel",
        "retry",
        "purgeQueue",
        "health",
    }


def test_unlisted_cpu_flavor_warns(client: TestClient, spec: Spec) -> None:
    response = client.post(
        "/v2/serverless", json={**CPU_BODY, "cpu": [{"id": "cpu5g", "vcpuCount": 8}]}
    )
    assert response.status_code == 201
    assert response.json()["cpu"] == [{"id": "cpu5g", "vcpuCount": 8, "memory": 32}]
    assert "cpu5g" in response.headers["X-Emulator-Warning"]


@pytest.mark.parametrize(
    ("flavor", "escaped"),
    [
        ("cpu😀", "cpu\\U0001f600"),
        ("cpu中", "cpu\\u4e2d"),
        ("cpu\r\nX-Evil: 1", "cpu\\r\\nX-Evil: 1"),
    ],
)
def test_cpu_flavor_escaped_in_warning(client: TestClient, flavor: str, escaped: str) -> None:
    # A client value echoed into X-Emulator-Warning must not 500 (non-latin-1) or split
    # the header (CR/LF): it is escaped to printable ASCII.
    response = client.post(
        "/v2/serverless", json={**CPU_BODY, "cpu": [{"id": flavor, "vcpuCount": 8}]}
    )
    assert response.status_code == 201, response.text
    warning = response.headers["X-Emulator-Warning"]
    assert escaped in warning
    assert all(" " <= c <= "~" for c in warning)
    assert "X-Evil" not in response.headers


def test_mounts_always_present(client: TestClient, spec: Spec) -> None:
    created = create(client, GPU_BODY)
    assert created["mounts"] == {"network": [], "global": [], "external": []}
    with_global = create(client, {**GPU_BODY, "mounts": {"global": [{"volumeId": "g1"}]}})
    assert with_global["mounts"] == {"network": [], "global": [{"volumeId": "g1"}], "external": []}
    legacy = create(client, {**GPU_BODY, "networkVolumes": ["v1"]})
    assert legacy["mounts"]["network"] == [{"volumeId": "v1"}]
    assert legacy["networkVolumes"] == ["v1"]
    assert spec.validate(ENDPOINT, legacy) == []
    got = client.get(f"/v2/serverless/{with_global['id']}").json()
    assert got["mounts"] == with_global["mounts"]


def test_request_urls_use_host_header(config: EmulatorConfig, state: EmulatorState) -> None:
    client = make_client(config, state, Host="127.0.0.1:49153")
    created = create(client, GPU_BODY)
    base = f"http://127.0.0.1:49153/v2/{created['id']}"
    assert created["requestUrls"] == {
        "run": f"{base}/run",
        "runSync": f"{base}/runsync",
        "status": f"{base}/status/{{job_id}}",
        "stream": f"{base}/stream/{{job_id}}",
        "cancel": f"{base}/cancel/{{job_id}}",
        "retry": f"{base}/retry/{{job_id}}",
        "purgeQueue": f"{base}/purge-queue",
        "health": f"{base}/health",
    }


def test_request_urls_use_public_url_when_set(config: EmulatorConfig, state: EmulatorState) -> None:
    public = dataclasses.replace(config, public_url="https://emulator.example:9000/")
    client = make_client(public, state, Host="127.0.0.1:49153")
    created = create(client, GPU_BODY)
    assert created["requestUrls"]["run"] == f"https://emulator.example:9000/v2/{created['id']}/run"


def test_request_url_reaches_emulator(client: TestClient) -> None:
    created = create(client, GPU_BODY)
    health = client.get(created["requestUrls"]["health"])
    assert health.status_code == 200, health.text
    assert set(health.json()) == {"jobs", "workers"}
    run = client.post(created["requestUrls"]["run"], json={"input": {}})
    assert run.status_code == 200, run.text
    assert run.json() == {"id": run.json()["id"], "status": "IN_QUEUE"}


def test_management_405_preserved(client: TestClient) -> None:
    created = create(client, GPU_BODY)
    assert_problem(client.put(f"/v2/serverless/{created['id']}", json={}), 405)


def test_create_lb_endpoint(client: TestClient) -> None:
    response = client.post("/v2/serverless", json=LB_BODY)
    assert response.status_code == 201, response.text
    assert set(response.json()["requestUrls"]) == {"base", "health"}
    assert response.json()["timeout"] == 0 and "idleTimeout" in response.json()["workers"]
    assert "load-balanced" not in response.headers.get("X-Emulator-Warning", "")


def test_lb_endpoint_shows_its_ports_when_none_were_sent(client: TestClient) -> None:
    # Live shows one `ports` entry per distinct `PORT`/`PORT_HEALTH` on an LB endpoint
    # created without ports (`lb_crud: create endpoint`, `lb_bad_gateway: create endpoint`);
    # the values were masked, so `<port>/http` is assumed.
    created = create(client, {**LB_BODY, "env": {"PORT": "8000", "PORT_HEALTH": "8000"}})
    assert created["ports"] == ["8000/http"]
    assert client.get(f"/v2/serverless/{created['id']}").json()["ports"] == ["8000/http"]
    split = create(client, {**LB_BODY, "name": "lb-split", "env": {"PORT_HEALTH": "8001"}})
    assert split["ports"] == ["80/http", "8001/http"]
    assert create(client, {**LB_BODY, "name": "lb-default-port"})["ports"] == ["80/http"]
    explicit = create(client, {**LB_BODY, "name": "lb-ports", "ports": ["9000/http"]})
    assert explicit["ports"] == ["9000/http"]
    assert "ports" not in create(client, CPU_BODY)


def test_lb_create_warns_like_queue_create(client: TestClient) -> None:
    unknown_cpu = [{"id": "cpu-unlisted", "vcpuCount": 2}]
    lb = client.post("/v2/serverless", json={**LB_BODY, "cpu": unknown_cpu})
    queue = client.post(
        "/v2/serverless",
        json={
            **LB_BODY,
            "name": "q-ep",
            "type": "QUEUE",
            "cpu": unknown_cpu,
            "scaling": QUEUE_SCALING,
        },
    )
    assert lb.status_code == queue.status_code == 201
    # The catalog warnings are the same; the vCPU and disk rule warnings are QUEUE-only.
    for warning in ("validating GPU, CPU flavor and data center ids", "cpu-unlisted"):
        assert warning in lb.headers["X-Emulator-Warning"]
        assert warning in queue.headers["X-Emulator-Warning"]


def test_lb_create_with_queue_delay_is_422(client: TestClient) -> None:
    response = client.post("/v2/serverless", json={**LB_BODY, "scaling": QUEUE_SCALING})
    assert_problem(response, 422)


def test_lb_patch_to_queue_delay_is_400(client: TestClient) -> None:
    created = create(client, LB_BODY)
    response = client.patch(f"/v2/serverless/{created['id']}", json={"scaling": QUEUE_SCALING})
    assert_problem(response, 400)


def test_patch_env_moves_health_url(client: TestClient) -> None:
    created = create(client, LB_BODY)
    base = created["requestUrls"]["base"]
    assert created["requestUrls"]["health"] == f"{base}/ping"
    response = client.patch(
        f"/v2/serverless/{created['id']}", json={"env": {"HEALTH_CHECK_PATH": "healthz"}}
    )
    assert response.status_code == 200, response.text
    assert response.json()["requestUrls"]["health"] == f"{base}/healthz"


def test_missing_template_404(client: TestClient) -> None:
    body = {key: value for key, value in GPU_BODY.items() if key != "image"}
    problem = assert_problem(
        client.post("/v2/serverless", json={**body, "templateId": "nope0000"}), 404
    )
    assert problem["detail"] == "template not found"


def test_non_serverless_template_422(client: TestClient) -> None:
    template_id = create_template(client, {**SERVERLESS_TEMPLATE, "serverless": False})
    assert_problem(client.post("/v2/serverless", json={**GPU_BODY, "templateId": template_id}), 422)


def test_template_fills_container_settings(client: TestClient, spec: Spec) -> None:
    template_id = create_template(client, SERVERLESS_TEMPLATE)
    body = {key: value for key, value in GPU_BODY.items() if key != "image"}
    created = create(client, {**body, "templateId": template_id, "disk": 40})
    assert spec.validate(ENDPOINT, created) == []
    assert created["image"] == "example/from-template:1"
    assert created["args"] == "python handler.py"
    assert created["cmd"] == ["python", "handler.py"]
    assert created["disk"] == 40
    assert created["ports"] == ["8000/http"]
    assert created["registry"] == "cred-1"
    assert "templateId" not in created
    # Snapshot: later template edits do not affect the endpoint.
    client.patch(f"/v2/templates/{template_id}", json={"image": "example/changed:2"})
    assert (
        client.get(f"/v2/serverless/{created['id']}").json()["image"] == "example/from-template:1"
    )


def test_template_env_merged_per_key(client: TestClient) -> None:
    template_id = create_template(client, SERVERLESS_TEMPLATE)
    created = create(
        client, {**GPU_BODY, "templateId": template_id, "env": {"B": "body", "C": "body"}}
    )
    assert created["env"] == {"A": "template", "B": "body", "C": "body"}
    assert created["image"] == GPU_BODY["image"]


def test_template_cuda_seeding(client: TestClient) -> None:
    template_id = create_template(client, SERVERLESS_TEMPLATE)
    gpu = create(client, {**GPU_BODY, "templateId": template_id})
    assert gpu["gpu"]["allowedCudaVersions"] == ["12.8"]
    cpu = create(client, {**CPU_BODY, "templateId": template_id})
    assert "gpu" not in cpu
    floor = create(
        client,
        {
            **GPU_BODY,
            "templateId": template_id,
            "gpu": {"pools": ["ADA_24"], "minCudaVersion": "12.4"},
        },
    )
    assert floor["gpu"]["allowedCudaVersions"] == []
    assert floor["gpu"]["minCudaVersion"] == "12.4"
    explicit = create(
        client,
        {
            **GPU_BODY,
            "templateId": template_id,
            "gpu": {"pools": ["ADA_24"], "allowedCudaVersions": ["12.6"]},
        },
    )
    assert explicit["gpu"]["allowedCudaVersions"] == ["12.6"]


def test_patch_with_template(client: TestClient) -> None:
    template_id = create_template(client, SERVERLESS_TEMPLATE)
    created = create(client, {**GPU_BODY, "env": {"X": "endpoint"}})
    response = client.patch(
        f"/v2/serverless/{created['id']}", json={"templateId": template_id, "env": {"B": "body"}}
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["image"] == "example/from-template:1"
    assert body["env"] == {"A": "template", "B": "body"}
    assert body["gpu"]["allowedCudaVersions"] == []


def test_unlisted_gpu_id_warns(client: TestClient) -> None:
    response = client.post("/v2/serverless", json={**GPU_BODY, "gpu": {"pools": ["NOT_A_POOL"]}})
    assert response.status_code == 201
    assert "GPU" in response.headers["X-Emulator-Warning"]


def test_list_filters_501(client: TestClient) -> None:
    problem = assert_problem(client.get("/v2/serverless", params={"filters": '{"tags":[]}'}), 501)
    assert problem["code"] == "emulator_unsupported"


def test_list_and_get(client: TestClient, spec: Spec) -> None:
    ids = [create(client, {**GPU_BODY, "name": f"ep{i}"})["id"] for i in range(3)]
    seen: list[str] = []
    cursor = None
    while True:
        params: dict[str, str | int] = {"limit": 2}
        if cursor:
            params["cursor"] = cursor
        body = client.get("/v2/serverless", params=params).json()
        assert spec.validate(LIST, body) == []
        seen += [e["id"] for e in body["endpoints"]]
        if not body["pagination"]["hasNextPage"]:
            break
        cursor = body["pagination"]["nextCursor"]
    assert seen == list(reversed(ids))
    got = client.get(f"/v2/serverless/{ids[0]}")
    assert got.status_code == 200
    assert spec.validate(ENDPOINT, got.json()) == []
    assert got.json()["name"] == "ep0"


def test_patch_merges_workers(client: TestClient, spec: Spec) -> None:
    created = create(client, GPU_BODY)
    response = client.patch(
        f"/v2/serverless/{created['id']}", json={"workers": {"initTimeout": 1800}, "name": "new"}
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert spec.validate(ENDPOINT, body) == []
    assert body["workers"] == {"min": 0, "max": 3, "idleTimeout": 10, "initTimeout": 1800}
    assert body["name"] == "new"
    assert client.get(f"/v2/serverless/{created['id']}").json() == body


@pytest.mark.parametrize("raw", ["[]", '"x"', "null", ""])
def test_non_object_body_422(client: TestClient, raw: str) -> None:
    created = create(client, GPU_BODY)
    for method, url in (("POST", "/v2/serverless"), ("PATCH", f"/v2/serverless/{created['id']}")):
        response = client.request(
            method, url, content=raw, headers={"content-type": "application/json"}
        )
        assert_problem(response, 422)


def test_delete_then_404(client: TestClient) -> None:
    created = create(client, GPU_BODY)
    url = f"/v2/serverless/{created['id']}"
    deleted = client.delete(url)
    assert deleted.status_code == 204
    assert deleted.content == b""
    assert "content-type" not in deleted.headers
    for method, kwargs in (("GET", {}), ("PATCH", {"json": {"name": "x"}}), ("DELETE", {})):
        problem = assert_problem(client.request(method, url, **kwargs), 404)
        assert problem["detail"] == "endpoint not found"
    assert client.get("/v2/serverless").json()["endpoints"] == []


def test_no_bound_template_is_listed(client: TestClient) -> None:
    # Fixture template_delete_bound: creating endpoints adds no template to the list.
    create(client, GPU_BODY)
    assert client.get("/v2/templates").json()["templates"] == []


def test_delete_keeps_source_template(client: TestClient) -> None:
    template_id = create_template(client, SERVERLESS_TEMPLATE)
    created = create(client, {**GPU_BODY, "templateId": template_id})
    assert client.delete(f"/v2/serverless/{created['id']}").status_code == 204
    assert client.get(f"/v2/templates/{template_id}").status_code == 200


def test_template_disk_zero_does_not_fill(client: TestClient) -> None:
    # Fixture endpoint_crud_queue: a template with the default disk 0 gives disk 10.
    template_id = create_template(client, {"name": "t", "image": "i", "serverless": True})
    body = {key: value for key, value in GPU_BODY.items() if key != "image"}
    assert create(client, {**body, "templateId": template_id})["disk"] == 10


def test_deleted_endpoint_name_is_reserved(client: TestClient) -> None:
    # The name stays reserved after delete (fixture `endpoint_name_reserved`; the detail
    # text was observed live, masked in the fixture).
    detail = (
        "endpoint template names must be unique. check that you do not already have an "
        "endpoint with a similar template."
    )
    created = create(client, GPU_BODY)
    assert client.delete(f"/v2/serverless/{created['id']}").status_code == 204
    assert assert_problem(client.post("/v2/serverless", json=GPU_BODY), 400)["detail"] == detail
    other = create(client, {**GPU_BODY, "name": "other"})
    url = f"/v2/serverless/{other['id']}"
    renamed = client.patch(url, json={"name": GPU_BODY["name"]})
    assert assert_problem(renamed, 400)["detail"] == detail
    assert client.patch(url, json={"name": "other", "disk": 20}).status_code == 200


def test_name_reserved_checked_after_template_and_spec_rules(client: TestClient) -> None:
    # Design, "Order on create" / "Order on PATCH": template resolution and the spec's
    # prose rules come before `endpoint-name-reserved`, on create and PATCH alike.
    created = create(client, GPU_BODY)
    assert client.delete(f"/v2/serverless/{created['id']}").status_code == 204
    reserved = GPU_BODY["name"]
    other = create(client, {**GPU_BODY, "name": "other"})
    url = f"/v2/serverless/{other['id']}"

    missing_template = {"templateId": "missing"}
    assert_problem(client.post("/v2/serverless", json={**GPU_BODY, **missing_template}), 404)
    assert_problem(client.patch(url, json={"name": reserved, **missing_template}), 404)

    rule_violation = {
        "scaling": {"type": "REQUEST_COUNT", "requestCount": 2},
        "workers": {"idleTimeout": 10},
    }
    on_create = assert_problem(
        client.post("/v2/serverless", json={**GPU_BODY, **rule_violation}), 400
    )
    on_patch = assert_problem(client.patch(url, json={"name": reserved, **rule_violation}), 400)
    assert "endpoint template names" not in on_create["detail"]
    assert on_patch["detail"] == on_create["detail"]


def test_conditional_default_not_applied(client: TestClient, spec: Spec) -> None:
    # EndpointWorkers.idleTimeout: not applicable to queue-based endpoints scaling on
    # requestCount — rejected on create/update and omitted from responses.
    body = {**GPU_BODY, "scaling": {"type": "REQUEST_COUNT", "requestCount": 2}}
    created = create(client, body)
    assert spec.validate(ENDPOINT, created) == []
    assert "idleTimeout" not in created["workers"]
    rejected = client.post("/v2/serverless", json={**body, "workers": {"idleTimeout": 10}})
    assert_problem(rejected, 400)
    patched = client.patch(f"/v2/serverless/{created['id']}", json={"workers": {"idleTimeout": 10}})
    assert_problem(patched, 400)
    # Switching an existing endpoint to REQUEST_COUNT hides its stored idleTimeout.
    queue = create(client, GPU_BODY)
    switched = client.patch(f"/v2/serverless/{queue['id']}", json={"scaling": body["scaling"]})
    assert switched.status_code == 200
    assert "idleTimeout" not in switched.json()["workers"]

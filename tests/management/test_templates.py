import json

import pytest
from fastapi.testclient import TestClient

from serverless_emulator.management.templates import TOLERATED_ERRORS
from serverless_emulator.spec import Spec

TEMPLATE = "#/components/schemas/Template"
LIST = "#/components/schemas/ListTemplatesResponse"
PROBLEM = "application/problem+json"

MINIMAL = {"name": "t", "image": "example/worker:1"}
MAXIMAL = {
    "name": "full",
    "image": "example/worker:2",
    "args": "--model example --max-len 8",
    "disk": 20,
    "env": {"MODE": "test"},
    "ports": ["8888/http", "22/tcp"],
    "registry": "cred-1",
    "allowedCudaVersions": ["12.8", "12.6"],
    "category": "CPU",
    "mounts": {"persistent": {"size": 20, "path": "/workspace"}},
    "public": True,
    "serverless": True,
    "startJupyter": False,
    "startSsh": False,
}


def create(client: TestClient, body: dict) -> dict:
    response = client.post("/v2/templates", json=body)
    assert response.status_code == 201, response.text
    return response.json()


def assert_valid(spec: Spec, ref: str, instance: object) -> None:
    # The live default disk 0 breaks the spec's own minimum (Probed rules).
    assert set(spec.validate(ref, instance)) <= TOLERATED_ERRORS


def test_minimal_template_roundtrip(client: TestClient, spec: Spec) -> None:
    created = create(client, MINIMAL)
    assert_valid(spec, TEMPLATE, created)
    assert created["name"] == "t"
    assert created["image"] == "example/worker:1"
    # Probed values for omitted fields (fixture template_crud).
    assert created["args"] == ""
    assert not {"entrypoint", "cmd"} & created.keys()
    assert created["disk"] == 0
    assert created["ports"] == []
    assert created["env"] == {}
    assert created["registry"] is None
    assert created["allowedCudaVersions"] == []
    got = client.get(f"/v2/templates/{created['id']}")
    assert got.status_code == 200
    assert got.json() == created


def test_maximal_template_roundtrip(client: TestClient, spec: Spec) -> None:
    created = create(client, MAXIMAL)
    assert_valid(spec, TEMPLATE, created)
    for key, value in MAXIMAL.items():
        assert created[key] == value, key
    assert client.get(f"/v2/templates/{created['id']}").json() == created


@pytest.mark.parametrize(
    ("command", "args", "entrypoint", "cmd"),
    [
        (
            {"args": "python -u 'main file.py'"},
            "python -u 'main file.py'",
            [],
            ["python", "-u", "main file.py"],
        ),
        (
            {"args": '{"entrypoint":["/bin/bash","-c"],"cmd":["python -u main.py"]}'},
            '{"entrypoint":["/bin/bash","-c"],"cmd":["python -u main.py"]}',
            ["/bin/bash", "-c"],
            ["python -u main.py"],
        ),
        ({"args": ""}, "", [], []),
        # Encoded as a JSON object, not compact (fixture template_crud); Python's default
        # separators are inferred.
        (
            {"entrypoint": ["/bin/bash", "-c"], "cmd": ["python -u main.py"]},
            '{"entrypoint": ["/bin/bash", "-c"], "cmd": ["python -u main.py"]}',
            ["/bin/bash", "-c"],
            ["python -u main.py"],
        ),
        (
            {"cmd": ["serve", "--port", "80"]},
            '{"cmd": ["serve", "--port", "80"]}',
            [],
            ["serve", "--port", "80"],
        ),
        ({"entrypoint": ["/start.sh"]}, '{"entrypoint": ["/start.sh"]}', ["/start.sh"], []),
    ],
)
def test_command_roundtrip(
    client: TestClient,
    spec: Spec,
    command: dict,
    args: str,
    entrypoint: list[str],
    cmd: list[str],
) -> None:
    created = create(client, {**MINIMAL, **command})
    assert_valid(spec, TEMPLATE, created)
    # An empty half is omitted (fixture template_crud).
    shown = (created["args"], created.get("entrypoint", []), created.get("cmd", []))
    assert shown == (args, entrypoint, cmd)
    assert [] not in (created.get("entrypoint"), created.get("cmd"))
    if args.startswith("{"):
        assert json.loads(created["args"]) == json.loads(args)
    assert client.get(f"/v2/templates/{created['id']}").json() == created


def test_patch_cmd_reencodes_args(client: TestClient) -> None:
    created = create(client, {**MINIMAL, "entrypoint": ["/start.sh"]})
    response = client.patch(f"/v2/templates/{created['id']}", json={"cmd": ["--fast"]})
    assert response.status_code == 200
    body = response.json()
    assert (body["entrypoint"], body["cmd"]) == (["/start.sh"], ["--fast"])
    assert body["args"] == '{"entrypoint": ["/start.sh"], "cmd": ["--fast"]}'


def test_nested_defaults_filled(client: TestClient) -> None:
    # Spec defaults live in the second allOf member of CreateTemplateRequest; `category`
    # carries its default beside an allOf $ref. `mounts` comes from the mapping table.
    created = create(client, MINIMAL)
    assert created["category"] == "NVIDIA"
    assert created["public"] is False
    assert created["serverless"] is False
    assert created["startJupyter"] is True
    assert created["startSsh"] is True
    assert created["mounts"] == {}


def test_create_unknown_field_422(client: TestClient) -> None:
    response = client.post("/v2/templates", json={**MINIMAL, "bogus": 1})
    assert response.status_code == 422
    assert response.headers["content-type"] == PROBLEM
    body = response.json()
    assert body["errors"]
    assert any("bogus" in e for e in body["errors"])


def test_create_missing_required_422(client: TestClient) -> None:
    response = client.post("/v2/templates", json={"name": "t"})
    assert response.status_code == 422
    assert response.json()["errors"]


@pytest.mark.parametrize("raw", ["[]", '"x"', "null", ""])
def test_non_object_body_422(client: TestClient, raw: str) -> None:
    created = create(client, MINIMAL)
    for method, url in (("POST", "/v2/templates"), ("PATCH", f"/v2/templates/{created['id']}")):
        response = client.request(
            method, url, content=raw, headers={"content-type": "application/json"}
        )
        assert response.status_code == 422, (method, raw)
        # Fixture management_errors: one error for malformed JSON, three for `[]`.
        if raw in ("", "[]"):
            assert len(response.json()["errors"]) == (1 if raw == "" else 3), (method, raw)
        assert response.headers["content-type"] == PROBLEM


def test_list_paginates(client: TestClient, spec: Spec) -> None:
    ids = [create(client, {**MINIMAL, "name": f"t{i}", "disk": 20})["id"] for i in range(5)]
    seen: list[str] = []
    cursor = None
    pages = 0
    while True:
        params: dict[str, str | int] = {"limit": 2}
        if cursor:
            params["cursor"] = cursor
        response = client.get("/v2/templates", params=params)
        assert response.status_code == 200
        body = response.json()
        assert_valid(spec, LIST, body)
        assert len(body["templates"]) <= 2
        seen += [t["id"] for t in body["templates"]]
        pages += 1
        if not body["pagination"]["hasNextPage"]:
            assert body["pagination"]["nextCursor"] is None
            break
        cursor = body["pagination"]["nextCursor"]
    assert pages == 3
    assert seen == list(reversed(ids))


def test_list_default_limit_and_bad_cursor(client: TestClient, spec: Spec) -> None:
    create(client, {**MINIMAL, "disk": 20})
    body = client.get("/v2/templates").json()
    assert_valid(spec, LIST, body)
    assert len(body["templates"]) == 1
    assert body["pagination"] == {"nextCursor": None, "hasNextPage": False}
    bad = client.get("/v2/templates", params={"cursor": "garbage"})
    assert bad.status_code == 422
    assert bad.headers["content-type"] == PROBLEM
    assert client.get("/v2/templates", params={"limit": 0}).status_code == 422


def test_patch_changes_field(client: TestClient, spec: Spec) -> None:
    created = create(client, MINIMAL)
    response = client.patch(f"/v2/templates/{created['id']}", json={"name": "renamed", "disk": 30})
    assert response.status_code == 200
    body = response.json()
    assert_valid(spec, TEMPLATE, body)
    assert body == {**created, "name": "renamed", "disk": 30}
    assert client.get(f"/v2/templates/{created['id']}").json() == body


def test_patch_unknown_field_422(client: TestClient) -> None:
    created = create(client, MINIMAL)
    response = client.patch(f"/v2/templates/{created['id']}", json={"bogus": 1})
    assert response.status_code == 422
    assert response.json()["errors"]


def test_delete_then_404(client: TestClient) -> None:
    created = create(client, MINIMAL)
    url = f"/v2/templates/{created['id']}"
    response = client.delete(url)
    assert response.status_code == 204
    assert response.content == b""
    assert "content-type" not in response.headers
    for method, kwargs in (("GET", {}), ("PATCH", {"json": {"name": "x"}}), ("DELETE", {})):
        response = client.request(method, url, **kwargs)
        assert response.status_code == 404, method
        assert response.headers["content-type"] == PROBLEM
        assert response.json() == {
            "title": "Not Found",
            "status": 404,
            "detail": "template not found",
        }
    assert client.get("/v2/templates").json()["templates"] == []


def test_requires_auth(client: TestClient) -> None:
    created = create(client, MINIMAL)
    url = f"/v2/templates/{created['id']}"
    for method, path, kwargs in (
        ("POST", "/v2/templates", {"json": MINIMAL}),
        ("GET", "/v2/templates", {}),
        ("GET", url, {}),
        ("PATCH", url, {"json": {"name": "x"}}),
        ("DELETE", url, {}),
    ):
        response = client.request(method, path, headers={"Authorization": ""}, **kwargs)
        assert response.status_code == 401, (method, path)
        assert response.headers["content-type"] == PROBLEM

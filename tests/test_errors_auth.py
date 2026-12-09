from typing import Annotated

import pytest
from fastapi import APIRouter, Depends, FastAPI
from fastapi.testclient import TestClient

from serverless_emulator.app import EmulatorState, create_api_app, create_control_app
from serverless_emulator.auth import job_key_ok, require_bearer, require_job_auth
from serverless_emulator.bodies import json_object_body
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.errors import ProblemError

PROBLEM = "application/problem+json"


def _api(config: EmulatorConfig, state: EmulatorState) -> FastAPI:
    app = create_api_app(config, state)
    # Auth is per router; test routes get the management (bearer-only) dependency.
    router = APIRouter(dependencies=[Depends(require_bearer(config))])
    _test_routes(router)
    app.include_router(router)
    return app


def _test_routes(app: APIRouter) -> None:
    @app.get("/t")
    async def get_t() -> dict[str, bool]:
        return {"ok": True}

    @app.post("/t")
    async def post_t(body: Annotated[dict, Depends(json_object_body)]) -> dict:
        return body

    @app.get("/t/int/{n}")
    async def get_int(n: int) -> dict[str, int]:
        return {"n": n}

    @app.get("/boom")
    async def boom() -> None:
        raise RuntimeError("secret internal detail")

    @app.get("/problem")
    async def problem() -> None:
        raise ProblemError(409, "Conflict", "clash", errors=["a"], code="X")

    @app.get("/problem-bare")
    async def problem_bare() -> None:
        raise ProblemError(400, "Bad Request", "bad")


def _assert_problem(response, status: int, title: str) -> dict:
    assert response.status_code == status
    assert response.headers["content-type"].startswith(PROBLEM)
    body = response.json()
    assert body["title"] == title
    assert body["status"] == status
    assert "detail" in body
    return body


def test_no_auth_401(config: EmulatorConfig, state: EmulatorState) -> None:
    client = TestClient(_api(config, state))
    body = _assert_problem(client.get("/t"), 401, "Unauthorized")
    assert body["detail"] == "Missing or malformed bearer token."


@pytest.mark.parametrize(
    "header", ["Bearer ", "Bearer", "Basic abc", "Bearer  tok", "Bearer a b", "abc"]
)
def test_bearer_empty_401(config: EmulatorConfig, state: EmulatorState, header: str) -> None:
    client = TestClient(_api(config, state))
    _assert_problem(client.get("/t", headers={"Authorization": header}), 401, "Unauthorized")


def test_any_token_ok_without_api_key(config: EmulatorConfig, state: EmulatorState) -> None:
    client = TestClient(_api(config, state))
    assert client.get("/t", headers={"Authorization": "Bearer anything"}).status_code == 200


def test_scheme_case_insensitive(config: EmulatorConfig, state: EmulatorState) -> None:
    client = TestClient(_api(config, state))
    assert client.get("/t", headers={"Authorization": "bearer tok"}).status_code == 200


def test_api_key_mismatch_401(state: EmulatorState) -> None:
    client = TestClient(_api(EmulatorConfig(api_key="right"), state))
    _assert_problem(
        client.get("/t", headers={"Authorization": "Bearer wrong"}), 401, "Unauthorized"
    )


def test_api_key_match_ok(state: EmulatorState) -> None:
    client = TestClient(_api(EmulatorConfig(api_key="right"), state))
    assert client.get("/t", headers={"Authorization": "Bearer right"}).status_code == 200


def test_unknown_route_is_404_even_without_auth(api_client: TestClient) -> None:
    _assert_problem(api_client.get("/nope"), 404, "Not Found")


AUTH = {"Authorization": "Bearer tok"}


@pytest.mark.parametrize("raw", [b"[]", b'"x"', b"null", b"", b"{"])
def test_non_object_body_422(config: EmulatorConfig, state: EmulatorState, raw: bytes) -> None:
    # Observed live for malformed JSON and `[]` (fixture management_errors); the other
    # non-object bodies are inferred to match.
    client = TestClient(_api(config, state))
    response = client.post("/t", content=raw, headers=AUTH)
    body = _assert_problem(response, 422, "Unprocessable Entity")
    malformed = raw in (b"", b"{")
    assert body["detail"] == (
        "Request body is not valid JSON." if malformed else "Request body must be a JSON object."
    )
    assert len(body["errors"]) == 1


def test_object_body_ok(config: EmulatorConfig, state: EmulatorState) -> None:
    client = TestClient(_api(config, state))
    assert client.post("/t", json={"a": 1}, headers=AUTH).json() == {"a": 1}


def test_405_problem_json(config: EmulatorConfig, state: EmulatorState) -> None:
    client = TestClient(_api(config, state))
    _assert_problem(client.delete("/t", headers=AUTH), 405, "Method Not Allowed")


def test_validation_error_422(config: EmulatorConfig, state: EmulatorState) -> None:
    client = TestClient(_api(config, state))
    body = _assert_problem(client.get("/t/int/abc", headers=AUTH), 422, "Unprocessable Entity")
    assert isinstance(body["errors"], list)
    assert all(isinstance(e, str) for e in body["errors"])


def test_problem_error_renders_all_fields(config: EmulatorConfig, state: EmulatorState) -> None:
    client = TestClient(_api(config, state))
    body = _assert_problem(client.get("/problem", headers=AUTH), 409, "Conflict")
    assert body == {
        "title": "Conflict",
        "status": 409,
        "detail": "clash",
        "errors": ["a"],
        "code": "X",
    }


def test_problem_error_omits_none_fields(config: EmulatorConfig, state: EmulatorState) -> None:
    client = TestClient(_api(config, state))
    body = _assert_problem(client.get("/problem-bare", headers=AUTH), 400, "Bad Request")
    assert "errors" not in body
    assert "code" not in body


def test_unexpected_exception_500_no_leak(config: EmulatorConfig, state: EmulatorState) -> None:
    client = TestClient(_api(config, state), raise_server_exceptions=False)
    response = client.get("/boom", headers=AUTH)
    body = _assert_problem(response, 500, "Internal Server Error")
    assert "secret" not in response.text
    assert "RuntimeError" not in response.text
    assert body["detail"]


def test_nonstandard_http_status_has_fallback_title(
    config: EmulatorConfig, state: EmulatorState
) -> None:
    from starlette.exceptions import HTTPException

    app = _api(config, state)

    @app.get("/weird")
    async def weird() -> None:
        raise HTTPException(status_code=499, detail="odd")

    body = _assert_problem(TestClient(app).get("/weird", headers=AUTH), 499, "Error")
    assert body["detail"] == "odd"


def test_control_token_enforced(state: EmulatorState) -> None:
    client = TestClient(create_control_app(EmulatorConfig(control_token="s3"), state))
    _assert_problem(client.get("/_emulator/v1/health"), 401, "Unauthorized")
    _assert_problem(
        client.get("/_emulator/v1/health", headers={"X-Emulator-Control-Token": "bad"}),
        401,
        "Unauthorized",
    )
    ok = client.get("/_emulator/v1/health", headers={"X-Emulator-Control-Token": "s3"})
    assert ok.status_code == 200


def test_control_open_without_token(control_client: TestClient) -> None:
    assert control_client.get("/_emulator/v1/health").status_code == 200


def test_control_app_does_not_require_bearer(state: EmulatorState) -> None:
    client = TestClient(create_control_app(EmulatorConfig(control_token="s3"), state))
    # Correct control token, no Authorization header.
    ok = client.get("/_emulator/v1/health", headers={"X-Emulator-Control-Token": "s3"})
    assert ok.status_code == 200


@pytest.mark.parametrize(
    "raw",
    [b'{"a": NaN}', b'{"a": Infinity}', b'{"a": -Infinity}', b'{"a": 1e400}', b'{"a": [1e999]}'],
)
def test_non_finite_json_is_422(api_client: TestClient, raw: bytes) -> None:
    response = api_client.post("/v2/templates", content=raw, headers=AUTH)
    body = _assert_problem(response, 422, "Unprocessable Entity")
    assert body["detail"] == "Request body is not valid JSON."
    assert len(body["errors"]) == 1


def _job_auth_app(config: EmulatorConfig, state: EmulatorState) -> FastAPI:
    app = create_api_app(config, state)
    router = APIRouter(dependencies=[Depends(require_job_auth(config))])

    @router.get("/j")
    async def get_j() -> dict[str, bool]:
        return {"ok": True}

    app.include_router(router)
    return app


@pytest.mark.parametrize(
    ("api_key", "header", "status"),
    [
        (None, "Bearer anything", 200),
        (None, "anything", 200),
        (None, "bearer tok", 200),
        (None, None, 401),
        (None, "", 401),
        (None, "Bearer ", 401),
        (None, "Basic abc", 401),
        (None, "a b", 401),
        (None, " tok", 401),
        ("right", "Bearer right", 200),
        ("right", "right", 200),
        ("right", "wrong", 401),
        ("right", "Bearer wrong", 401),
    ],
)
def test_job_auth_forms(
    state: EmulatorState, api_key: str | None, header: str | None, status: int
) -> None:
    client = TestClient(_job_auth_app(EmulatorConfig(api_key=api_key), state))
    headers = {} if header is None else {"Authorization": header}
    response = client.get("/j", headers=headers)
    if status == 401:
        _assert_problem(response, 401, "Unauthorized")
    else:
        assert response.status_code == 200


def test_job_key_ok_matches_job_auth_forms() -> None:
    config = EmulatorConfig(api_key="right")
    assert job_key_ok("right", config)
    assert job_key_ok("Bearer right", config)
    assert job_key_ok("bearer right", config)
    for value in ("", "wrong", "Bearer wrong", "Basic right", "Bearer  right", "right now"):
        assert not job_key_ok(value, config)
    assert job_key_ok("anything", EmulatorConfig())


def test_deeply_nested_json_body_422(config: EmulatorConfig, state: EmulatorState) -> None:
    client = TestClient(_api(config, state))
    response = client.post("/t", content="[" * 100000, headers=AUTH)
    _assert_problem(response, 422, "Unprocessable Entity")

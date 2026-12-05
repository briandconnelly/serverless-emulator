from fastapi.testclient import TestClient


def test_control_health(control_client: TestClient) -> None:
    response = control_client.get("/_emulator/v1/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_api_unknown_route_is_problem_json(api_client: TestClient) -> None:
    response = api_client.get("/nope")
    assert response.status_code == 404
    assert response.headers["content-type"].startswith("application/problem+json")
    body = response.json()
    assert body["title"] == "Not Found"
    assert body["status"] == 404

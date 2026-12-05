"""Where scenarios send requests: real Runpod or an emulator."""

from typing import Literal, Protocol

import httpx

type Api = Literal["management", "jobs"]

# In a header value, replaced by the target's API key, so a scenario can send the key in
# another form (e.g. bare, without `Bearer`) without ever holding it.
API_KEY = "<api-key>"
# A header given this value is not sent (e.g. `{"Authorization": OMIT}` for no auth).
OMIT = ""

MANAGEMENT_BASE = "https://api.runpod.io"
JOBS_BASE = "https://api.runpod.ai"
# `/runsync` may hold the connection for its whole `wait` (default 90 s).
TIMEOUT_S = 150.0


class Target(Protocol):
    name: str

    def request(
        self,
        api: Api,
        method: str,
        path: str,
        *,
        json: object | None = None,
        headers: dict[str, str] | None = None,
        raw_body: bytes | None = None,
    ) -> httpx.Response: ...


def _headers(api_key: str, headers: dict[str, str] | None, raw_body: bytes | None) -> dict:
    merged = {"Authorization": f"Bearer {API_KEY}"}
    if raw_body is not None:
        merged["Content-Type"] = "application/json"
    merged.update(headers or {})
    return {
        name: value.replace(API_KEY, api_key) for name, value in merged.items() if value != OMIT
    }


class RealTarget:
    """The public Runpod APIs. Never constructed by tests."""

    name = "real"

    def __init__(self, api_key: str) -> None:
        self._api_key = api_key
        self._clients = {
            "management": httpx.Client(base_url=MANAGEMENT_BASE, timeout=TIMEOUT_S),
            "jobs": httpx.Client(base_url=JOBS_BASE, timeout=TIMEOUT_S),
        }

    def __repr__(self) -> str:
        return "RealTarget()"  # never show the key

    def request(
        self,
        api: Api,
        method: str,
        path: str,
        *,
        json: object | None = None,
        headers: dict[str, str] | None = None,
        raw_body: bytes | None = None,
    ) -> httpx.Response:
        return self._clients[api].request(
            method,
            path,
            json=json,
            content=raw_body,
            headers=_headers(self._api_key, headers, raw_body),
        )


class EmulatorTarget:
    """An emulator: both APIs on the client's one base URL."""

    name = "emulator"

    def __init__(self, client: httpx.Client, api_key: str = "conformance") -> None:
        # Starlette's TestClient is an httpx.Client.
        self._client = client
        self._api_key = api_key

    def request(
        self,
        api: Api,
        method: str,
        path: str,
        *,
        json: object | None = None,
        headers: dict[str, str] | None = None,
        raw_body: bytes | None = None,
    ) -> httpx.Response:
        return self._client.request(
            method,
            path,
            json=json,
            content=raw_body,
            headers=_headers(self._api_key, headers, raw_body),
        )

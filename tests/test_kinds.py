import pytest
from fastapi import Request

from serverless_emulator.config import EmulatorConfig
from serverless_emulator.kinds import KINDS, base_url_for, lb_health_path


def make_request(
    headers: list[tuple[bytes, bytes]], server: tuple[str, int | None] | None = ("127.0.0.1", 8000)
) -> Request:
    return Request(
        {
            "type": "http",
            "scheme": "http",
            "server": server,
            "path": "/v2/serverless",
            "query_string": b"",
            "headers": headers,
        }
    )


def test_lb_request_urls_follow_health_check_path() -> None:
    record = {"id": "e1", "type": "LOAD_BALANCER", "env": {"HEALTH_CHECK_PATH": "healthz"}}
    assert KINDS["LOAD_BALANCER"].request_urls("http://h:8000", record) == {
        "base": "http://h:8000/_lb/v1/e1",
        "health": "http://h:8000/_lb/v1/e1/healthz",  # a missing leading "/" is added
    }
    assert lb_health_path({"env": {}}) == "/ping"


def test_base_url_uses_host_header() -> None:
    request = make_request([(b"host", b"127.0.0.1:49153")])
    assert base_url_for(request, EmulatorConfig()) == "http://127.0.0.1:49153"


@pytest.mark.parametrize("headers", [[], [(b"host", b"")]], ids=["missing", "empty"])
def test_base_url_without_host_falls_back_to_server(headers: list) -> None:
    assert base_url_for(make_request(headers), EmulatorConfig()) == "http://127.0.0.1:8000"


@pytest.mark.parametrize(
    ("server", "expected"),
    [
        (("::1", 8000), "http://[::1]:8000"),
        # A unix socket path is not a URL host.
        (("/tmp/emulator.sock", None), "http://localhost"),
        (None, "http://localhost"),
    ],
    ids=["ipv6", "unix-socket", "no-server"],
)
def test_base_url_server_fallback_forms(server: tuple | None, expected: str) -> None:
    assert base_url_for(make_request([], server), EmulatorConfig()) == expected

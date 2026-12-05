import pytest
from fastapi import Request

from serverless_emulator.config import EmulatorConfig
from serverless_emulator.kinds import base_url_for


def make_request(headers: list[tuple[bytes, bytes]]) -> Request:
    return Request(
        {
            "type": "http",
            "scheme": "http",
            "server": ("127.0.0.1", 8000),
            "path": "/v2/serverless",
            "query_string": b"",
            "headers": headers,
        }
    )


def test_base_url_uses_host_header() -> None:
    request = make_request([(b"host", b"127.0.0.1:49153")])
    assert base_url_for(request, EmulatorConfig()) == "http://127.0.0.1:49153"


@pytest.mark.parametrize("headers", [[], [(b"host", b"")]], ids=["missing", "empty"])
def test_base_url_without_host_falls_back_to_server(headers: list) -> None:
    assert base_url_for(make_request(headers), EmulatorConfig()) == "http://127.0.0.1:8000"

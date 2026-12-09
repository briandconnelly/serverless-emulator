"""Recording load-balanced (LB) observations: names and counts, never header values."""

import json

import httpx
import pytest

from conformance.normalize import RedactionError, redact_check, spec_allowlist
from conformance.scenarios import Recorder
from conformance.targets import Capture, TransportFailure, WsCapture
from serverless_emulator.spec import Spec

WORKER_ID = "abcdef123456"


@pytest.fixture(scope="module")
def allowlist(spec: Spec) -> tuple[frozenset[str], dict[str, frozenset[str]]]:
    return spec_allowlist(spec.document)


def _recorder(allowlist: tuple[frozenset[str], dict[str, frozenset[str]]]) -> Recorder:
    ticks = iter(float(i) for i in range(1000))
    return Recorder(*allowlist, clock=lambda: next(ticks))


def _response(headers: list[tuple[str, str]], body: object = None) -> httpx.Response:
    content = json.dumps(body).encode() if body is not None else b""
    return httpx.Response(
        200, headers=[("content-type", "application/json"), *headers], content=content
    )


def test_lb_step_keeps_header_names_not_values(allowlist) -> None:
    rec = _recorder(allowlist)
    response = _response(
        [
            ("X-Runpod-Worker-Id", WORKER_ID),
            ("Authorization", "Bearer k"),
            ("Set-Cookie", "a=1"),
            ("Set-Cookie", "b=2"),
        ],
        {"ok": True},
    )
    rec.lb_step("echo", response, "GET", "/echo")
    step = rec.fixture("lb")["steps"][0]
    assert "x-runpod-worker-id" in step["headerNames"]
    assert step["headerNames"] == sorted(set(step["headerNames"]))
    assert step["headerCounts"] == {"set-cookie": 2, "x-runpod-worker-id": 1}
    text = json.dumps(step)
    assert WORKER_ID not in text
    assert "Bearer k" not in text


def test_lb_step_masks_odd_header_names(allowlist) -> None:
    rec = _recorder(allowlist)
    rec.lb_step("odd", _response([("X_Weird.Name", "v"), ("x-" + "a" * 33, "v")]), "GET", "/echo")
    names = rec.fixture("lb")["steps"][0]["headerNames"]
    assert "<str>" in names
    assert not any("." in name or "_" in name for name in names)
    assert not any("a" * 32 in name for name in names)


def test_lb_step_records_transport_failure(allowlist) -> None:
    rec = _recorder(allowlist)
    assert rec.lb_step("dns", TransportFailure("dns"), "GET", "/ping") == {}
    step = rec.fixture("lb")["steps"][0]
    assert step["transport"] == "dns"
    assert step["status"] is None
    assert step["body"] is None


def test_lb_step_documented_error_literal_survives(allowlist) -> None:
    rec = _recorder(allowlist)
    rec.lb_step("known", _response([], {"error": "no workers available"}), "GET", "/echo")
    rec.lb_step("other", _response([], {"error": "something else"}), "GET", "/echo")
    steps = rec.fixture("lb")["steps"]
    assert steps[0]["body"] == {"error": "no workers available"}
    assert steps[1]["body"] == {"error": "<str>"}


def test_lb_step_facts_replace_body_and_keep_values(allowlist) -> None:
    rec = _recorder(allowlist)
    raw = rec.lb_step(
        "echo",
        _response([], {"bodySha256": "f" * 64, "worker": "1a2b3c4d"}),
        "POST",
        "/echo",
        facts={"bodyShaMatches": True, "worker": 1, "authScheme": "bearer"},
    )
    assert raw["bodySha256"] == "f" * 64  # the raw body stays in memory for the scenario
    body = rec.fixture("lb")["steps"][0]["body"]
    assert body == {"bodyShaMatches": True, "worker": 1, "authScheme": "bearer"}


def test_lb_path_keeps_handler_routes(allowlist) -> None:
    rec = _recorder(allowlist)
    rec.lb_step("status", _response([]), "GET", "/status/418")
    rec.lb_step("escaped", _response([]), "GET", "/echo/a%2Fb?x=1&x=2")
    paths = [step["path"] for step in rec.fixture("lb")["steps"]]
    assert paths == ["/status/418", "/echo/<str>?x=1&x=2"]


def test_lb_stream_step(allowlist) -> None:
    rec = _recorder(allowlist)
    capture = Capture(
        status=200,
        content_type="text/event-stream",
        headers_ms=5,
        lines=[(10, 'data: {"i": 0}'), (11, ""), (2010, "data: [DONE]"), (2011, "")],
        cut_short=False,
        elapsed_ms=2012,
    )
    rec.lb_stream_step("sse", capture, "GET", "/sse?n=1&interval=2")
    rec.lb_stream_step("gone", TransportFailure("timeout"), "GET", "/sse")
    sse, gone = rec.fixture("lb")["steps"]
    assert sse["timings"]["lineMs"] == [10, 11, 2010, 2011]
    assert sse["body"][0]["data"] == {"i": 0}
    assert gone["transport"] == "timeout"


def test_ws_step_shape(allowlist) -> None:
    rec = _recorder(allowlist)
    capture = WsCapture(
        accepted=True,
        handshake_status=101,
        subprotocol="conformance.v1",
        received=[(12, "text", 5), (13, "binary", 3)],
        close_code=4001,
        closed_by="server",
        elapsed_ms=20,
    )
    rec.ws_step("ws echo", capture, "/ws?close=4001")
    step = rec.fixture("lb")["steps"][0]
    assert step["status"] == 101
    assert step["body"] == {
        "accepted": True,
        "handshakeStatus": 101,
        "subprotocolSelected": True,
        "received": [["text", 5], ["binary", 3]],
        "closeCode": 4001,
        "closedBy": "server",
    }
    assert step["timings"] == {"messageMs": [12, 13], "requestMs": 20}


def test_lb_fixture_passes_redact_check(allowlist) -> None:
    rec = _recorder(allowlist)
    rec.lb_step(
        "echo",
        _response([("X-Runpod-Worker-Id", WORKER_ID)], {"bodySha256": "f" * 64}),
        "POST",
        "/echo",
        facts={"bodyShaMatches": "f" * 64},  # a scenario that forgot to reduce
    )
    rec.lb_step("dns", TransportFailure("dns"), "GET", "/ping")
    rec.ws_step(
        "ws",
        WsCapture(
            accepted=False,
            handshake_status=403,
            subprotocol=None,
            received=[],
            close_code=None,
            closed_by="none",
            elapsed_ms=3,
        ),
        "/ws?refuse=1",
    )
    rec.ws_step(
        "ws dns",
        WsCapture(
            accepted=False,
            handshake_status=None,
            subprotocol=None,
            received=[],
            close_code=None,
            closed_by="none",
            elapsed_ms=1,
            transport="dns",
        ),
        "/ws",
    )
    fixture = rec.fixture("lb")
    assert fixture["steps"][0]["body"] == {"bodyShaMatches": "<str>"}
    assert fixture["steps"][-1]["transport"] == "dns"
    assert "transport" not in fixture["steps"][-2]
    redact_check(fixture)
    with pytest.raises(RedactionError):
        redact_check({"steps": [{"body": {"bodySha256": "f" * 64}}]})


def test_added_header_names_survive_when_plain(allowlist) -> None:
    rec = _recorder(allowlist)
    rec.lb_step(
        "echo",
        _response([], {}),
        "GET",
        "/echo",
        facts={"addedHeaderNames": ["x-forwarded-for", "X_Odd.Name"]},
    )
    body = rec.fixture("lb")["steps"][0]["body"]
    assert body == {"addedHeaderNames": ["x-forwarded-for", "<str>"]}

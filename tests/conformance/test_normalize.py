from datetime import timedelta

import httpx
import pytest

from conformance.normalize import (
    RedactionError,
    normalize,
    normalize_path,
    redact_check,
    spec_allowlist,
)
from conformance.scenarios import Recorder
from conformance.targets import Capture
from serverless_emulator.spec import Spec

ALLOWED = frozenset({"id", "status", "title", "name", "items", "requestUrls", "run", "count"})
LITERALS = {"status": frozenset({"IN_QUEUE", "COMPLETED"}), "title": frozenset({"Not Found"})}


def test_normalize_keeps_closed_set_literal() -> None:
    assert normalize({"status": "COMPLETED", "title": "Not Found"}, ALLOWED, LITERALS) == {
        "status": "COMPLETED",
        "title": "Not Found",
    }


def test_normalize_masks_open_literal() -> None:
    body = {"status": "SOMETHING_NEW", "name": "COMPLETED", "count": 3}
    assert normalize(body, ALLOWED, LITERALS) == {
        "status": "<str>",
        "name": "<str>",  # COMPLETED is a literal only under `status`
        "count": "<int>",
    }
    assert normalize([True, 1.5, None], ALLOWED, LITERALS) == ["<bool>", "<float>", None]


def test_normalize_drops_unlisted_keys() -> None:
    body = {"id": "x", "secretThing": "s", "nested": {"a": 1}}
    assert normalize(body, ALLOWED, LITERALS) == {"id": "<str>", "_droppedKeys": 2}
    assert normalize({"items": [{"other": 1}]}, ALLOWED, LITERALS) == {
        "items": [{"_droppedKeys": 1}]
    }


def test_normalize_preserves_list_length() -> None:
    assert normalize({"items": ["a", "b", "c"]}, ALLOWED, LITERALS) == {
        "items": ["<str>", "<str>", "<str>"]
    }
    assert normalize({"items": []}, ALLOWED, LITERALS) == {"items": []}


def test_normalize_replaces_ids_and_hosts() -> None:
    ids = {"abc123xyz", "job-77"}
    body = {
        "id": "abc123xyz",
        "requestUrls": {"run": "https://api.example-host.test/v2/abc123xyz/run"},
        "name": "conformance-template_crud",
    }
    assert normalize(body, ALLOWED, LITERALS, ids=ids) == {
        "id": "<id>",
        "requestUrls": {"run": "<base>/v2/<id>/run"},
        "name": "<str>",
    }
    # Segments that are neither created ids nor API path words are masked.
    assert normalize_path("/v2/abc123xyz/status/job-77", ids) == "/v2/<id>/status/<id>"
    assert normalize_path("/v2/someoneelse/status/{job_id}", ids) == "/v2/<str>/status/{job_id}"
    assert normalize_path("/v2/abc123xyz/runsync?wait=2000", ids) == "/v2/<id>/runsync?wait=2000"
    assert normalize_path("/v2/templates?cursor=opaque", ids) == "/v2/templates?cursor=<str>"


def _fixture(value: object) -> dict:
    return {"scenario": "s", "steps": [{"label": "x", "body": {"detail": value}}]}


@pytest.mark.parametrize(
    "value",
    [
        "rpa_ABCDEF",
        "key rpa_abc in text",
        "A" * 16 + "0123456789abcdef",  # 32 alphanumerics
        "https://api.runpod.io/v2/x",
        "see internal.example.com for details",
        "http://localhost:8000/v2",
    ],
)
def test_redact_check_rejects_key_like_strings(value: str) -> None:
    with pytest.raises(RedactionError) as excinfo:
        redact_check(_fixture(value))
    # The message names where, never what.
    assert value not in str(excinfo.value)


def test_redact_check_accepts_normalized_fixture() -> None:
    redact_check(
        {
            "scenario": "template_crud",
            "observedOn": "2026-12-04",
            "source": "public Runpod API",
            "steps": [
                {
                    "label": "create template",
                    "path": "/v2/templates/<id>",
                    "contentType": "application/problem+json",
                    "body": {"run": "<base>/v2/<id>/run", "status": "COMPLETED"},
                }
            ],
        }
    )


def test_stream_array_is_recorded_but_not_returned_to_the_scenario() -> None:
    allowed = frozenset({"output", "i", "marker"})
    ticks = iter([0, 1])
    recorder = Recorder(allowed, {}, clock=lambda: next(ticks))
    body = [{"output": {"i": 0, "marker": "probe"}}]
    response = httpx.Response(200, json=body)
    response.elapsed = timedelta(milliseconds=750)
    assert recorder.step("first read", response, "GET", "/v2/{endpoint_id}/stream/{job_id}") == {}
    fixture = recorder.fixture("stream")
    (step,) = fixture["steps"]
    assert step["body"] == body
    assert step["elapsedMs"] == 1000
    assert step["timings"] == {"requestMs": 750}
    redact_check(fixture)


def test_openai_normalization_keeps_shape_and_masks_content(spec: Spec) -> None:
    allowed, literals = spec_allowlist(spec.document)
    assert {
        "stream",
        "i",
        "marker",
        "inputShape",
        "object",
        "choices",
        "index",
        "message",
        "delta",
        "role",
        "content",
        "text",
        "finish_reason",
        "model",
        "usage",
        "prompt_tokens",
        "completion_tokens",
        "total_tokens",
        "data",
        "created",
        "owned_by",
        "error",
        "type",
        "code",
        "param",
    } <= allowed
    body = {
        "object": "chat.completion",
        "choices": [{"index": 0, "message": {"role": "assistant", "content": "generated text"}}],
        "usage": {"total_tokens": 4},
        "inputShape": {
            "messages": "array",
            "stream": "boolean",
            "openai_input": {"model": "string"},
            "Not An Identifier": "string",
            "x" * 41: "string",
        },
    }
    assert normalize(body, allowed, literals) == {
        "object": "<str>",
        "choices": [{"index": "<int>", "message": {"role": "<str>", "content": "<str>"}}],
        "usage": {"total_tokens": "<int>"},
        "inputShape": {
            "messages": "array",
            "stream": "boolean",
            "openai_input": {"model": "string"},
            "_droppedKeys": 2,
        },
    }


def test_sse_records_safe_events_and_separate_timings() -> None:
    allowed = frozenset({"choices", "delta", "content"})
    recorder = Recorder(allowed, {})
    recorder.register_id("fake-endpoint")
    lines = [
        (10, ": keepalive"),
        (10, "id: hidden"),
        (10, "retry: 1"),
        (10, "event: hidden"),
        (10, 'data: {"choices": ['),
        (11, 'data: {"delta": {"content": "generated text"}}]}'),
        (11, ""),
        (20, "data: arbitrary text"),
        (20, ""),
        (30, "data: [DONE]"),
        (30, ""),
        (32, "private-field: hidden"),
    ]
    capture = Capture(200, "text/event-stream", 8, lines, False, 32)
    recorder.stream_step("stream", capture, "POST", "/v2/fake-endpoint/openai/v1/chat/completions")
    fixture = recorder.fixture("openai")
    (step,) = fixture["steps"]
    assert step["path"] == "/v2/<id>/openai/v1/chat/completions"
    assert step["body"] == [
        {
            "fields": ["comment", "id", "retry", "event", "data", "data"],
            "data": {"choices": [{"delta": {"content": "<str>"}}]},
        },
        {"fields": ["data"], "data": "<non-json>"},
        {"fields": ["data"], "data": "[DONE]"},
        {"fields": ["<unknown>"], "terminated": False},
    ]
    assert step["timings"] == {"requestMs": 32, "headersMs": 8, "lineMs": [ms for ms, _ in lines]}
    redact_check(fixture)


def test_stream_step_records_json_error_body() -> None:
    recorder = Recorder(frozenset({"error", "message"}), {})
    capture = Capture(400, "application/json", 5, [(5, '{"error":{"message":"detail"}}')], False, 5)
    recorder.stream_step("stream", capture, "POST", "/v2/{endpoint_id}/openai/v1/completions")
    (step,) = recorder.fixture("openai")["steps"]
    assert step["status"] == 400
    assert step["body"] == {"error": {"message": "<str>"}}


@pytest.mark.parametrize(
    ("route", "kept"),
    [
        ("/v1/chat/completions", True),
        ("/v1/models", True),
        ("chat/completions", True),
        ("api.example.com/v1/models", False),
        ("/v1/models?key=abc", False),
        ("/V1/Models", False),
    ],
)
def test_normalize_keeps_only_path_like_openai_routes(route: str, kept: bool) -> None:
    allowed = frozenset({"openaiRoute", "model"})
    body = normalize({"openaiRoute": route, "model": route}, allowed, {})
    assert body == {"openaiRoute": route if kept else "<str>", "model": "<str>"}

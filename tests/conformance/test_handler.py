import json

import pytest
from runpod.serverless.modules.rp_handler import is_generator

from conformance.handler.handler import handler, openai_handler, stream_handler, worker_config
from conformance.handler_behaviors import HandlerBehaviors


def test_worker_profiles() -> None:
    plain = worker_config({})
    streaming = worker_config({"CONFORMANCE_PROFILE": "stream", "RETURN_AGGREGATE_STREAM": "1"})
    assert plain == {"handler": handler, "return_aggregate_stream": False}
    assert streaming == {"handler": stream_handler, "return_aggregate_stream": True}
    assert not is_generator(plain["handler"])
    assert is_generator(streaming["handler"])
    # The openai profile aggregates whatever RETURN_AGGREGATE_STREAM says.
    shaped = worker_config({"CONFORMANCE_PROFILE": "openai", "RETURN_AGGREGATE_STREAM": "0"})
    assert shaped == {"handler": openai_handler, "return_aggregate_stream": True}
    assert is_generator(shaped["handler"])


def test_openai_handler_reports_input_shape_in_a_chat_completion() -> None:
    job = {"input": {"openai_route": "/v1/chat/completions", "openai_input": {"model": "m"}}}
    shape = {"openai_route": "string", "openai_input": {"model": "string"}}
    [response] = openai_handler(job)
    assert response["object"] == "chat.completion"
    assert response["inputShape"] == shape
    assert response["openaiRoute"] == "/v1/chat/completions"
    assert json.loads(response["choices"][0]["message"]["content"]) == shape
    warm = {"input": {"mode": "echo", "value": "warm"}}
    assert list(openai_handler(warm)) == [{"value": "warm"}]


def test_plain_handler_reports_input_shape_without_echoing_values() -> None:
    job = {
        "input": {
            "value": "example",
            "stream": False,
            "model": None,
            "messages": [{"role": "user", "content": "example"}],
            "settings": {"limit": 3, "ratio": 0.5, "nested": {"value": "example"}},
        }
    }
    expected = {
        "value": None,
        "inputShape": {
            "value": "string",
            "stream": "boolean",
            "model": "null",
            "messages": "array",
            "settings": {"limit": "number", "ratio": "number", "nested": "object"},
        },
    }
    assert handler(job) == expected
    assert HandlerBehaviors().for_submission("endpoint", job).output == expected


def test_stream_handler_wraps_echo_and_yields_ordered_chunks() -> None:
    job = {"input": {"mode": "echo", "value": "warm"}}
    assert list(stream_handler(job)) == [handler(job)] == [{"value": "warm"}]
    job = {"input": {"mode": "stream", "count": 3, "marker": "probe"}}
    assert list(stream_handler(job)) == [{"i": i, "marker": "probe"} for i in range(3)]


@pytest.mark.parametrize("fail_after", [0, 2, 3])
def test_stream_handler_fails_after_requested_yields(fail_after: int) -> None:
    job = {"input": {"mode": "stream", "count": 3, "marker": "probe", "failAfter": fail_after}}
    chunks = stream_handler(job)
    assert [next(chunks) for _ in range(fail_after)] == [
        {"i": i, "marker": "probe"} for i in range(fail_after)
    ]
    with pytest.raises(RuntimeError, match="conformance failure"):
        next(chunks)

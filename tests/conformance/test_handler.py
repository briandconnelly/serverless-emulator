import json
from collections.abc import Iterator

import pytest
from runpod.serverless.modules.rp_handler import is_generator

from conformance.handler.handler import handler, openai_handler, stream_handler, worker_config
from conformance.handler_behaviors import HandlerBehaviors
from serverless_emulator.jobs.model import Behavior
from serverless_emulator.store import Store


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


# --- HandlerBehaviors profiles --------------------------------------------------------


def _behaviors(env: dict[str, str]) -> HandlerBehaviors:
    store = Store()
    store.add("endpoints", "ep", {"id": "ep", "env": env})
    return HandlerBehaviors(store)


def _run_generator(gen: Iterator[object]) -> tuple[list[object], bool]:
    """What a generator handler yields, and whether it raised."""
    chunks: list[object] = []
    try:
        for chunk in gen:
            chunks.append(chunk)
    except Exception:
        return chunks, True
    return chunks, False


STREAM_INPUTS = [
    {"mode": "stream", "count": 3, "seconds": 0, "marker": "m"},
    {"mode": "stream", "count": 3, "seconds": 0, "marker": "m", "failAfter": 0},
    {"mode": "stream", "count": 3, "seconds": 0, "marker": "m", "failAfter": 2},
    {"mode": "stream", "count": 3, "seconds": 0, "marker": "m", "failAfter": 3},
    {"mode": "stream", "count": 3, "seconds": 0, "marker": "m", "failAfter": 9},
    {"mode": "echo", "value": "v"},
    {"mode": "fail"},
    {"value": 1},
]


@pytest.mark.parametrize("job_input", STREAM_INPUTS)
@pytest.mark.parametrize("aggregate", [False, True])
def test_stream_profile_matches_the_stream_handler(job_input: dict, aggregate: bool) -> None:
    env = {"CONFORMANCE_PROFILE": "stream", "RETURN_AGGREGATE_STREAM": "1" if aggregate else "0"}
    behavior = _behaviors(env).for_submission("ep", {"input": job_input})
    chunks, raised = _run_generator(stream_handler({"input": job_input}))
    assert (behavior.outcome == "FAILED") is raised
    assert (behavior.stream or []) == chunks
    if not raised:
        assert behavior.final_output() == (chunks if aggregate else [])


def test_stream_chunks_are_seconds_apart() -> None:
    job_input = {"mode": "stream", "count": 4, "seconds": 1.5, "marker": "m", "failAfter": 2}
    behavior = _behaviors({"CONFORMANCE_PROFILE": "stream"}).for_submission(
        "ep", {"input": job_input}
    )
    assert behavior.executionMs == 3000
    assert behavior.stream == [{"i": 0, "marker": "m"}, {"i": 1, "marker": "m"}]


@pytest.mark.parametrize(
    "job_input",
    [{"openai_route": "/v1/models", "openai_input": {}}, {"mode": "echo", "value": "w"}],
)
def test_openai_profile_matches_the_openai_handler(job_input: dict) -> None:
    behavior = _behaviors({"CONFORMANCE_PROFILE": "openai"}).for_submission(
        "ep", {"input": job_input}
    )
    assert behavior.stream == list(openai_handler({"input": job_input}))
    assert behavior.returnAggregateStream


def test_plain_profile_and_unknown_endpoint_do_not_stream() -> None:
    body = {"input": {"mode": "echo", "value": "v"}}
    assert _behaviors({}).for_submission("ep", body).stream is None
    assert _behaviors({}).for_submission("other", body).stream is None


# --- vLLM stand-in --------------------------------------------------------------------


def _vllm(route: str, request: dict) -> Behavior:
    behaviors = _behaviors({"MODEL_NAME": "org/model"})
    return behaviors.for_submission(
        "ep", {"input": {"openai_route": route, "openai_input": request}}
    )


def test_vllm_answers_each_route() -> None:
    chat = {"model": "org/model", "messages": []}
    [answer] = _vllm("/v1/chat/completions", chat).stream or []
    assert isinstance(answer, dict) and answer["object"] == "chat.completion"
    [answer] = _vllm("/v1/completions", {"model": "org/model", "prompt": "p"}).stream or []
    assert isinstance(answer, dict) and answer["object"] == "text_completion"
    [answer] = _vllm("/v1/models", {}).stream or []
    assert answer == {
        "object": "list",
        "data": [{"id": "org/model", "object": "model", "created": 0, "owned_by": "vllm"}],
    }


def test_vllm_streams_sse_text_ending_with_done() -> None:
    behavior = _vllm("/v1/chat/completions", {"model": "org/model", "messages": [], "stream": True})
    events = behavior.stream or []
    assert len(events) == 12
    assert all(isinstance(e, str) and e.startswith("data: ") for e in events)
    assert events[-1] == "data: [DONE]\n\n"
    assert behavior.executionMs > 0  # the first event and the end are different instants


@pytest.mark.parametrize(
    "request_body",
    [{"model": "conformance-unknown", "messages": []}, {"model": "org/model"}],
)
def test_vllm_fails_an_unknown_model_or_missing_messages(request_body: dict) -> None:
    assert _vllm("/v1/chat/completions", request_body).outcome == "FAILED"

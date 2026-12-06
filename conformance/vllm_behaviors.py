"""A stand-in for the vLLM worker image on the OpenAI route, so the `openai_vllm`
fixture replays offline. It answers with bodies shaped like the ones recorded live; it
is not an emulated vLLM, and nothing here models how vLLM generates text.
"""

import json

from serverless_emulator.jobs.model import Behavior

# Every answer is ready at once. Live, a warm worker answered in a few hundred ms, and
# the job a client left after the first event had already completed at the next /health
# read (`openai_vllm: chat disconnect health delta`), which an instant job reproduces
# without timing the capture against the clock.
EXECUTION_MS = 0
FAILURE_MS = 1
# `openai_vllm: chat stream true` recorded 11 data events, then `data: [DONE]`.
STREAM_EVENTS = 11
CONTENT = "Hi"


def _failed(error: str) -> Behavior:
    return Behavior(outcome="FAILED", executionMs=FAILURE_MS, error=error)


def _event(payload: object) -> str:
    return f"data: {json.dumps(payload)}\n\n"


def _chat_events(model: str) -> list[str]:
    def chunk(delta: dict, finish_reason: str | None) -> str:
        return _event(
            {
                "id": "chatcmpl-vllm",
                "object": "chat.completion.chunk",
                "created": 0,
                "model": model,
                "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
            }
        )

    events = [chunk({"role": "assistant", "content": ""}, None)]
    events += [chunk({"content": CONTENT}, None) for _ in range(STREAM_EVENTS - 2)]
    events.append(chunk({"content": ""}, "stop"))
    return [*events, "data: [DONE]\n\n"]


def _usage() -> dict:
    return {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}


def _chat(model: str) -> dict:
    return {
        "id": "chatcmpl-vllm",
        "object": "chat.completion",
        "created": 0,
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": CONTENT},
                "finish_reason": "stop",
            }
        ],
        "usage": _usage(),
    }


def _completion(model: str) -> dict:
    return {
        "id": "cmpl-vllm",
        "object": "text_completion",
        "created": 0,
        "model": model,
        "choices": [{"index": 0, "text": CONTENT, "finish_reason": "stop"}],
        "usage": _usage(),
    }


def _models(model: str) -> dict:
    return {
        "object": "list",
        "data": [{"id": model, "object": "model", "created": 0, "owned_by": "vllm"}],
    }


def vllm_behavior(model_name: str, body: dict) -> Behavior:
    """What the vLLM worker serving `model_name` does with an OpenAI route job: the
    recorded answer shapes for chat, completions and models; a failed job for an unknown
    `model`, a chat without `messages`, or input the route did not build."""
    job_input = body.get("input")
    if not isinstance(job_input, dict):
        return _failed("input is missing")
    route, request = job_input.get("openai_route"), job_input.get("openai_input")
    if not isinstance(request, dict):
        return _failed("not an OpenAI route job")
    if route == "/v1/models":
        return Behavior(executionMs=EXECUTION_MS, stream=[_models(model_name)])
    if route not in {"/v1/chat/completions", "/v1/completions"}:
        return _failed(f"unsupported route {route!r}")
    if request.get("model") != model_name:
        return _failed("unknown model")
    if route == "/v1/chat/completions":
        if "messages" not in request:
            return _failed("messages is required")
        if request.get("stream") is True:
            return Behavior(executionMs=EXECUTION_MS, stream=_chat_events(model_name))
        return Behavior(executionMs=EXECUTION_MS, stream=[_chat(model_name)])
    return Behavior(executionMs=EXECUTION_MS, stream=[_completion(model_name)])

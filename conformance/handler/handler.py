"""Conformance handler: a Runpod Serverless worker that echoes, sleeps or fails on demand.

Input: {"mode": "echo" | "sleep" | "fail", "seconds": number, "value": any}
- echo returns {"value": value}
- sleep sleeps `seconds`, then echoes
- fail raises RuntimeError("conformance failure")
- without a mode, reports the shape of the input
"""

import json
import os
import time
from collections.abc import Iterator, Mapping


def _json_type(value: object) -> str:
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int | float):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    return "null"


def input_shape(job_input: dict[str, object]) -> dict[str, object]:
    """Describe object keys up to two levels deep using JSON type names at the leaves."""
    return {
        key: {name: _json_type(item) for name, item in value.items()}
        if isinstance(value, dict)
        else _json_type(value)
        for key, value in job_input.items()
    }


def handler(job: dict) -> dict:
    job_input = job["input"]
    if "mode" not in job_input:
        return {"value": None, "inputShape": input_shape(job_input)}
    mode = job_input["mode"]
    if mode == "fail":
        raise RuntimeError("conformance failure")
    if mode == "sleep":
        time.sleep(float(job_input.get("seconds", 0)))
    elif mode != "echo":
        raise ValueError(f"unknown mode {mode!r}")
    return {"value": job_input.get("value")}


def stream_handler(job: dict) -> Iterator[dict]:
    """Yield synthetic chunks, or wrap the plain handler's result for other inputs."""
    job_input = job["input"]
    if job_input.get("mode") != "stream":
        yield handler(job)
        return
    seconds = float(job_input.get("seconds", 0))
    fail_after = job_input.get("failAfter")
    if fail_after == 0:
        raise RuntimeError("conformance failure")
    for i in range(job_input["count"]):
        time.sleep(seconds)
        yield {"i": i, "marker": job_input["marker"]}
        if i + 1 == fail_after:
            raise RuntimeError("conformance failure")


def openai_handler(job: dict) -> Iterator[dict]:
    """Yield one OpenAI-shaped chat completion that reports the job input's shape.

    `inputShape` and `openaiRoute` (the input's `openai_route` value) ride as extra
    top-level fields because the fixture normalizer masks message text. Inputs with a
    `mode` get the plain handler's result.
    """
    job_input = job["input"]
    if "mode" in job_input:
        yield handler(job)
        return
    shape = input_shape(job_input)
    yield {
        "id": "chatcmpl-conformance",
        "object": "chat.completion",
        "created": 0,
        "model": "conformance-model",
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": json.dumps(shape)},
                "finish_reason": "stop",
            }
        ],
        "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
        "inputShape": shape,
        "openaiRoute": job_input.get("openai_route"),
    }


def worker_config(env: Mapping[str, str]) -> dict:
    """Select the callable and options passed to the SDK's worker entry point.

    The openai profile always aggregates, so its response is in both `/stream` and the
    final `/status` output, whichever the OpenAI route reads.
    """
    profile = env.get("CONFORMANCE_PROFILE")
    if profile == "openai":
        return {"handler": openai_handler, "return_aggregate_stream": True}
    return {
        "handler": stream_handler if profile == "stream" else handler,
        "return_aggregate_stream": env.get("RETURN_AGGREGATE_STREAM") == "1",
    }


if __name__ == "__main__":
    import runpod

    runpod.serverless.start(worker_config(os.environ))

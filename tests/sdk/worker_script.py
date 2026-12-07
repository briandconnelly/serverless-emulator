"""A worker built on the pinned `runpod` SDK, for `test_sdk_worker.py`.

Run as `python -I worker_script.py` with the environment `worker_env()` builds plus
`WORKER_PROFILE`, which picks the handler and options passed to
`runpod.serverless.start`:

- `plain`: returns `{"echo": input}`; an input with `error` returns it as `{"error": ...}`,
  one with `raise` raises.
- `stream` / `stream-aggregate`: a generator yielding `input["chunks"]`, raising after
  `input["failAfter"]` of them if set; one with `openai_route` yields one chat completion.
- `sleeper`: an async handler with a concurrency of 2; `input["sleep"]` writes
  `input["started"]`, waits until it is stopped and then writes `input["marker"]`;
  otherwise it returns after `input["delay"]` s.
- `prestart`: the plain handler behind a prestart hook that fails once the worker holds a
  job.

The smoke test's network guard is installed before `import runpod`, so the worker can
reach only the emulator; each refusal is printed as a `GUARD RECORD` line.
"""

import asyncio
import os
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

# `-I` leaves the script's directory off sys.path; import the guard from the repo root.
sys.path.insert(0, str(Path(__file__).parents[2]))

from tests.sdk import smoke_script  # noqa: E402  (after the path setup)


class _PrintedRecord(list):
    """The guard's record, printed as each refusal happens: the test kills the worker."""

    def append(self, item: str) -> None:
        print(f"GUARD RECORD {item}", flush=True)
        super().append(item)


smoke_script.RECORD = _PrintedRecord()  # the guard looks the record up when it refuses
smoke_script.install_guard()

import runpod  # noqa: E402  (after the guard)
from runpod.serverless.modules.worker_state import JobsProgress  # noqa: E402


def plain(job: dict) -> dict:
    job_input = job["input"]
    if isinstance(job_input, dict):
        if "raise" in job_input:
            raise RuntimeError(job_input["raise"])
        if "error" in job_input:
            return {"error": job_input["error"]}
    return {"echo": job_input}


def chat_completion(job_input: dict) -> dict:
    return {
        "id": "chatcmpl-worker",
        "object": "chat.completion",
        "created": 0,
        "model": job_input["openai_input"].get("model", "worker-model"),
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": "hello from the worker"},
                "finish_reason": "stop",
            }
        ],
    }


def stream(job: dict) -> Iterator[Any]:
    job_input = job["input"]
    if "openai_route" in job_input:
        yield chat_completion(job_input)
        return
    fail_after = job_input.get("failAfter")
    for index, chunk in enumerate(job_input["chunks"]):
        yield chunk
        if index + 1 == fail_after:
            raise RuntimeError("stream failure")


async def sleeper(job: dict) -> dict:
    job_input = job["input"]
    if job_input.get("sleep"):
        Path(job_input["started"]).write_text(job["id"])
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            Path(job_input["marker"]).write_text(job["id"])
            raise
    await asyncio.sleep(job_input.get("delay", 0))
    return {"done": job_input}


def failing_hook() -> None:
    # Fail once the first take has delivered the queued job, so the SDK fails the job it
    # holds. Failing at once races that take: the SDK cancels it, possibly after the
    # emulator has answered, and the job then waits for its execution timeout.
    deadline = time.monotonic() + 10
    while not JobsProgress().get_job_list() and time.monotonic() < deadline:
        time.sleep(0.05)
    raise RuntimeError("model download failed")


def config(profile: str) -> dict:
    if profile == "plain":
        return {"handler": plain}
    if profile in ("stream", "stream-aggregate"):
        return {"handler": stream, "return_aggregate_stream": profile == "stream-aggregate"}
    if profile == "sleeper":
        return {"handler": sleeper, "concurrency_modifier": lambda current: 2}
    if profile == "prestart":
        runpod.serverless.register_prestart_hook(failing_hook)
        return {"handler": plain}
    raise SystemExit(f"unknown WORKER_PROFILE {profile!r}")


if __name__ == "__main__":
    runpod.serverless.start(config(os.environ["WORKER_PROFILE"]))

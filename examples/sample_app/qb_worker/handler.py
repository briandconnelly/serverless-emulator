"""A small queue-based worker: a Runpod SDK handler that names the worker running it."""

import os
import time
from typing import Any

import runpod


def handler(job: dict[str, Any]) -> dict[str, Any]:
    job_input = job["input"]
    sleep_s = job_input.get("sleep_s") if isinstance(job_input, dict) else None
    if isinstance(sleep_s, int | float) and not isinstance(sleep_s, bool):
        time.sleep(sleep_s)
    return {"input": job_input, "worker": os.environ["RUNPOD_POD_ID"]}


if __name__ == "__main__":
    # Seconds before the first poll, standing in for a model load, so a test can watch a
    # cold start. Load models here, before start(): the SDK runs its own startup work
    # concurrently with polling.
    time.sleep(float(os.environ.get("INIT_SECONDS", "0")))
    runpod.serverless.start({"handler": handler})

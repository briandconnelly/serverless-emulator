"""Conformance handler: a Runpod Serverless worker that echoes, sleeps or fails on demand.

Input: {"mode": "echo" | "sleep" | "fail", "seconds": number, "value": any}
- echo returns {"value": value}
- sleep sleeps `seconds`, then echoes
- fail raises RuntimeError("conformance failure")
"""

import time

import runpod


def handler(job: dict) -> dict:
    job_input = job["input"]
    mode = job_input.get("mode", "echo")
    if mode == "fail":
        raise RuntimeError("conformance failure")
    if mode == "sleep":
        time.sleep(float(job_input.get("seconds", 0)))
    elif mode != "echo":
        raise ValueError(f"unknown mode {mode!r}")
    return {"value": job_input.get("value")}


if __name__ == "__main__":
    runpod.serverless.start({"handler": handler})

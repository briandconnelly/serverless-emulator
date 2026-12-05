"""A tiny app that deploys a Runpod Serverless endpoint and sends it jobs, via the Runpod SDK.

It knows nothing about the emulator: point the SDK at one (`emulator.configure_sdk()`) or at
Runpod itself and the code is the same. `test_sample_app.py` runs it against the emulator.
"""

import runpod
from runpod.api.rest import run_rest_request
from runpod.endpoint import Job

WORKER_IMAGE = "example/summarizer:1"
GPU_POOL = "AMPERE_16"


def deploy(name: str, *, workers_max: int = 1) -> str:
    """Create a serverless template and an endpoint that uses it; returns the endpoint id."""
    template = runpod.create_template(
        name=f"{name}-template", image_name=WORKER_IMAGE, is_serverless=True
    )
    endpoint = runpod.create_endpoint(
        name=name, template_id=template["id"], gpu_ids=GPU_POOL, workers_max=workers_max
    )
    return endpoint["id"]


def set_timeout(endpoint_id: str, timeout_ms: int) -> None:
    """Set the endpoint's execution timeout, which jobs started afterwards use."""
    run_rest_request("PATCH", f"/v2/serverless/{endpoint_id}", json={"timeout": timeout_ms})


def submit(endpoint_id: str, text: str) -> Job:
    """Queue a summarize job and return at once; poll the returned `Job` for its result."""
    return runpod.Endpoint(endpoint_id).run({"input": {"text": text}})


def summarize(endpoint_id: str, text: str, timeout_s: int = 30) -> dict:
    """Summarize `text` and wait for the answer (`/runsync`, then polling)."""
    return runpod.Endpoint(endpoint_id).run_sync({"input": {"text": text}}, timeout=timeout_s)

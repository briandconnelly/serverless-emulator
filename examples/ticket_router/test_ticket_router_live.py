"""Opt-in smoke test against a real Runpod Serverless endpoint running `worker/`.

The emulator tests prove the app handles every answer and failure; this one proves the real
worker returns an answer the app can use. It checks the fields the app reads, never which
queue the model picks. It costs money (it runs a GPU worker) and only sends jobs to the
endpoint you name; it never creates, changes or deletes Runpod resources.

Run it on its own, never in the same pytest session as the emulator tests:

    RUNPOD_API_KEY=... TICKET_ROUTER_ENDPOINT_ID=... \\
        uv run pytest examples/ticket_router/test_ticket_router_live.py -v
"""

import os

import pytest

if not (os.environ.get("RUNPOD_API_KEY") and os.environ.get("TICKET_ROUTER_ENDPOINT_ID")):
    pytest.skip(
        "set RUNPOD_API_KEY and TICKET_ROUTER_ENDPOINT_ID to run the live smoke test",
        allow_module_level=True,
    )

import runpod  # noqa: E402  (after the skip guard)
from ticket_router import CUTOFF, OPTIONS, route  # noqa: E402

LIVE_JOBS_URL = "https://api.runpod.ai/v2"
TIMEOUT_S = 600  # room for a cold start: pulling the image and loading the model
TICKET = "Every time I click Export, the page shows 'Error 500: internal server error'."


def test_live_endpoint_returns_usable_answer() -> None:
    # The SDK sends the API key to whatever URL it is configured with. Anything but Runpod
    # (for example, an emulator configured earlier in this process) gets nothing.
    assert runpod.endpoint_url_base == LIVE_JOBS_URL, (
        f"refusing to send the API key to {runpod.endpoint_url_base}; "
        "run this file on its own, without RUNPOD_ENDPOINT_BASE_URL set"
    )

    routing = route(TICKET, os.environ["TICKET_ROUTER_ENDPOINT_ID"], timeout=TIMEOUT_S)

    if routing.reason == "client_timeout":
        pytest.fail(
            f"no answer within {TIMEOUT_S} s: the endpoint may still be cold-starting "
            "(image pull, model load) or have no workers available; try again"
        )
    if routing.reason == "inference_failed":
        pytest.fail("the job failed: check the endpoint's worker logs in the Runpod console")

    assert routing.reason in {"confident", "low_confidence"}, routing
    assert routing.confidence is not None and 0 <= routing.confidence <= 1
    if routing.reason == "confident":
        assert routing.queue in OPTIONS and routing.confidence >= CUTOFF
    else:
        assert routing.queue == "review" and routing.confidence < CUTOFF

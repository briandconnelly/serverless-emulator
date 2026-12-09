# Ticket router

An example of testing an app that calls a Runpod Serverless endpoint. The tests run on your
laptop, with no Runpod account, API key or GPU: the [serverless emulator](../../README.md)
runs in Docker and answers the Runpod SDK the way Runpod does, and each test scripts what the
worker returns.

The app, `ticket_router.py`, is a command-line tool that reads a support ticket and asks a
decision model on a Runpod endpoint which queue it belongs in: `billing`, `technical` or
`review` ([details below](#what-the-app-does)).

## Run the tests

You need a clone of this repository and [uv](https://docs.astral.sh/uv/); the integration
tests also need Docker running. From the repository root:

```sh
# Unit tests: no Docker, no network
uv run pytest examples/ticket_router/test_ticket_router.py

# Integration tests: the real runpod SDK against the emulator, in Docker
SERVERLESS_EMULATOR_IMAGE=ghcr.io/briandconnelly/serverless-emulator:0.2.0 \
    uv run pytest examples/ticket_router/test_ticket_router_emulator.py -rs
```

`-rs` shows why a test was skipped: the integration tests skip themselves when
`SERVERLESS_EMULATOR_IMAGE` isn't set or Docker isn't reachable. To test against the
emulator in your checkout instead, run `docker build -t serverless-emulator:dev .` and use
that tag.

Each kind of test catches what the one before can't: unit tests cover your logic, integration
tests cover how you call Runpod, and the smoke test covers the real worker.

| Tests | File | What's real |
| --- | --- | --- |
| Unit | `test_ticket_router.py` | Your code; the SDK is replaced by a fake |
| Integration | `test_ticket_router_emulator.py` | Your code, the SDK and HTTP; the emulator stands in for Runpod |
| Smoke | `test_ticket_router_live.py` | Everything, including the GPU and the model ([below](#optional-run-it-on-runpod)) |

The unit and integration tests run in this repository's CI. The smoke test costs money and
runs only when you ask for it.

## Copy the pattern

Keep the decision separate from the call. `decide()` turns the model's answer into a routing
and has no I/O, so most of the app's behavior is tested with plain pytest. `route()` makes the
one SDK call and maps how it ended.

To write integration tests in your own project, add the emulator's Testcontainers module (not
on PyPI yet) and the SDK:

```sh
uv add --dev "testcontainers-runpod-serverless[sdk] @ git+https://github.com/briandconnelly/serverless-emulator#subdirectory=clients/python"
```

`RunpodServerlessEmulator()` pulls the published emulator image and starts it for the test
session; you need Python 3.12+ and Docker, nothing else. A test then scripts what the worker
returns, runs the app's real code, and checks both the result and what the app sent:

```python
import pytest
import runpod
from testcontainers_runpod_serverless import RunpodServerlessEmulator
from ticket_router import Routing, route

TICKET = "The dashboard shows a 500 error when I open billing settings."


@pytest.fixture(scope="session")
def emulator():
    with RunpodServerlessEmulator() as emulator:
        emulator.configure_sdk()  # point the runpod SDK at the emulator
        yield emulator


def new_endpoint(name):
    # Create an endpoint, as you would on Runpod. The emulator never pulls the image.
    return runpod.create_endpoint(
        name=name,
        template_id=runpod.create_template(
            name=f"{name}-template", image_name="example/router:1", is_serverless=True
        )["id"],
        gpu_ids="AMPERE_16",
    )["id"]


def test_confident_answer_routes_to_queue(emulator):
    endpoint_id = new_endpoint("confident")

    # Script what this endpoint's jobs return.
    answer = {"type": "choice", "choice": "technical", "probabilities": {"technical": 0.93}}
    emulator.control.set_default_behavior(
        endpoint_id, {"outcome": "COMPLETED", "output": {"answers": {"route": answer}}}
    )

    # Run the app's real code: the SDK makes real HTTP calls to the emulator.
    assert route(TICKET, endpoint_id) == Routing("technical", "confident", 0.93)

    # Check what the app sent.
    (job,) = emulator.control.jobs(endpoint_id)
    assert job["request"]["input"]["state"] == TICKET


def test_failed_job_routes_to_review(emulator):
    endpoint_id = new_endpoint("failed")
    emulator.control.set_default_behavior(
        endpoint_id, {"outcome": "FAILED", "error": "CUDA out of memory"}
    )
    assert route(TICKET, endpoint_id) == Routing("review", "inference_failed", None)
```

`configure_sdk()` changes process-wide SDK settings and doesn't undo them. If other tests in
your suite use the SDK, use the fixture in
[`test_ticket_router_emulator.py`](test_ticket_router_emulator.py), which restores them.

The app itself has no test-only code. Scripted jobs can also be slow, and the emulator's clock
moves only when a test advances it, so a timeout test takes no real time; the test file shows
how.

## What the app does

`ticket_router.py` sends each ticket to an endpoint running a decision model,
[MachinePulseAI/karpo-decision-0.8B](https://huggingface.co/MachinePulseAI/karpo-decision-0.8B),
and prints one line per ticket:

```json
{"queue": "billing", "reason": "confident", "confidence": 0.97}
```

It trusts the model's answer only when the model is confident; everything else goes to
`review`, for a person to read.

| Situation | `queue` | `reason` |
| --- | --- | --- |
| The model's probability for its choice is at least 0.80 | its choice | `confident` |
| Below 0.80 | `review` | `low_confidence` |
| The answer is missing or malformed | `review` | `invalid_result` |
| The job failed, was cancelled, or hit the endpoint's execution timeout | `review` | `inference_failed` |
| The SDK timed out waiting for a response (`--timeout`, default 30 s) | `review` | `client_timeout` |
| Bad API key, unknown endpoint, no connection | the error is raised | |

A client timeout doesn't cancel the job; the app just stops waiting. Setup errors are raised
rather than routed, so a bad key doesn't quietly send every ticket to review.

## Optional: run it on Runpod

This deploys the worker in [`worker/`](worker/), which runs the model on a GPU. You pay your
endpoint's GPU rate per second while a worker runs: loading the model, running jobs, and the
idle timeout afterward. Delete the endpoint when you're done.

1. Build and push the worker image to a registry your Runpod account can pull from. It's
   large: CUDA PyTorch plus 1.7 GB of model weights.

   ```sh
   IMAGE=ghcr.io/your-org/ticket-router-worker:0.1.0
   docker build --platform linux/amd64 -t "$IMAGE" examples/ticket_router/worker
   docker push "$IMAGE"
   ```

2. In the Runpod console, create a queue-based endpoint from the image. Under advanced
   settings, allow CUDA 13.0 and newer; on an older driver the model fails to load. If the
   registry is private, add its credentials. Copy the endpoint ID from the endpoint's page.

3. Set your key and endpoint:

   ```sh
   unset RUNPOD_ENDPOINT_BASE_URL   # only set if you exported it, e.g. for a standalone emulator
   export RUNPOD_API_KEY="<your API key>"
   export TICKET_ROUTER_ENDPOINT_ID="<your endpoint ID>"
   ```

4. Run the smoke test. It sends one job and checks that the answer has the fields the app
   reads, not which queue the model picks. Allow up to 10 minutes for a cold start.

   ```sh
   TICKET_ROUTER_LIVE=1 uv run pytest examples/ticket_router/test_ticket_router_live.py -v
   ```

5. Route the sample tickets. `tickets.jsonl` holds 12 made-up tickets: clear, mixed, vague,
   off-topic, very short and one long ticket with non-ASCII text. Each has an `intended`
   queue, the one a person would pick, to compare with the output by eye; it's a demo, not a
   benchmark.

   ```sh
   uv run python examples/ticket_router/ticket_router.py "$TICKET_ROUTER_ENDPOINT_ID" \
       --file examples/ticket_router/tickets.jsonl --timeout 600
   ```

   Or route one ticket:

   ```sh
   echo "I was charged twice this month" | uv run python \
       examples/ticket_router/ticket_router.py "$TICKET_ROUTER_ENDPOINT_ID" --timeout 600
   ```

The worker accepts text only, and pins the model revision and the
[`karpo-decision` commit](https://github.com/machinepulse-ai/karpo-decision/tree/fd8c6f302ead32162cce76fa27170257eea10125)
it was built against; see [`worker/`](worker/).

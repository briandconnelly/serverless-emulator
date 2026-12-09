# Ticket router

An example of testing an app that calls a Runpod Serverless endpoint. You can run the app's
tests on your laptop, with no Runpod account, API key or GPU.

`ticket_router.py` is a command-line tool that reads a support ticket and prints a recommended
queue: `billing`, `technical` or `review`. It asks a decision model,
[MachinePulseAI/karpo-decision-0.8B](https://huggingface.co/MachinePulseAI/karpo-decision-0.8B),
running on a Runpod endpoint, which queue fits. It trusts the answer only when the model is
confident; everything else goes to a person.

| Situation | Result | `reason` |
| --- | --- | --- |
| The model's probability for its choice is at least 0.80 | its choice | `confident` |
| Below 0.80 | `review` | `low_confidence` |
| The answer is missing or malformed | `review` | `invalid_result` |
| The job failed, was cancelled, or hit the endpoint's execution timeout | `review` | `inference_failed` |
| The SDK timed out waiting for a response (`--timeout`, default 30 s) | `review` | `client_timeout` |
| Bad API key, unknown endpoint, no connection | the error is raised | |

A client timeout doesn't cancel the job; the app just stops waiting. Setup errors are raised
rather than routed, so a bad key doesn't quietly send every ticket to review.

## Run the tests

You need a clone of this repository, [uv](https://docs.astral.sh/uv/) and Docker running.
From the repository root:

```sh
# Unit tests: pytest only
uv run pytest examples/ticket_router/test_ticket_router.py

# Integration tests: the real runpod SDK against the emulator, in Docker
docker build -t serverless-emulator:dev .
SERVERLESS_EMULATOR_IMAGE=serverless-emulator:dev \
    uv run pytest examples/ticket_router/test_ticket_router_emulator.py -rs
```

`-rs` shows why a test was skipped: the integration tests skip themselves when
`SERVERLESS_EMULATOR_IMAGE` isn't set or Docker isn't reachable.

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

An integration test then points the SDK at the emulator, scripts what the worker returns, runs
the app's real code, and checks both the result and what the app sent:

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


def test_confident_answer_routes_to_queue(emulator):
    # Create an endpoint, as you would on Runpod.
    endpoint = runpod.create_endpoint(
        name="router",
        template_id=runpod.create_template(
            name="router-template", image_name="example/router:1", is_serverless=True
        )["id"],
        gpu_ids="AMPERE_16",
    )

    # Script what the worker returns for the next job.
    answer = {"type": "choice", "choice": "technical", "probabilities": {"technical": 0.93}}
    emulator.control.set_default_behavior(
        endpoint["id"], {"outcome": "COMPLETED", "output": {"answers": {"route": answer}}}
    )

    # Run the app's real code: the SDK makes real HTTP calls to the emulator.
    assert route(TICKET, endpoint["id"]) == Routing("technical", "confident", 0.93)

    # Check what the app sent.
    (job,) = emulator.control.jobs(endpoint["id"])
    assert job["request"]["input"]["state"] == TICKET
```

The app itself has no test-only code. Scripted behaviors can also fail a job or make it slow;
the emulator's clock moves only when a test advances it, so a timeout test takes no real time.
[`test_ticket_router_emulator.py`](test_ticket_router_emulator.py) has those cases, and a
fixture that also restores the SDK's settings afterward.

## Optional: run it on Runpod

This deploys the worker in [`worker/`](worker/), which runs the model on a GPU. Each job is
billed at your endpoint's GPU rate.

1. Build and push the worker image to a registry your Runpod account can pull from. It's
   large: CUDA PyTorch plus 1.7 GB of model weights.

   ```sh
   IMAGE=ghcr.io/your-org/ticket-router-worker:0.1.0
   docker build --platform linux/amd64 -t "$IMAGE" examples/ticket_router/worker
   docker push "$IMAGE"
   ```

2. In the Runpod console, create a queue-based endpoint from the image. Under advanced
   settings, allow CUDA 13.0 or newer; on an older driver the model fails to load. If the
   registry is private, add its credentials.

3. Set your key and endpoint:

   ```sh
   unset RUNPOD_ENDPOINT_BASE_URL   # in case it still points at an emulator
   export RUNPOD_API_KEY=...
   export TICKET_ROUTER_ENDPOINT_ID=...
   ```

4. Run the smoke test. It sends one job and checks that the answer has the fields the app
   reads, not which queue the model picks. Allow up to 10 minutes for a cold start.

   ```sh
   TICKET_ROUTER_LIVE=1 uv run pytest examples/ticket_router/test_ticket_router_live.py -v
   ```

5. Route the sample tickets. `tickets.jsonl` holds 12 made-up tickets: clear, mixed, vague,
   off-topic, very short and one long ticket with non-ASCII text. Each has the queue a person
   would pick, to compare with the output; it's a demo, not a benchmark.

   ```sh
   uv run python examples/ticket_router/ticket_router.py "$TICKET_ROUTER_ENDPOINT_ID" \
       --file examples/ticket_router/tickets.jsonl --timeout 600
   ```

   Or route one ticket:

   ```sh
   echo "I was charged twice this month" | uv run python \
       examples/ticket_router/ticket_router.py "$TICKET_ROUTER_ENDPOINT_ID" --timeout 600
   ```

The worker accepts text only and rejects anything else, since anyone with an API key can call
the endpoint directly. It pins the model revision and the
[`karpo-decision` commit](https://github.com/machinepulse-ai/karpo-decision/tree/fd8c6f302ead32162cce76fa27170257eea10125)
the request format comes from.

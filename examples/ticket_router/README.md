# Ticket router

A small app that depends on a Runpod Serverless endpoint, and the tests that let you change it
with confidence. Copy the structure into your own project.

`ticket_router.py` routes support tickets to a `billing`, `technical` or `review` queue. It
sends each ticket to an endpoint running a decision model,
[MachinePulseAI/karpo-decision-0.8B](https://huggingface.co/MachinePulseAI/karpo-decision-0.8B),
and asks one question: which queue? It trusts the answer only when the model is confident;
everything else goes to a person.

```sh
$ echo "I was charged twice this month" | RUNPOD_API_KEY=... uv run python \
    examples/ticket_router/ticket_router.py $TICKET_ROUTER_ENDPOINT_ID --timeout 600
{"queue": "billing", "reason": "confident", "confidence": 0.97}   # for example
```

`--timeout` defaults to 30 seconds; the first job on a cold endpoint can take several minutes
(pulling the image, loading the model), hence 600 here.

| Situation | Queue | `reason` |
| --- | --- | --- |
| The model's probability for its choice is at least 0.80 | its choice | `confident` |
| Below 0.80 | `review` | `low_confidence` |
| The answer is missing or malformed | `review` | `invalid_result` |
| The job failed, timed out on the endpoint or was cancelled | `review` | `inference_failed` |
| No answer within `--timeout` seconds | `review` | `client_timeout` |
| Bad API key, unknown endpoint, no connection | the error is raised | |

With `--file`, the whole corpus is checked first: a malformed line, or one without an `id` or
ticket text, stops the run with an error naming the line before any job is sent.

A client timeout only stops waiting: the job keeps running on the endpoint. It can come from
queueing, a worker starting up, inference or a slow response. Setup and outage errors are
raised rather than routed, so a bad key doesn't quietly send every ticket to review.

## How it is built for testing

- **`decide()` is a pure function** from the model's answer to a routing. Most of the app's
  behavior lives there and needs nothing but pytest to test.
- **`route()` makes one SDK call** (`runpod.Endpoint(...).run_sync(...)`) and maps how it
  ended. Nothing in the app knows about the emulator: tests point the SDK elsewhere.
- **The worker is separate** (`worker/`), so the app's tests never need a GPU.

## Three layers of tests

| Layer | File | Needs | Proves |
| --- | --- | --- | --- |
| Unit | `test_ticket_router.py` | pytest | Every routing rule, malformed answers, and every way the SDK call ends (with `runpod.Endpoint` replaced by a fake) |
| Emulator | `test_ticket_router_emulator.py` | Docker | The real SDK against a Runpod-shaped API: what the app sends, scripted answers and failures, an execution timeout under the manual clock, the whole corpus |
| Live | `test_ticket_router_live.py` | a Runpod account and a GPU endpoint | The real worker returns an answer the app can use |

Most changes need only the first two, which are fast, free and run in CI. The live test is a
smoke test: it checks the fields the app reads, never which queue the model picks.

From the repository root:

```sh
# Unit tests
uv run pytest examples/ticket_router/test_ticket_router.py

# Emulator tests: build the emulator image once
docker build -t serverless-emulator:dev .
SERVERLESS_EMULATOR_IMAGE=serverless-emulator:dev \
    uv run pytest examples/ticket_router/test_ticket_router_emulator.py

# Live smoke test: on its own, never in the same run as the emulator tests
TICKET_ROUTER_LIVE=1 RUNPOD_API_KEY=... TICKET_ROUTER_ENDPOINT_ID=... \
    uv run pytest examples/ticket_router/test_ticket_router_live.py -v
```

Without `SERVERLESS_EMULATOR_IMAGE` (or Docker) the emulator tests are skipped. The live test
runs a paid job, so it is skipped unless `TICKET_ROUTER_LIVE=1` is set as well as the key and
endpoint: having those set to try the app never makes a broad `pytest` run spend money. The repository's CI runs the unit and emulator layers
and never the live one.

The live test refuses to run unless the SDK points at `https://api.runpod.ai/v2`, so your API
key can't reach an emulator (or anything else) configured earlier in the same process. It only
sends jobs to the endpoint you name, and never creates, changes or deletes Runpod resources.
It costs whatever one job on your endpoint costs, which depends on its GPU and worker
settings; allow up to 10 minutes for a cold start.

### What the emulator tests show

| Test | Shows |
| --- | --- |
| `test_confident_answer_routes_to_queue` | Script the model's answer; check the routing and exactly what the app sent (`control.jobs()`). |
| `test_unsure_answer_routes_to_review` | A low-probability answer goes to review. |
| `test_failed_job_routes_to_review` | A job that fails on the worker goes to review. |
| `test_execution_timeout_routes_to_review` | A job slower than the endpoint's execution timeout fails at the deadline; the manual clock makes this instant. |
| `test_routes_corpus` | The CLI routes `tickets.jsonl` end to end; every ticket's text reaches its job unchanged. |

## The worker

`worker/` is a queue-based Runpod Serverless worker: it loads the model once, then answers
each job with `decider.decide(...)`. It accepts text only (`state` and `questions`) and fails
any job carrying images or other fields the model library would also read, since anyone with
an API key can call the endpoint directly. It is its own uv project, pinned to a
[`karpo-decision`](https://github.com/machinepulse-ai/karpo-decision) commit and a model
revision, with the weights baked into the image so cold starts don't download them.

```sh
IMAGE=ghcr.io/your-org/ticket-router-worker:0.1.0   # a registry your Runpod account can pull
docker build --platform linux/amd64 -t "$IMAGE" examples/ticket_router/worker
docker push "$IMAGE"
```

The image is large (CUDA PyTorch plus 1.7 GB of weights). Create a queue-based endpoint from
it in the Runpod console. The worker uses PyTorch's CUDA 13.0 build, so in the endpoint's
advanced settings set the allowed CUDA versions to 13.0 or newer; on a host with an older
driver the worker fails to load the model, and jobs wait in the queue until your client times
out. If the registry is private, add its credentials to the endpoint.

## Try it

`tickets.jsonl` holds 12 made-up tickets: clear billing and technical ones, mixed, vague,
off-topic, very short, and one long ticket with non-ASCII text. Route them all against your
endpoint:

```sh
export RUNPOD_API_KEY=...             # your Runpod API key
export TICKET_ROUTER_ENDPOINT_ID=...  # the endpoint running the worker
uv run python examples/ticket_router/ticket_router.py $TICKET_ROUTER_ENDPOINT_ID \
    --file examples/ticket_router/tickets.jsonl --timeout 600
```

Each ticket has an `intended` queue to compare against. The corpus shows the app's branches;
it is not a benchmark, and what the model answers is up to the model.

## Sources

The model's request and response format comes from its
[model card](https://huggingface.co/MachinePulseAI/karpo-decision-0.8B) and the public
[`karpo-decision`](https://github.com/machinepulse-ai/karpo-decision) code at the pinned
commit.

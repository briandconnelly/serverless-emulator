# serverless-emulator

Test code that uses [Runpod Serverless](https://docs.runpod.io/serverless/overview) without
a Runpod account, GPUs or spend.

serverless-emulator runs locally in Docker and serves Runpod Serverless's REST APIs: the
management API (templates and queue-based endpoints), the job API (`run`, `runsync`,
`status`, `stream`, `cancel`, `retry`, `purge-queue`, `health`) and the OpenAI-compatible
route (`chat/completions`, `completions`, `models`). Point the Runpod SDK or any HTTP client
at it. No worker image runs: you script what each job does, and the image name is
just metadata.

This is an independent project, not an official Runpod product.

## Why

Tests against real endpoints are slow, cost money, and can't easily produce the cases your
code most needs to handle: a job that fails, times out, or is cancelled mid-run.
Hand-written HTTP mocks are fast but drift, accepting requests Runpod rejects and
returning shapes it never sends.

With the emulator you:

- **Script outcomes.** Choose how long each job queues and runs, whether it completes or
  fails, and what it returns.
- **Control time.** With the manual clock, a 10-minute job finishes the moment your test
  advances the clock.
- **Trust the shapes.** Management requests are validated against Runpod's public OpenAPI
  spec, and job behavior follows responses recorded from the live API (see
  [How faithful is it?](#how-faithful-is-it)).

## Quickstart (Python)

Requires Python 3.12+, pytest and a local Docker daemon. The
[Testcontainers module](clients/python/README.md) starts the emulator
(`ghcr.io/briandconnelly/serverless-emulator:0.2.0`) for the length of a test. It is not on
PyPI yet; add it to your project from this repo:

```sh
uv add --dev "testcontainers-runpod-serverless[sdk] @ git+https://github.com/briandconnelly/serverless-emulator#subdirectory=clients/python"
```

```python
# test_emulator.py
import runpod
from testcontainers_runpod_serverless import RunpodServerlessEmulator

def test_job_returns_answer():
    with RunpodServerlessEmulator() as emulator:
        emulator.configure_sdk()  # point the runpod SDK here, before creating any Endpoint
        template = runpod.create_template(name="t", image_name="example/worker:1", is_serverless=True)
        endpoint = runpod.create_endpoint(name="e", template_id=template["id"], gpu_ids="AMPERE_16")

        # This endpoint's jobs run for 5 s, then complete with this output.
        emulator.control.set_default_behavior(
            endpoint["id"], {"executionMs": 5_000, "outcome": "COMPLETED", "output": {"answer": 42}}
        )
        job = runpod.Endpoint(endpoint["id"]).run({"input": {"n": 1}})
        emulator.control.advance(5_000)  # move the emulator's clock; nothing waits 5 s
        assert job.output(timeout=10) == {"answer": 42}
```

```sh
uv run pytest test_emulator.py
```

`configure_sdk()` sets process-wide SDK settings and does not undo them; restore them in
teardown if other tests use the SDK. [examples/sample_app](examples/sample_app/README.md)
has tests for retry, timeouts, cancellation and `run_sync` under the manual clock.

## Quickstart (any language)

Run the image. Port 8000 serves the Runpod APIs; port 8001 serves the emulator's control
API, which scripts jobs and moves the clock. These commands need `bash` or `zsh` (for the header arrays) and `jq`.

```sh
docker run -d --rm --name emulator -p 127.0.0.1:8000:8000 -p 127.0.0.1:8001:8001 \
  -e EMULATOR_CLOCK=manual -e EMULATOR_CONTROL_TOKEN=dev-token \
  ghcr.io/briandconnelly/serverless-emulator:0.2.0

API=(-H "Authorization: Bearer test-key" -H "Content-Type: application/json")
CTL=(-H "X-Emulator-Control-Token: dev-token" -H "Content-Type: application/json")
until curl -sf "${CTL[@]}" localhost:8001/_emulator/v1/health; do sleep 1; done

endpoint=$(curl -sf "${API[@]}" -X POST localhost:8000/v2/serverless \
  -d '{"name":"demo","image":"example/worker:1","type":"QUEUE","cpu":[{"id":"cpu3c","vcpuCount":2}],"scaling":{"type":"QUEUE_DELAY","queueDelay":4},"workers":{"max":1}}' \
  | jq -r .id)

# Jobs on this endpoint run for 5 s and return {"answer": 42}.
curl -sf "${CTL[@]}" -X PUT "localhost:8001/_emulator/v1/endpoints/$endpoint/default-behavior" \
  -d '{"executionMs":5000,"outcome":"COMPLETED","output":{"answer":42}}'

job=$(curl -sf "${API[@]}" -X POST "localhost:8000/v2/$endpoint/run" -d '{"input":{"n":1}}' | jq -r .id)
curl -s "${API[@]}" "localhost:8000/v2/$endpoint/status/$job"   # "status": "IN_PROGRESS"
curl -s "${CTL[@]}" -X POST localhost:8001/_emulator/v1/clock/advance -d '{"ms":5000}'
curl -s "${API[@]}" "localhost:8000/v2/$endpoint/status/$job"   # "status": "COMPLETED", "output": {"answer": 42}

docker stop emulator
```

Use `http://localhost:8000` in place of `https://api.runpod.io` (management; the SDK's
`RUNPOD_API_BASE_URL`) and `http://localhost:8000/v2` in place of `https://api.runpod.ai/v2`
(jobs; `RUNPOD_ENDPOINT_BASE_URL`). Any `Authorization: Bearer <token>` is accepted unless
`EMULATOR_API_KEY` is set. Keep port 8001 on loopback: it is protected only by the token,
and not at all if `EMULATOR_CONTROL_TOKEN` is unset.

## Scripting jobs

A **behavior** says what one job attempt does. Every key is optional:

```json
{"queueDelayMs": 0, "executionMs": 5000, "outcome": "COMPLETED", "output": {"answer": 42}}
```

`outcome` is `COMPLETED` or `FAILED`; a `FAILED` behavior may carry an `error` string, shown
in the job's `FAILED` status and the control API's job records. Each attempt (a new job or a retry) uses, in order: the
job's retry behavior (retries only), the endpoint's next queued behavior, the endpoint's default behavior, or else
completes at once and echoes its `input`. A job still running at its execution timeout ends
`FAILED`, as it does on Runpod. Two more keys script streaming jobs; see
[Streaming and the OpenAI route](#streaming-and-the-openai-route).

Control API, under `http://localhost:8001/_emulator/v1`:

| Route | Effect |
| --- | --- |
| `PUT /endpoints/{id}/default-behavior` | Set the endpoint's default behavior. |
| `POST /endpoints/{id}/behaviors` | Queue behaviors (a non-empty list); each attempt, a new job or a retry, takes the next one. |
| `POST /jobs/{job_id}/retry-behavior` | The behavior for that job's next retry. |
| `GET /endpoints/{id}/jobs` | `{"jobs": [...]}`: each job's request, history and scripted error. |
| `GET /clock` | `{"mode", "nowMs", "pendingRunsync"}`. |
| `POST /clock/advance` | Body `{"ms": n}`; manual clock only (409 otherwise). |
| `POST /reset` | Delete all templates, endpoints, jobs and behaviors (204). The clock keeps its time. |

**`runsync` under the manual clock.** `/runsync` returns when the job finishes or its
`wait` expires (default 90 s); on expiry it returns the current status and the job keeps
running. So call it from another thread, wait (bounded) until `GET /clock` shows
`pendingRunsync` > 0, then advance. The
[Testcontainers module](clients/python/README.md#waiting-on-the-manual-clock) shows this
with the SDK.

## Streaming and the OpenAI route

A behavior with `stream`, a list, makes the job a generator: its chunks arrive evenly over
`executionMs`, the last as the job ends (a `FAILED` one fails one interval after its last
chunk). `GET /v2/{id}/stream/{job_id}` returns `{"status", "stream": [{"output": chunk},
...]}` with the chunks no reader has received yet, waiting up to 10 s for one. The job's
`output` is `[]`, or every chunk with `"returnAggregateStream": true`.

```json
{"executionMs": 3000, "stream": ["a", "b", "c"]}
```

`POST /v2/{id}/openai/v1/chat/completions` and `.../completions`, and `GET .../models`, each
submit one job with input `{"openai_route": "/v1/...", "openai_input": <request body>}` and
relay what it yields, as Runpod does:

- Without `"stream": true`, the response is the job's first chunk if the job completed and
  that chunk is a JSON object; anything else (a plain `output`, a failed job, a string
  chunk) is a `502` HTML page. So script `{"stream": [<a chat completion object>]}`.
- With `"stream": true`, string chunks are sent verbatim as SSE text, so script
  `{"stream": ["data: {...}\n\n", "data: [DONE]\n\n"]}`; an object chunk ends the
  response with one `data: {"error": ...}` event.
- Unscripted, a job echoes its input and yields nothing: a non-streaming call gets the `502`
  and a streaming call a `200` with no events, as a non-generator worker does on Runpod.

## Configuration

Environment variables, all optional:

| Variable | Default | Meaning |
| --- | --- | --- |
| `EMULATOR_CLOCK` | `real` | `manual`: time moves only through `POST /clock/advance`. `real`: queue delays, execution and timeouts take wall-clock time. |
| `EMULATOR_API_KEY` | unset | Require this key. Management accepts `Authorization: Bearer <key>`; jobs also accept a bare `Authorization: <key>`. |
| `EMULATOR_CONTROL_TOKEN` | unset | Require this value in the control API's `X-Emulator-Control-Token` header. |
| `EMULATOR_STRICT` | on | `0` or `false`: unsupported request features are ignored with an `X-Emulator-Warning` header instead of returning `501`. Load-balanced endpoints, `/status-sync` and other OpenAI paths return `501` regardless. |
| `EMULATOR_PUBLIC_URL` | unset | Base of the URLs the emulator returns. Unset: taken from the request's `Host`. |
| `EMULATOR_SPEC_PATH` | set in the image | Read the OpenAPI document from this file; its digest is still checked. |
| `EMULATOR_CACHE_DIR` | `~/.cache/serverless-emulator` | Where the verified OpenAPI document is cached when `EMULATOR_SPEC_PATH` is unset. |

## How faithful is it?

Management requests are validated against Runpod's pinned public OpenAPI spec and the rules
its docs state in prose. The job API has no published spec, so it follows the docs and
what the live API does: a [conformance harness](conformance/README.md) runs scenarios
against real Runpod, records normalized responses as fixtures, and CI checks the emulator
against them. Where the live API and the docs disagree, the emulator follows the live
API. For example, in the scenarios probed, a job past its execution timeout ended `FAILED`,
not the documented `TIMED_OUT`. [docs/design.md](docs/design.md) lists every rule and its
evidence.

**Not supported:**
- Load-balanced endpoints, `/status-sync` and OpenAI paths other than `chat/completions`,
  `completions` and `models` always return `501`.
- `webhook`, `s3Config` and `policy.lowPriority` return `501` in strict mode.
- Checks that need Runpod's GPU catalog or your account (for example, whether a GPU type or
  CPU flavor exists) are skipped. Such requests succeed with an `X-Emulator-Warning`
  header, though Runpod might reject them.

## Compatibility matrix

<details>
<summary>Every operation and field, and whether the emulator supports it</summary>

<!-- matrix:start -->
| Feature | Surface | Status |
| --- | --- | --- |
| `jobs.cancel` | jobs | supported |
| `jobs.field.lowPriority` | jobs | unsupported |
| `jobs.field.s3Config` | jobs | unsupported |
| `jobs.field.webhook` | jobs | unsupported |
| `jobs.health` | jobs | supported |
| `jobs.openai.chat-completions` | jobs | supported (assumed) |
| `jobs.openai.completions` | jobs | supported (assumed) |
| `jobs.openai.models` | jobs | supported (assumed) |
| `jobs.openai.other` | jobs | unsupported |
| `jobs.policy.executionTimeout` | jobs | supported (assumed) |
| `jobs.policy.ttl` | jobs | supported (assumed) |
| `jobs.purge-queue` | jobs | supported |
| `jobs.retention` | jobs | supported (assumed) |
| `jobs.retry` | jobs | supported (assumed) |
| `jobs.run` | jobs | supported |
| `jobs.runsync` | jobs | supported |
| `jobs.status` | jobs | supported |
| `jobs.status-sync` | jobs | unsupported |
| `jobs.stream` | jobs | supported (assumed) |
| `management.endpoints.catalog-ids` | management | ignored |
| `management.endpoints.create` | management | supported |
| `management.endpoints.delete` | management | supported |
| `management.endpoints.get` | management | supported |
| `management.endpoints.list` | management | supported |
| `management.endpoints.list.filters` | management | unsupported |
| `management.endpoints.type.LOAD_BALANCER` | management | unsupported |
| `management.endpoints.update` | management | supported |
| `management.rule.args-command-agree` | management | supported |
| `management.rule.compute-exactly-one` | management | supported |
| `management.rule.compute-family-immutable` | management | supported |
| `management.rule.cpu-disk-limit` | management | ignored |
| `management.rule.cpu-vcpu-flavor` | management | ignored |
| `management.rule.cpu-vcpu-power-of-two` | management | supported |
| `management.rule.cuda-exclusive` | management | supported |
| `management.rule.ecr-delegation` | management | ignored |
| `management.rule.endpoint-name-reserved` | management | supported |
| `management.rule.flashboot-tier-limit` | management | ignored |
| `management.rule.gpu-excluded-types-catalog` | management | ignored |
| `management.rule.idle-timeout-request-count` | management | supported |
| `management.rule.mounts-one-kind` | management | supported |
| `management.rule.network-volume-per-data-center` | management | ignored |
| `management.rule.network-volumes-agree` | management | supported |
| `management.templates.create` | management | supported |
| `management.templates.delete` | management | supported |
| `management.templates.get` | management | supported |
| `management.templates.list` | management | supported |
| `management.templates.update` | management | supported |

*(assumed)*: supported by a rule the live probe did not settle; see [Probed rules](docs/design.md#probed-rules).
<!-- matrix:end -->

</details>

## Contributing

```sh
uv sync
uv run prek install --hook-type pre-commit --hook-type pre-push   # once per clone
uv run prek run --all-files   # ruff, ty, actionlint, zizmor and more, as in CI
uv run pytest
docker build -t serverless-emulator:dev .
SERVERLESS_EMULATOR_IMAGE=serverless-emulator:dev uv run pytest clients/python/tests examples
uv run python scripts/render_matrix.py   # after changing the feature registry
```

The image build fetches the pinned OpenAPI document and checks its SHA-256. To build from
a copy you already have:

```sh
uv run python scripts/fetch_spec.py --dest .cache/spec/openapi.json
docker build --build-context spec=.cache/spec -t serverless-emulator:dev .
```

Everything in this repo must come from public sources; see [AGENTS.md](AGENTS.md).

## License

MIT

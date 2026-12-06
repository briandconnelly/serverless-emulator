# serverless-emulator

A local emulator of Runpod Serverless's REST APIs, so test suites can deploy endpoints and
submit jobs without a Runpod account, GPUs or spend.

This is an exploration, not an official Runpod project. See [docs/design.md](docs/design.md).

## Status

Early. The management API for templates and queue-based endpoints works, and so does the job
API for queue endpoints (run, runsync, status, stream, cancel, retry, purge-queue, health)
and the OpenAI-compatible route (chat/completions, completions, models). A control API
scripts job outcomes and drives a manual clock, and a Python Testcontainers module wraps it.
`status-sync`, other OpenAI paths, and the `webhook`, `s3Config` and `lowPriority` fields
return `501`; see the matrix. The image is not published yet. The job rules follow a live probe of
the public API; rows marked *(assumed)* are the emulator's best reading of Runpod's docs where
the probe was silent.

## Quickstart

The image is not published yet; build it locally with `docker build -t serverless-emulator:dev .`.
Then, in Python with the Runpod SDK and the module in [clients/python](clients/python/README.md)
(the example suite in [examples/sample_app](examples/sample_app/README.md) is a full app):

```python
import runpod
from testcontainers_runpod_serverless import RunpodServerlessEmulator

with RunpodServerlessEmulator("serverless-emulator:dev") as emulator:
    emulator.configure_sdk()  # before building any runpod.Endpoint
    template = runpod.create_template(name="t", image_name="example/image:1", is_serverless=True)
    endpoint = runpod.create_endpoint(name="e", template_id=template["id"], gpu_ids="AMPERE_16")
    emulator.control.set_default_behavior(
        endpoint["id"], {"executionMs": 5_000, "outcome": "COMPLETED", "output": {"answer": 42}}
    )
    job = runpod.Endpoint(endpoint["id"]).run({"input": {"n": 1}})
    emulator.control.advance(5_000)  # the manual clock: nothing waits for real time
    print(job.output(timeout=10))  # {'answer': 42}
```

With curl, publish the control port to loopback only and set a control token. With the
manual clock, a job runs only as far as the clock has advanced (create the endpoint with
`POST /v2/serverless` first, as in the management API's spec):

```sh
docker run -d --rm --name emulator -p 8000:8000 -p 127.0.0.1:8001:8001 \
  -e EMULATOR_CLOCK=manual -e EMULATOR_CONTROL_TOKEN=dev-token serverless-emulator:dev
curl -H "X-Emulator-Control-Token: dev-token" localhost:8001/_emulator/v1/health

curl -X POST localhost:8000/v2/serverless -H "Authorization: Bearer test-key" \
  -H "Content-Type: application/json" \
  -d '{"name":"demo","image":"example/worker:1","type":"QUEUE","cpu":[{"id":"cpu3c","vcpuCount":2}],"scaling":{"type":"QUEUE_DELAY","queueDelay":4},"workers":{"max":1}}'
# the response carries the endpoint "id"; use it as <id> below

curl -X POST localhost:8001/_emulator/v1/endpoints/<id>/behaviors \
  -H "X-Emulator-Control-Token: dev-token" -H "Content-Type: application/json" \
  -d '[{"executionMs":5000,"outcome":"COMPLETED","output":{"answer":42}}]'
curl -X POST localhost:8000/v2/<id>/run -H "Authorization: Bearer test-key" \
  -H "Content-Type: application/json" -d '{"input":{"n":1}}'
# the response carries the job "id"; use it as <job> below

curl localhost:8000/v2/<id>/status/<job> -H "Authorization: Bearer test-key"  # IN_PROGRESS
curl -X POST localhost:8001/_emulator/v1/clock/advance \
  -H "X-Emulator-Control-Token: dev-token" -H "Content-Type: application/json" -d '{"ms":5000}'
curl localhost:8000/v2/<id>/status/<job> -H "Authorization: Bearer test-key"  # COMPLETED
docker stop emulator
```

The control port is not authenticated beyond the token, so never publish it beyond loopback.
Without `EMULATOR_CLOCK=manual` the clock is real and jobs finish after their `executionMs`
of wall-clock time.

The build fetches the pinned OpenAPI document and checks its SHA-256. To build from a copy
you already have, fetch it once and pass its directory as the `spec` build context:

```sh
uv run python scripts/fetch_spec.py --dest .cache/spec/openapi.json
docker build --build-context spec=.cache/spec -t serverless-emulator:dev .
```

## Configuration

Environment variables, all optional:

| Variable | Default | Meaning |
| --- | --- | --- |
| `EMULATOR_API_KEY` | unset | If set, the key must equal it: as `Authorization: Bearer <key>` on every API route, or also as the bare `Authorization: <key>` on job routes (management is bearer-only). Unset: any well-formed `Authorization: Bearer <token>` is accepted. |
| `EMULATOR_PUBLIC_URL` | unset | Base of the `requestUrls` the emulator returns (trailing `/` stripped). Unset: built from the request's `Host` header. |
| `EMULATOR_STRICT` | on | Strict mode. Only `0` or `false` (any case) turn it off. |
| `EMULATOR_CLOCK` | `real` | `real` or `manual`; any other value exits at startup. `manual`: time moves only via the control API's `clock/advance`. |
| `EMULATOR_CONTROL_TOKEN` | unset | If set, control API calls (port 8001) must send it in `X-Emulator-Control-Token`. |
| `EMULATOR_SPEC_PATH` | unset (the image sets `/opt/spec/openapi.json`) | Read the OpenAPI document from this file instead of the cache; its digest is still checked. |
| `EMULATOR_CACHE_DIR` | `~/.cache/serverless-emulator` | Where the verified OpenAPI document is cached when `EMULATOR_SPEC_PATH` is unset. |

## Control API

On the control port (8001), under `/_emulator/v1`. Errors are `application/problem+json`;
an unknown endpoint or job id is 404, an invalid body is 422.

| Route | Effect |
| --- | --- |
| `PUT /endpoints/{id}/default-behavior` | Set the behavior every new job gets (body: a behavior). |
| `POST /endpoints/{id}/behaviors` | Queue behaviors (body: a non-empty list); each new job takes the next one first. |
| `POST /jobs/{job_id}/retry-behavior` | The behavior for that job's next retry. |
| `GET /endpoints/{id}/jobs` | `{"jobs": [...]}`: request (`s3Config` redacted), history, attempt, removal. |
| `GET /clock` | `{"mode", "nowMs", "pendingRunsync"}`; wait for `pendingRunsync` before advancing. |
| `POST /clock/advance` | Body `{"ms": n}`; manual clock only (409 otherwise). |
| `POST /reset` | Clear templates, endpoints, jobs and scripted behaviors (204). The clock keeps its time. |

A behavior is `{"queueDelayMs", "executionMs", "outcome": "COMPLETED"|"FAILED", "output",
"error", "stream", "returnAggregateStream"}`, every key optional. With nothing scripted, a job completes at once and echoes its
`input`. A job still running at its execution timeout (`policy.executionTimeout`, else the
endpoint's `timeout` if above 0, else 600 000 ms) ends `FAILED`, as on Runpod (never
`TIMED_OUT`), and its worker stays busy for the rest of the behavior's `executionMs`, at
most 25 s (live, the worker was free again about 22–27 s after a timeout).

## Streaming and the OpenAI route

A behavior with `stream` (a list) makes the job a generator: its chunks arrive evenly over
`executionMs`, the last as it ends (a `FAILED` one fails one interval after its last chunk).
`GET /v2/{id}/stream/{job_id}` returns `{"status", "stream": [{"output": chunk}, ...]}` with
the chunks no reader has received yet, waiting up to 10 s for one. The job's `output` is `[]`,
or every chunk with `"returnAggregateStream": true`.

`POST /v2/{id}/openai/v1/chat/completions` and `.../completions`, and `GET .../models`, each
submit one job with input `{"openai_route": "/v1/...", "openai_input": <request body>}` and
relay what it yields, as Runpod does:

- Without `"stream": true`, the answer is the job's first chunk if the job completed and that
  chunk is a JSON object; anything else (a plain `output`, a failed job, a string chunk) is a
  `502` HTML page. So script `{"stream": [<a chat completion object>]}`.
- With `"stream": true`, string chunks are sent verbatim as SSE text, so script
  `{"stream": ["data: {...}\n\n", "data: [DONE]\n\n"]}`; an object chunk ends the
  response with one `data: {"error": ...}` event.
- Unscripted, a job echoes its input and yields nothing: a non-streaming call gets the `502`
  and a streaming call a `200` with no events, as a non-generator worker does on Runpod.

## Compatibility

Unsupported management features return `501` in strict mode (and always for the blocking
rows) and otherwise succeed with an `X-Emulator-Warning` header. The job API works for queue
endpoints, except `status-sync`, which returns `501` whatever the strict setting, as do
OpenAI paths other than chat/completions, completions and models. Regenerate the table with `uv run python scripts/render_matrix.py`.

`management.rule.*` rows are request rules the Runpod API states in prose (listed with
their spec sentences in [docs/design.md](docs/design.md#management-prose-rules)). The
`ignored` ones need Runpod's GPU/CPU catalog or account state (GPU type and vCPU validity,
CPU disk limits, network volumes per data center, ECR delegations, FlashBoot tier limits),
so the emulator accepts requests that Runpod may reject with 400 or 409 and says so in
`X-Emulator-Warning`.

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

## License

MIT

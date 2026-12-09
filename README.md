# serverless-emulator

Test code that uses [Runpod Serverless](https://docs.runpod.io/serverless/overview) without
a Runpod account, GPUs or spend.

serverless-emulator runs locally in Docker and serves Runpod Serverless's REST APIs: the
management API (templates, queue-based and load-balanced endpoints), the job API (`run`, `runsync`,
`status`, `stream`, `cancel`, `retry`, `purge-queue`, `health`) and the OpenAI-compatible
route (`chat/completions`, `completions`, `models`). Load-balanced endpoints relay HTTP
requests and WebSockets to a server you start. Point the Runpod SDK or any HTTP client at it. You can script what each job does or start your own worker to run it. The image name
in the template is metadata.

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
[examples/ticket_router](examples/ticket_router/README.md) is a small app built on a
Serverless endpoint, tested in three layers: unit, emulator and an opt-in live smoke test.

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
| `GET /endpoints/{id}/jobs` | `{"jobs": [...]}` with each job's request, history, error and `workerId`. |
| `GET /endpoints/{id}/workers` | `{"workers": [{"workerId", "firstPollAt"}]}`: the workers that have polled a queue-based endpoint for jobs, in first-poll order. Polling, not warm or alive. |
| `GET /clock` | `{"mode", "nowMs", "pendingRunsync", "pendingLb"}`; `pendingLb` counts load-balanced requests waiting for a worker or a scripted delay, plus relayed requests whose 330 s deadline is armed and has no response headers yet. |
| `POST /clock/advance` | Body `{"ms": n}`; manual clock only (409 otherwise). |
| `POST /reset` | Delete all templates, endpoints, jobs and behaviors, plus load-balanced workers, scripted responses and request logs (204). The clock keeps its time. |

**`runsync` under the manual clock.** `/runsync` returns when the job finishes or its
`wait` expires (default 90 s); on expiry it returns the current status and the job keeps
running. So call it from another thread, wait (bounded) until `GET /clock` shows
`pendingRunsync` > 0, then advance. The
[Testcontainers module](clients/python/README.md#waiting-on-the-manual-clock) shows this
with the SDK.

## Running your own worker

From Python, the Testcontainers module's
[`deploy_endpoint`](clients/python/README.md#deploying-an-endpoint) starts worker
containers from the endpoint's own image and wires them up for you; the rest of this
section is the manual path.

On a queue-based endpoint, set `{"worker": "external"}` as the default behavior to send
jobs to a worker you start. You can also queue that behavior for one attempt or set it for
a specific job's next retry using the [control API](#scripting-jobs). `queueDelayMs` still
applies. The worker supplies the result and any streamed chunks.

Set these variables before the worker imports `runpod`. `<api>` is the API origin, such as
`http://localhost:8000`, and `<endpointId>` is your emulator endpoint ID. Keep `$ID` and
`$RUNPOD_POD_ID` literal in the URLs so the SDK can substitute them.

| Variable | Value |
| --- | --- |
| `RUNPOD_WEBHOOK_GET_JOB` | `<api>/_worker/v1/<endpointId>/job-take/$ID?w=1` |
| `RUNPOD_WEBHOOK_POST_OUTPUT` | `<api>/_worker/v1/<endpointId>/job-done/$RUNPOD_POD_ID/$ID?w=1` |
| `RUNPOD_WEBHOOK_POST_STREAM` | `<api>/_worker/v1/<endpointId>/job-stream/$RUNPOD_POD_ID/$ID?w=1` |
| `RUNPOD_AI_API_KEY` | The emulator's API key, or any non-empty test key if `EMULATOR_API_KEY` is unset. |
| `RUNPOD_ENDPOINT_ID` | The emulator endpoint ID. |
| `RUNPOD_WEBHOOK_PING` | Empty. |
| `RUNPOD_POD_ID` | A unique, non-empty ID for each worker process. |

Run the worker in a container without `~/.runpod/config.toml` or point `HOME` at an empty
directory. The SDK prefers the credential file's key over `RUNPOD_AI_API_KEY`. Anyone
holding `EMULATOR_API_KEY` can act as a worker. With `RUNPOD_ENDPOINT_ID` set, the SDK runs
startup fitness checks. Its GPU check already skips itself when `nvidia-smi` finds no GPU;
on a small CPU host, set `RUNPOD_SKIP_AUTO_SYSTEM_CHECKS=1` to skip the memory and disk
minimums too.

Build `serverless-emulator:dev` as shown in [Contributing](#contributing) and use it in the
any-language quickstart. Leave the emulator running and reuse that example's `endpoint`
and `CTL` variables. The quickstart publishes the API on the host's loopback only, so put
the worker container on a Docker network with the emulator and reach it by name:

```sh
curl -sf "${CTL[@]}" -X PUT "http://localhost:8001/_emulator/v1/endpoints/$endpoint/default-behavior" \
  -d '{"worker":"external"}'

docker network create emulator-net
docker network connect emulator-net emulator
worker_url="http://emulator:8000/_worker/v1/$endpoint"
docker run --rm --network emulator-net \
  -e RUNPOD_WEBHOOK_GET_JOB="$worker_url"'/job-take/$ID?w=1' \
  -e RUNPOD_WEBHOOK_POST_OUTPUT="$worker_url"'/job-done/$RUNPOD_POD_ID/$ID?w=1' \
  -e RUNPOD_WEBHOOK_POST_STREAM="$worker_url"'/job-stream/$RUNPOD_POD_ID/$ID?w=1' \
  -e RUNPOD_AI_API_KEY=test-key -e RUNPOD_ENDPOINT_ID="$endpoint" \
  -e RUNPOD_WEBHOOK_PING= -e RUNPOD_POD_ID="$(uuidgen)" \
  example/worker:1
```

With Testcontainers, pass `emulator.worker_env(endpoint_id)` to the worker process. Call
it once per process for a fresh worker ID. For a worker in another container, pass an
`api_origin` it can reach. See [Wiring workers yourself](clients/python/README.md#wiring-workers-yourself)
in the Testcontainers module's README.

- Take and stop polls wait up to 20 s of wall-clock time and return `204` if empty
  (**assumed**). Under the manual clock, a running external job times out only when your
  test advances the clock. The handler itself runs in real time.
- An external attempt releases its slot as soon as it ends, including on timeout.
  Health counts each busy slot as one running worker, even when a single process runs
  a batch (**assumed**).
- A batch take returns at most the endpoint's free slots, whatever `batch_size` asks for.
  Result and stream posts accept bodies up to 32 MiB and return `200` even for stale
  attempts or unknown jobs. Larger bodies return `413` and fail the job if the posting
  worker still holds the attempt (**assumed**).
- Cancel and execution timeout signal the worker via `job-stop` on a best-effort basis.
  If the same worker process takes a retry, a late result from its stopped earlier
  attempt can be attributed to the retry because both attempts share the same job ID.
- A take whose worker leaves before the response is sent goes back to the queue. One the
  emulator has already answered cannot be recalled: if the worker drops it (the SDK
  does when a prestart hook fails at once), the job stays `IN_PROGRESS` until its
  execution timeout.

Worker routes follow the public SDK source. The **assumed** rules are emulator choices
based on that source. Fidelity for these routes means the pinned SDK worker runs correctly
against the emulator. The verification runs workers of the pinned
[`runpod` 2.4.1](https://pypi.org/project/runpod/2.4.1/) SDK in subprocesses.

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

## Load-balanced endpoints

A `type: LOAD_BALANCER` endpoint relays HTTP requests and WebSockets to a server you run. Create it through
the management API as on Runpod; the emulator accepts `REQUEST_COUNT` scaling only. The
emulator does not start workers: register the address of a server you started, then send
requests to the endpoint. From Python,
[`deploy_endpoint`](clients/python/README.md#deploying-an-endpoint) starts and registers
worker containers for you.

```sh
# $lb is the endpoint's id. Register a worker (the LB control routes need
# EMULATOR_CONTROL_TOKEN set).
curl -sf "${CTL[@]}" -X PUT "localhost:8001/_emulator/v1/endpoints/$lb/lb/workers/w1" \
  -d '{"url":"http://host.docker.internal:8080"}'

# Call it under requestUrls.base, which is <api origin>/_lb/v1/<endpointId>.
curl -s "${API[@]}" "localhost:8000/_lb/v1/$lb/hello?x=1"
```

- **Control routes**, under `/_emulator/v1/endpoints/{id}/lb/` on the control port, with
  the `X-Emulator-Control-Token` header: `PUT workers/{workerId}` (body `url`, optional
  `healthUrl` and `maxConcurrency`), `DELETE workers/{workerId}`, `POST
  workers/{workerId}/check`, `GET workers`, `PUT` and `DELETE default-behavior`, `POST
  behaviors` and `GET requests`. A worker's `url` is an origin; its health URL defaults
  to `<url>/ping`. A worker receives requests once its `/ping` answers `200`; the emulator polls
  every second.
- **URLs.** Use `requestUrls.base` plus the worker's path. The path, escapes, repeated query
  keys, repeated headers and body reach your server unchanged. `Authorization` is not
  forwarded, as on Runpod. Live addresses an endpoint by host; the emulator does so by
  path prefix, so root-relative links and redirects in responses leave the prefix, and
  cookies with `Path=/` are shared by all endpoints.
- **Auth and methods.** `Authorization: Bearer <key>` or a bare key (checked against
  `EMULATOR_API_KEY` if set); otherwise `401`. `PATCH`, `OPTIONS` and `HEAD` return `403`
  without reaching the worker. `run`, `runsync` and the OpenAI routes on an LB endpoint, and
  the LB path of a queue endpoint, return `400` (the other queue routes are **assumed** to
  as well); `/v2/<id>/health` on an LB endpoint is served (`200`, queue-style body). An endpoint with `workers.max` 0 returns `409`
  (`ENDPOINT_PAUSED`).
- **Waiting.** With no ready worker, a request waits until one is ready or the client gives
  up; the emulator sends no "no workers" answer. A request without `X-Runpod-Worker-Id`
  or with a soft one waits indefinitely; a strict one waits 300 s (see Worker affinity).
  If the worker's data port refuses connections, the request gets a `502` HTML page.
  Without response headers after 330 s the request gets a `504` (for a WebSocket, the
  handshake is the response: no `101` in 330 s gets the `504`); once headers are out,
  there is no time limit. Request bodies are buffered and responses streamed; there is
  no size limit. A worker whose health later fails keeps receiving requests unless the
  connection fails.
- **Scripted responses.** Instead of a worker, script what an endpoint answers:
  `PUT default-behavior` with one behavior, or `POST behaviors` with a non-empty list of
  them (one-shot, in order). A behavior is
  `{"worker": "scripted", "status": 200, "headers": {}, "body": ..., "delayMs": 0,
  "workerId": "scripted"}`, or `{"worker": "external"}` to use a registered worker for that
  request. With nothing scripted, requests go to a registered worker.
- **Worker affinity.** The `X-Runpod-Worker-Id` request header (the first one, if several
  are sent) picks the worker. `<id>` is soft: that worker if it can serve, else any ready
  worker. `strict <id>` and `strict-resume <id>` serve only that worker. A strict request
  waits while it is busy, not ready or not active (beyond `workers.max`), then gets `400`
  after 300 s (emulator clock); an id
  no worker is registered under gets `404` at once, and so does a strict waiter whose
  worker is removed. `strict-resume` behaves as `strict`: registered workers never scale
  down, so it is partial. Scripted behaviors ignore the header. The worker's id is
  returned in `X-Runpod-Worker-Id`.
- **WebSockets.** Connect to `requestUrls.base` with `http` replaced by `ws`, plus the
  path (`ws://localhost:8000/_lb/v1/<id>/ws`). The handshake needs the `Authorization`
  header, so browser clients, which cannot set it, cannot connect. The emulator opens the
  worker's WebSocket first, so a worker that refuses gets the same refusal status
  (`403` for a refusal; a redirect is relayed, never followed) and the client sees no
  `101`. Text and binary messages, the worker's subprotocol and close codes are relayed
  both ways, up to 16 MiB per message. A session holds one of the worker's
  `maxConcurrency` slots until it closes and has no idle limit. The `101` carries the
  worker's subprotocol and `X-Runpod-Worker-Id` only; the worker's other `101` headers
  (`Set-Cookie`, for example) are not relayed. Deleting or resetting
  the endpoint closes sessions with `1001`; process shutdown leaves them to uvicorn,
  which closes them with `1012`.
- **Manual clock.** The 330 s timeout, the 300 s strict wait and scripted `delayMs` run on the emulator's clock:
  under `EMULATOR_CLOCK=manual` they fire only on `POST /clock/advance`. Wait (bounded)
  until `GET /clock` shows `pendingLb` > 0, then advance; this holds for scripted and
  external workers alike (for an external worker, `pendingLb` drops back once its headers
  arrive or the deadline fires; strict-affinity waiters count too). Worker health is not polled under the manual clock: it
  changes only at registration and on `POST .../workers/{id}/check`, so check until the
  worker is ready. Polling on wall time happens only under the real clock. Pausing an
  endpoint (`workers.max` 0) ends waiting requests with `409`; scripted delays already in
  progress still finish.
- **Request log.** `GET /_emulator/v1/endpoints/{id}/lb/requests` lists up to 1000 recent
  requests: `at` (emulator-clock milliseconds at arrival), method, path (as the worker sees it, without the query), query parameter
  names, header names, `Authorization` scheme, body length, behavior, worker id, status,
  response length, outcome and duration. A WebSocket is logged as a `GET`, with status
  `101` once accepted, and `null` if the client left before anything was sent. It never
  records query values, header values, bodies or WebSocket messages. Requests rejected
  before an endpoint exists (an unknown id) are not logged, and `reset` and endpoint
  deletion clear the log, so requests cut short by them leave no entry. The emulator's own
  access log omits query strings for LB routes, but enabling DEBUG logging for the
  `websockets.client` logger would show upstream request lines, query values included.
- **If the worker breaks the connection after sending headers**, the client's response is
  cut off and uvicorn logs `ASGI callable returned without completing response` at error
  level. This is expected.

Each rule and its fixture evidence is in [docs/design-load-balanced.md](docs/design-load-balanced.md#probed-rules-load-balanced-endpoints); the
gap row "`requestUrls` host vs. path prefix" there covers the path prefix.

**Assumed** (the live probe did not settle these):

- An unknown endpoint id on `/_lb/v1/<id>` returns `404` `endpoint not found`.
- The endpoint's `ports` read `<port>/http` for each distinct `PORT` and `PORT_HEALTH`.
  Only the count was probed; the emulator reads the endpoint's own `env`, not the
  template's. `requestUrls.health` and the default health path (`HEALTH_CHECK_PATH`) read
  the endpoint's own `env` too, not template env.
- Queue routes other than `run`, `runsync` and the OpenAI routes on an LB endpoint return
  `400`.
- Selection: only the first `workers.max` ready workers, in registration order, are
  eligible; a worker at its `maxConcurrency` is skipped, and the request waits when every
  eligible worker is at its limit. Of the rest, the one with the fewest requests in flight
  serves the request, ties to the earliest registered.
- What happens after 200 s with no ready worker. The emulator keeps waiting.
- The 1 s health poll interval and the 5 s check timeout.
- Worker affinity: the first `X-Runpod-Worker-Id` header counts and `strict` and
  `strict-resume` are case-insensitive; a bare `strict` is a soft id; a strict request
  for a worker removed while it waits gets the `404`; the wording of the `404` and `400`
  details; a strict waiter keeps its deadline when the worker re-registers.
- WebSockets: `x-forwarded-proto` is `http` or `https` on the upstream request; no
  keepalive pings go upstream; the `101` carries `X-Runpod-Worker-Id`; a worker's
  redirect or other non-101 status is relayed as the probed `403` is; an unreachable
  worker gets the `502`; a client close without a code goes upstream as `1000`; an
  upstream close without a code reaches the client as `1000` and a lost upstream
  connection as `1011`; a session holds a worker slot until it closes; the worker's other
  `101` headers are not relayed.

**Not emulated** (gaps, with no live observation to follow):

- Overload drop of requests under load.
- The real payload limit is unknown; none is enforced.
- `workers.min` and `idleTimeout` have no effect: there is no autoscaling lifecycle.
- `strict-resume` resuming a scaled-down worker.

## Configuration

Environment variables, all optional:

| Variable | Default | Meaning |
| --- | --- | --- |
| `EMULATOR_CLOCK` | `real` | `manual`: time moves only through `POST /clock/advance`. `real`: queue delays, execution and timeouts take wall-clock time. |
| `EMULATOR_API_KEY` | unset | Require this key. Management accepts `Authorization: Bearer <key>`; jobs also accept a bare `Authorization: <key>`. |
| `EMULATOR_CONTROL_TOKEN` | unset | Require this value in the control API's `X-Emulator-Control-Token` header. The load-balancer control routes answer `403` until it is set. |
| `EMULATOR_STRICT` | on | `0` or `false`: unsupported request features are ignored with an `X-Emulator-Warning` header instead of returning `501`. `/status-sync` and other OpenAI paths return `501` regardless. |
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
not the documented `TIMED_OUT`. [docs/design.md](docs/design.md) and
[docs/design-load-balanced.md](docs/design-load-balanced.md) list every rule and its
evidence.

**Not supported:**
- `/status-sync` and OpenAI paths other than `chat/completions`, `completions` and `models`
  always return `501`.
- `webhook`, `s3Config` and `policy.lowPriority` return `501` in strict mode.
- Checks that need Runpod's GPU catalog or your account (for example, whether a GPU type or
  CPU flavor exists) are skipped. Such requests succeed with an `X-Emulator-Warning`
  header, though Runpod might reject them.

## Compatibility matrix

The matrix covers the Runpod APIs. The worker routes are not in it; see
[Running your own worker](#running-your-own-worker).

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
| `lb.affinity` | lb | supported (assumed) |
| `lb.auth` | lb | supported |
| `lb.bad-gateway` | lb | supported |
| `lb.cold-start` | lb | supported |
| `lb.health-url` | lb | supported |
| `lb.http` | lb | supported (assumed) |
| `lb.kind-mismatch` | lb | supported (assumed) |
| `lb.methods` | lb | supported |
| `lb.no-workers` | lb | supported (assumed) |
| `lb.paused` | lb | supported |
| `lb.payload` | lb | supported |
| `lb.processing-timeout` | lb | supported |
| `lb.stream` | lb | supported |
| `lb.websocket` | lb | supported (assumed) |
| `management.endpoints.catalog-ids` | management | ignored |
| `management.endpoints.create` | management | supported |
| `management.endpoints.delete` | management | supported |
| `management.endpoints.get` | management | supported |
| `management.endpoints.list` | management | supported |
| `management.endpoints.list.filters` | management | unsupported |
| `management.endpoints.type.LOAD_BALANCER` | management | supported (assumed) |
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
| `management.rule.lb-scaling-request-count` | management | supported |
| `management.rule.mounts-one-kind` | management | supported |
| `management.rule.network-volume-per-data-center` | management | ignored |
| `management.rule.network-volumes-agree` | management | supported |
| `management.templates.create` | management | supported |
| `management.templates.delete` | management | supported |
| `management.templates.get` | management | supported |
| `management.templates.list` | management | supported |
| `management.templates.update` | management | supported |

*(assumed)*: supported by a rule the live probe did not settle; see [Probed rules](docs/design.md#probed-rules) and, for load-balanced endpoints, [Probed rules: load-balanced endpoints](docs/design-load-balanced.md#probed-rules-load-balanced-endpoints).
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

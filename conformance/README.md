# Conformance harness

Runs scenarios against real Runpod (`--target real`) or the emulator (`--target emulator`)
and reduces every response to a synthetic, allowlisted fixture. Real runs are opt-in and
cost a little; the emulator runs are free. See docs/design.md, "Verification". The worker
routes are outside its reach (the platform speaks them only to workers); the SDK worker
test in `tests/sdk/` is their evidence.

## Running

```sh
# Against a running emulator (default http://localhost:8000):
uv run python -m conformance.run --target emulator [--scenario NAME ...] [--emulator-url URL]

# Against real Runpod. The key is read from the environment only and is never logged,
# printed or written.
RUNPOD_API_KEY=... CONFORMANCE_HANDLER_IMAGE=<published handler image> \
  uv run python -m conformance.run --target real [--scenario NAME ...] [--include-slow] [--include-gpu]

# After reviewing the raw fixtures by eye, copy them into fixtures/:
uv run python -m conformance.run --promote NAME ...
```

- Fixtures are written to `--raw-dir` (default `~/.cache/serverless-emulator/conformance-raw/`),
  which must be outside the checkout. `--promote` is the only code path that writes
  `fixtures/`, and only promotes fixtures recorded against real Runpod.
- `--promote NAME` accepts only scenario names, and the raw file's `scenario` must match.
- `redact_check` runs before every write, raw or promoted.
- Every created endpoint, then every created template, is deleted when a scenario ends,
  whether it passed, failed or was interrupted with Ctrl-C. A sweep then lists templates
  and endpoints and deletes untracked ones carrying a `conformance-<scenario>` name this
  run sent (exact names only, never by prefix alone), which covers a create whose id never arrived (a 2xx without an id, a timeout).
  Anything still left is printed as `CLEANUP FAILED, delete by hand: <kind> <synthetic
  name>: <reason>` (never a real id), the real ids are written to an owner-only
  `cleanup-failures-<time>.txt` in the raw dir whose path is printed, and the run exits
  non-zero.
- Without `--scenario`, the default selection excludes `run_retention` and `openai_vllm`.
  Those scenarios require `--include-slow` and `--include-gpu` respectively, even when
  explicitly named.

## Handler image

The CPU job scenarios use a worker image running `conformance/handler/handler.py` (the
public `runpod` SDK, pinned in the Dockerfile). The plain profile accepts
`{"mode": "echo" | "sleep" | "fail", "seconds": number, "value": any}`. Echo returns
`{"value": value}`, sleep sleeps and then echoes, and fail raises
`RuntimeError("conformance failure")`. Input without a `mode` reports field names and JSON
types up to two levels deep, with a null `value`.

The stream probes set `CONFORMANCE_PROFILE=stream` on the template. Input
`{"mode": "stream", "count": n, "seconds": s, "marker": str, "failAfter": k}` yields
synthetic chunks with ordinal `i` and the marker every `s` seconds. The optional
`failAfter` raises after that many yields. Other modes yield the plain handler's result
once. The aggregation trial also sets `RETURN_AGGREGATE_STREAM=1`.

`openai_shaped_worker` sets `CONFORMANCE_PROFILE=openai`. Input without a `mode` yields
one chat completion, aggregated, that carries the input's shape both as an extra
top-level `inputShape` field and as JSON message text. Input with a `mode` yields the
plain handler's result.

```sh
docker build -t conformance-handler:dev conformance/handler
```

Runpod pulls the image, so a live run needs it published; set its reference in
`CONFORMANCE_HANDLER_IMAGE`.

`openai_vllm` uses a separate worker image. Set `CONFORMANCE_VLLM_IMAGE` to a published
Runpod vLLM worker image for a real run. `CONFORMANCE_VLLM_MODEL` defaults to
`Qwen/Qwen2.5-0.5B-Instruct` and is passed to the template as `MODEL_NAME`. Before a live
run, verify the variable against the [vLLM worker environment variables](https://docs.runpod.io/serverless/vllm/environment-variables)
and confirm the chosen image serves the configured model name.

### LB handler image

The load-balanced (LB) scenarios use a separate HTTP and WebSocket worker,
`conformance/lb_handler/` (FastAPI and uvicorn, pinned in its Dockerfile). Its routes
answer with synthetic data only:

| Route | Answer |
|---|---|
| `GET <HEALTH_CHECK_PATH>` | 204 while initializing, then the ping status (200 `{"status": "healthy"}` by default) |
| `POST /control/ping-status?code=N` | sets the status later health checks answer with |
| any method `/echo[/...]` | what the worker received: method, raw path and query, query and header names, auth scheme, `x-conformance-probe` values, body length and SHA-256, worker marker |
| `GET /status/{code}` | that status |
| `GET /sleep?s=` | 200 after `s` seconds |
| `GET /slow-body?s=` | headers and a first line at once, the rest after `s` seconds |
| `GET /sse?n=&interval=` | `n` SSE events `interval` seconds apart, then `[DONE]` |
| `GET /big?mb=` | `mb` MiB of bytes |
| `POST /upload` | body length and SHA-256 |
| `GET /cookies`, `GET /gzip`, `GET /whoami` | two `Set-Cookie` headers; a gzip body; the worker marker |
| WebSocket `/ws` | echoes messages, selecting subprotocol `conformance.v1`; `?refuse=1` refuses, `?close=N` closes with code N after one echo |

Environment: `PORT` and `PORT_HEALTH` (both default 80; when they differ, the health port
serves only the health route), `HEALTH_CHECK_PATH` (default `/ping`), `INIT_SECONDS`
(health answers 204 for that long) and `DATA_PORT_DISABLED=1` (serve only the health
port).

```sh
docker build --platform linux/amd64 -t conformance-lb-handler:dev -f conformance/lb_handler/Dockerfile .
```

The build context is the repo root. Runpod pulls the image, so a live run needs it
published and anonymously pullable; set its reference in `CONFORMANCE_LB_HANDLER_IMAGE`.

## Fixtures

```json
{"scenario": "template_crud", "observedOn": "YYYY-MM-DD", "source": "public Runpod API",
 "steps": [{"label": "...", "method": "GET", "path": "/v2/templates/<id>", "status": 200,
            "contentType": "application/json", "body": {...}, "elapsedMs": 120,
            "timings": {"delayTime": 10, "executionTime": 5012}}],
 "observations": {"template defaults": {"resource": {...}}}}
```

- **Normalization is an allowlist.** Only property names from the spec's `Endpoint`,
  `Template`, `ErrorResponse`, `ConflictResponse`, `Pagination` and list schemas, plus the
  job API fields in the design's "Constraints and facts", survive; other keys are dropped
  and counted in `_droppedKeys`. Values become `<str>`, `<int>`, `<float>`, `<bool>` or
  `null`. A string keeps its value only if it is in its key's closed set (spec enums such
  as `type`, `flashboot`, `category`, `code`; job statuses for `status`; HTTP reason
  phrases for `title`). Lists keep every element. Ids the scenario created become `<id>`;
  URLs become `<base>/v2/<id>/...`. Other path segments become `<str>`.
- **List steps** keep only items the scenario created and mask `pagination`, so fixtures
  do not depend on what else is in the account.
- **`elapsedMs` and `timings`** are evidence for the probe and are ignored by comparisons.
  `timings` may include the request duration, job `delayTime`/`executionTime`, or time to
  headers and individual lines for an OpenAI capture. SSE fixtures retain the event
  framing, the `[DONE]` terminator and whether the capture was cut short. The allowlist
  also covers stream and OpenAI fields, preserving synthetic chunk ordinals and markers
  and masking generated text.
- **`observations`** are facts a scenario derived, for replacing the design's `assumed`
  values: numbers, booleans, `null` and `""` keep their values; other strings are masked
  as in steps.
- A status value outside its closed set is masked in the fixture and printed as a `note:`
  on the console, so the closed set can be extended.
- **Load-balanced steps** record response header names (never values) in `headerNames`,
  counts of `set-cookie` and `x-runpod-worker-id` in `headerCounts`, and `transport`
  (`dns`, `connect`, `timeout`, `protocol`) when no HTTP status arrived. A step that
  checks what the worker received records facts the scenario reduced the handler's echo
  to (booleans for path, query, header and body-hash matches, added header names, a
  worker ordinal) instead of the echo itself; these keep their values, as observations
  do. WebSocket steps record whether the handshake was accepted, its status, whether a
  subprotocol was selected, the type and length of each message, and the close code and
  side; `timings.messageMs` holds message arrival times.

## Checkpoints

Each scenario asserts only what holds on both targets whatever the unknowns turn out to
be: creates succeed, documented outcomes happen (a GET after DELETE is 404, a rule the
spec states is rejected with a 4xx, a failing handler ends `FAILED`), polls finish in
time. A failed checkpoint fails the scenario and no fixture is written. Anything the probe
is meant to discover (bound templates, defaults, the `/runsync` answer on `wait` expiry,
timeout precedence) is a recorded step or an observation, never a checkpoint. If a
spec-stated rule turns out not to be enforced live, the checkpoint fails with the step's
label; demote that step to a recorded-only step and record the finding in the design.

Polling is bounded (`ScenarioContext.poll`, 120 s by default; 900 s for a cold start).

## Scenarios

Management scenarios use `workers.max` 0, so no worker runs or bills. Job scenarios
create a CPU endpoint (`cpu3c`, 2 vCPU, `workers.max` 1, or 0 for the scenarios marked
free) from a template using `CONFORMANCE_HANDLER_IMAGE`; most first run one unrecorded echo job to wait out the
cold start. The live API answers any run or runsync for a `workers.max` 0 endpoint with a
409 `ENDPOINT_PAUSED` before validating the input (recorded by `health_shape`, and in the
closed `code` set), so scenarios that probe validation (`run_without_input`,
`run_oversized`) use `workers.max` 1 and checkpoint that the answer is not that pause.
Scenarios that need jobs to stay queued (`ttl_expiry_in_queue`, `purge_queue`) warm the
single worker, occupy it with a 90 s sleep job, then submit the queued jobs and cancel the
occupying job at the end. The timeout and ttl probes (`execution_timeout_then_retry`,
`endpoint_timeout_precedence`, `ttl_started_job`) run their trials one after another on
the single warmed worker. A timed-out job's handler may keep the worker busy, so after a
`TIMED_OUT` trial the next one first polls `/health` until no job is in progress and no
worker runs (or a worker is idle: `running` may count an idle warm worker), bounded by the
rest of the job's sleep plus 5 s (step `<trial> health after wait`, observation `worker
wait`); `delayTime` shows any queueing left. The two timeout scenarios set `idleTimeout`
120, above that wait, so the warmed worker does not scale down between trials (the
endpoint is deleted when the scenario ends, so the longer idle timeout bills nothing
extra), and each follow there also allows a cold start (900 s + 180 s). The first trial of
each timeout scenario uses the endpoint `timeout` sent at create; later trials follow a
PATCH, whose response and a GET are recorded (observation `endpoint timeout settings`),
but a warm worker that kept the old value would still look like that trial's limit. In
`execution_timeout_then_retry` that is the policy-only trial (endpoint PATCHed to 0, so a
`TIMED_OUT` there could be the stale 10 s endpoint limit); in `endpoint_timeout_precedence`
it is the endpoint 30000 / policy 10000 trial. The re-probe found that a timed-out job ends
`FAILED`, never `TIMED_OUT` (design, "Probed rules"), so these `TIMED_OUT` checks never
fired live: no `health after wait` step was recorded, the retry took the policy-only trial,
and the verdict booleans in the observations read `false`; the statuses and timings carry
the answers. The checks stay as recorded, since changing them would change the steps the
committed fixtures hold. Cleanup retries a DELETE once after a transport error (a server
may close the pooled connection after the 11 MB upload) before reporting it. Names are `conformance-<scenario>-<token>[-suffix]`, where `<token>` is a random hex
token chosen per scenario run (the real API reserves a deleted endpoint's name, so a repeated name
would fail the next run's create; fixtures mask names, so the token is never recorded);
inputs are synthetic.

| Scenario | Surface | `live_cost` |
|---|---|---|
| `template_crud` | management | free: workers.max 0, ~5 s wall clock |
| `endpoint_crud_queue` | management | free: workers.max 0, ~5 s wall clock |
| `management_errors` | management | free: workers.max 0, ~5 s wall clock |
| `management_rules` | management | free: workers.max 0, ~5 s wall clock |
| `endpoint_name_reserved` | management | free: workers.max 0, ~5 s wall clock |
| `cuda_patch_conflict` | management | free: GPU, workers.max 0 |
| `template_delete_bound` | management | free: workers.max 0, ~5 s wall clock |
| `run_status_lifecycle` | jobs | cold start (up to ~15 min wall clock, usually 1-3) + ~10 s CPU worker |
| `runsync_wait_expiry` | jobs | cold start + ~15 s CPU worker |
| `runsync_retention` | jobs | cold start + 70 s wait, ~5 s CPU worker |
| `ttl_expiry_in_queue` | jobs | cold start + ~30 s CPU worker, occupying job cancelled |
| `execution_timeout_then_retry` | jobs | cold start + ~40 s CPU worker if timeouts are enforced and stop the handler, up to ~3.5 min if not; `idleTimeout` 120 |
| `endpoint_timeout_precedence` | jobs | cold start + ~30-50 s CPU worker; `idleTimeout` 120 |
| `ttl_started_job` | jobs | cold start + ~30 s CPU worker, job cancelled |
| `cancel_in_progress` | jobs | cold start + ~15 s CPU worker |
| `cancel_completed` | jobs | cold start + ~5 s CPU worker |
| `retry_completed` | jobs | cold start + ~5 s CPU worker |
| `job_auth_forms` | jobs | free: no job runs, ~5 s |
| `missing_job_status` | jobs | free: no job runs, ~5 s |
| `run_without_input` | jobs | free if rejected: workers.max 1, no warm-up, no job runs, ~5 s |
| `run_oversized` | jobs | free if rejected: workers.max 1, no warm-up, 11 MB upload |
| `purge_queue` | jobs | cold start + ~15 s CPU worker, occupying job cancelled |
| `health_shape` | jobs | free: no job runs, ~5 s |
| `fail_status` | jobs | cold start + ~5 s CPU worker |
| `run_retention` (slow) | jobs | 31 min wall clock |
| `stream_lifecycle` | jobs | CPU cold start + ~10–30 s of worker time, including the occupying job |
| `stream_late_reader` | jobs | CPU cold start + ~15 s of worker time, including a 5 s wait |
| `stream_aggregate` | jobs | two CPU cold starts + ~20 s of worker time across both endpoints |
| `stream_failure_retry` | jobs | CPU cold start + ~10–30 s of worker time, longer if retry needs another cold start |
| `stream_cancel_timeout` | jobs | CPU cold start + ~10–35 s of worker time, depending on cancel and timeout |
| `stream_errors` | jobs | two CPU cold starts + ~20 s worker time, including a 12 s TTL wait |
| `openai_custom_worker` | jobs | CPU cold start + time for up to nine OpenAI calls (90 s capture budget each) |
| `openai_shaped_worker` | jobs | CPU cold start + time for up to nine OpenAI calls (90 s capture budget each) |
| `openai_vllm` (GPU opt-in) | jobs | one GPU, up to ~15 min for cold start and model download, plus short inference calls |

| Probe | Records |
|---|---|
| `stream_lifecycle` | Queued, active and completed JSON reads, with one-second polling and an immediate second reader on alternating active reads |
| `stream_late_reader` | Two reads starting five seconds after completion, with no earlier reads |
| `stream_aggregate` | `/status` and `/runsync` with aggregation on, and `/runsync` with it off |
| `stream_failure_retry` | Chunks around failure and retry, including ordinals seen before the retry becomes visible in status |
| `stream_cancel_timeout` | Reads around mid-stream cancellation and a job with a five-second execution limit |
| `stream_errors` | Reads for unknown, cross-endpoint, TTL-expired and completed non-generator jobs |
| `openai_custom_worker` | Chat with streaming omitted, false and true, completions, models, auth forms, and unknown and paused endpoints |
| `openai_shaped_worker` | The same calls on the openai profile, whose responses report the job input the route builds |
| `openai_vllm` | The same OpenAI calls on a vLLM worker, plus models readiness, unknown model, missing messages and disconnect after the first SSE event |

Native `/stream` responses are recorded as JSON polling steps, including array responses
and request duration. Reader observations include ordinals for each read and a comparison
for paired reads. A null observation means the response yielded no recognized chunk list
or the comparison was unavailable. The OpenAI probes bracket each captured request with
`/health` reads and record deltas for counters present in both responses. The disconnect
trial also samples health one and five seconds later.

### Load-balanced scenarios

The LB scenarios create `type: LOAD_BALANCER` CPU endpoints (`cpu3c`, 2 vCPU,
`REQUEST_COUNT` scaling, `PORT` and `PORT_HEALTH` 8000) running
`CONFORMANCE_LB_HANDLER_IMAGE`, and send requests to the endpoint's own host
(`https://<id>.api.runpod.ai`). They run only when named with `--scenario`, and the slow ones only with
`--include-slow`. Against `--target real` they use live hosts; the emulator replays the
HTTP scenarios offline (below):

```sh
RUNPOD_API_KEY=... CONFORMANCE_LB_HANDLER_IMAGE=ghcr.io/... \
  uv run python -m conformance.run --target real --scenario lb_crud --scenario lb_requests
```

Scenarios that need a worker first poll `GET /whoami` (unrecorded) until it answers 200,
for up to 15 minutes. Worker markers and `X-Runpod-Worker-Id` values stay in memory:
fixtures hold worker ordinals and header names only.

| Scenario | `live_cost` | Settles |
|---|---|---|
| `lb_crud` | free: workers.max 0, ~5 s wall clock | LB create and update rules, `requestUrls`, health URL from `HEALTH_CHECK_PATH`, LB defaults |
| `lb_requests` | LB cold start (up to ~15 min wall clock, usually 1-3) + ~1 min CPU worker | ingress auth forms, methods, raw path, repeated query and headers, status passthrough, response headers |
| `lb_health_url` | LB cold start (up to ~15 min wall clock, usually 1-3) + ~1 min CPU worker | whether `requestUrls.health` reaches the worker or the platform |
| `lb_kind_mismatch` | LB cold start (up to ~15 min wall clock, usually 1-3) + ~1 min CPU worker | queue routes on an LB endpoint; the LB host of a queue endpoint |
| `lb_paused` | free: workers.max 0, up to 30 s wall clock | what an LB endpoint with `workers.max` 0 answers |
| `lb_cold_start` | LB cold start + 1 min health polling | first-request latency; routing after the worker's health turns 503 |
| `lb_bad_gateway` | 1 CPU worker, 3 requests up to 150 s each | the answer when health passes but the data port is dead |
| `lb_stream` | LB cold start + 30 s streaming on 1 CPU worker | whether SSE and slow bodies are streamed or buffered |
| `lb_payload` | LB cold start + 151 MiB across 5 requests | request (known length, chunked) and response size limits |
| `lb_websocket` | LB cold start + 90 s idle on 1 CPU worker | upgrade, echo, subprotocol, refusal, close codes, idle survival |
| `lb_affinity` | 2 CPU workers + a 20 s busy-worker trial | soft and strict `X-Runpod-Worker-Id` routing, strict to a busy worker |
| `lb_no_workers` (slow) | 1 CPU worker that never turns healthy, up to 200 s wall clock | status, body and wait when no worker is ready |
| `lb_processing_timeout` (slow) | LB cold start (up to ~15 min wall clock, usually 1-3) + ~1 min CPU worker + up to ~16 min of held requests | endpoint `timeout` vs the documented 5.5 min limit; a body still sending |
| `lb_affinity_timeout` (slow) | LB cold start (up to ~15 min wall clock, usually 1-3) + ~1 min CPU worker + a 400 s busy-worker hold | how long strict affinity waits for a busy worker, and its answer |

## Management registry coverage

Steps that exercise each supported `management.*` registry row, as
`<scenario>:<step label>` for `Feature.fixture_steps` (Task 11). The prose-rule steps live
in the `management_rules` scenario, except `cuda-exclusive` on PATCH
(`cuda_patch_conflict`).

| Registry row | Step(s) |
|---|---|
| `management.templates.create` | `template_crud:create template` |
| `management.templates.get` | `template_crud:get template`, `template_crud:get template after delete` |
| `management.templates.list` | `template_crud:list templates` |
| `management.templates.update` | `template_crud:patch template name and env`, `template_crud:patch template entrypoint and cmd`, `template_crud:patch template args shell string`, `template_crud:patch template clear args` |
| `management.templates.delete` | `template_crud:delete template` |
| `management.endpoints.create` | `endpoint_crud_queue:create endpoint from template` |
| `management.endpoints.get` | `endpoint_crud_queue:get endpoint`, `endpoint_crud_queue:get endpoint after delete` |
| `management.endpoints.list` | `endpoint_crud_queue:list endpoints` |
| `management.endpoints.update` | `endpoint_crud_queue:patch endpoint name`, `endpoint_crud_queue:patch scaling to REQUEST_COUNT`, `endpoint_crud_queue:patch scaling back to QUEUE_DELAY` |
| `management.endpoints.delete` | `endpoint_crud_queue:delete endpoint` |
| `management.rule.compute-exactly-one` | `management_rules:rule compute-exactly-one: create with gpu and cpu`, `management_rules:rule compute-exactly-one: create with neither gpu nor cpu` |
| `management.rule.compute-family-immutable` | `management_rules:rule compute-family-immutable: patch cpu endpoint with gpu` |
| `management.rule.cuda-exclusive` | `management_rules:rule cuda-exclusive: create with allowedCudaVersions and minCudaVersion`, `cuda_patch_conflict:patch allowedCudaVersions without clearing minCudaVersion` |
| `management.rule.idle-timeout-request-count` | `management_rules:rule idle-timeout-request-count: create with idleTimeout on REQUEST_COUNT` |
| `management.rule.cpu-vcpu-power-of-two` | `management_rules:rule cpu-vcpu-power-of-two: create with vcpuCount 6` |
| `management.rule.mounts-one-kind` | `management_rules:rule mounts-one-kind: create with network and global volumes` |
| `management.rule.network-volumes-agree` | `management_rules:rule network-volumes-agree: create with disagreeing networkVolumes` |
| `management.rule.args-command-agree` | `management_rules:rule args-command-agree: create template with args disagreeing with cmd` |
| `management.rule.endpoint-name-reserved` | `endpoint_name_reserved:rule endpoint-name-reserved: create endpoint with a deleted endpoint's name` |

The probe removed two rows (design, "Probed rules"): `args-shape`, whose step
`management_rules:rule args-shape: create template with args of neither shape` is a 201
live and now evidence for `management.templates.create`, and `template-delete-bound`,
whose step `template_delete_bound:delete referenced source template while endpoint exists`
is a 204 live and evidence for `management.templates.delete`. The live API lists no bound
template, so `delete bound template while endpoint exists` never runs.

`tests/conformance/test_harness_offline.py::test_rule_steps_hit_their_rule` checks that
each rule step provokes that rule's 400 on the emulator, not some other rejection.

## Offline check against fixtures

`tests/conformance/test_fixtures.py` runs in CI with the rest of the tests. It replays
every management scenario that has a fixture on a fresh in-process emulator
(`conformance.compare.replay`) and requires `conformance.compare.compare` to find no
difference: the same steps in the same order, and per step the same method, normalized
path, status, content type and normalized body (list lengths and `_droppedKeys`
included). `elapsedMs`, `timings` and `observations` are not compared (the `createdAt`
observation differs and is inconclusive; design, "Probed rules").

Job fixtures replay the same way through `conformance.compare.replay_jobs`, offline and in
well under a second:

- The emulator runs under the manual clock. `run_scenario` gets `sleep` (advances the
  scheduler) and `clock` (the scheduler's virtual time), so scenario waits, poll intervals
  and poll deadlines cost no wall-clock time.
- `conformance.handler_behaviors.HandlerBehaviors` stands in for the handler image: `echo`
  completes after 1 ms, `sleep` runs for `seconds`, and `fail`, an unknown mode or a
  missing `input` fails after 1 ms (so the first poll sees `IN_PROGRESS`, as live). No behavior
  waits in the queue: the fixtures were recorded on a warmed worker. A job queues only
  behind a busy slot, including one a timed-out job still holds (up to 25 s), as live
  (`execution_timeout_then_retry: policy 10000 endpoint 0 status 1 IN_QUEUE`).
  It reads each endpoint's env as `worker_config` does: `CONFORMANCE_PROFILE=stream`
  yields `mode: "stream"` chunks `seconds` apart (anything else once),
  `CONFORMANCE_PROFILE=openai` yields `openai_handler`'s chat completion, and an endpoint
  with `MODEL_NAME` gets `conformance.vllm_behaviors`, a stand-in answering in the shapes
  `openai_vllm` recorded (not an emulated vLLM).
- `ClockedTarget` sends each `/runsync` on a worker thread and, while it has a waiter,
  advances the clock to the next due timer until the request answers (10 s wall bound).
  Every other request runs at fixed virtual time.
- `conformance.compare.compare_jobs` is `compare` with `_droppedKeys` removed from every
  body on both sides: live status and health bodies carry keys the design does not name,
  and the emulator does not invent them.

Every fixture scenario replays, the load-balanced WebSocket and affinity ones included.
The LB scenarios replay offline against the emulator with the conformance LB handler as the worker, on a scaled clock (`conformance/lb_replay.py`);
`requestUrls` is compared with the emulator's path prefix read as `<base>` (gap row in
`docs/design-load-balanced.md`). Four LB replay rules:

- **Worker ordinals.** `LB_WORKER_ORDINAL_EXEMPT` lists steps (`lb_affinity: whoami`,
  `whoami 2`-`6`, `soft to unknown`) whose integer `body.worker` is masked on both sides: the
  fixture records which ready worker unpinned traffic reached, and the emulator's choice
  differs (gap row "Which ready worker unpinned traffic reaches"). The ordinal must still be
  present and an integer.
- **Numeric facts.** `LB_NUMERIC_FACTS` names `observation:fact` values compared exactly
  (`lb_affinity` `workersSeen`, `workersDiscovered`); other observation numbers are not.
- **Hold barrier.** After starting a held request, `_strict_to_busy_worker` and
  `_discover_workers` call `Target.lb_hold_started(endpoint_id, worker_id)`. It does nothing on
  live and plain targets. On the replay target it polls the control API's `GET .../lb/workers`
  until that worker's `inFlight` is at least 1 (2 s wall-clock bound), so the next request is
  sent while the worker is busy.
- **Single-slot workers.** `LB_REPLAY_SINGLE_SLOT` (`lb_affinity`, `lb_affinity_timeout`)
  registers replay workers with `maxConcurrency` 1. That the live workers served one request
  at a time is **inferred** from the probe (`strictEndedBeforeHold: false`), not observed.

The exemptions are in `tests/conformance/test_fixtures.py`
(`test_exemptions_are_live` checks each still names a fixture step); a new one needs Brian's
approval. `JOB_STEP_EXEMPT` removes these steps from both sides, each a known gap in
docs/design.md:

- `run_without_input:runsync without input`: live answered `IN_PROGRESS` after a cold
  start; the emulator has none.
- `stream_cancel_timeout`: `timeout trial reader A read 3`–`9` and `timeout trial status
  3`–`9`: live let the stream run past its 5 s limit ("Timeout enforcement on a streaming
  job").
- `stream_lifecycle`: the six reads from `lifecycle reader A read 1` to `lifecycle reader B
  read 2`: live held the slot about 10 s after a cancel, once ("Slot after a cancel").
- `openai_vllm:create endpoint` and `create paused endpoint`: live set a masked
  `gpu.minCudaVersion` ("A CUDA floor on GPU endpoints from a template").

The Task 11 re-probe removed the others: `execution_timeout_then_retry` and
`endpoint_timeout_precedence` were re-recorded and replay since the emulator was changed to
what live showed (a timeout ends `FAILED`, the next job waits for the timed-out job's
worker, a retried attempt's `delayTime` counts from the original submission); the
`endpoint_name_reserved` fixture covers `management.rule.endpoint-name-reserved`; and
`jobs.policy.executionTimeout` cites the new fixtures.

It also checks that every supported `management.*` and `jobs.*` registry row cites
fixture steps that exist, are not exempt, and replay cleanly.

## Assumed values observed

Observations that settle the `assumed` values in the design's mapping tables (the values
they settled on are in the design's mapping tables and "Probed rules"):

| Assumed value (design) | Scenario: observation |
|---|---|
| Template defaults: `args` `""`, `disk` 50, `mounts` `{}`, `ports` `[]`, `env` `{}`, `registry` `null`, `entrypoint`/`cmd` `[]` | `template_crud: template defaults` |
| `entrypoint`/`cmd` encoding into `args` (compact JSON object) | `template_crud: command encoding` |
| Shell-string `args` split into `cmd` | `template_crud: shell args` |
| Cleared `args` shows `""`, `[]`, `[]` | `template_crud: cleared args` |
| Endpoint defaults: `disk` 20, `args` `""`, `ports` `[]`, `env` `{}`, `registry` `null`, `dataCenterIds` `[]`, `createdAt` second precision | `endpoint_crud_queue: minimal endpoint` (no template), `endpoint_crud_queue: endpoint from template` |
| CPU memory per vCPU (`cpu3c` 2 vCPU; `cpu5c` 4 vCPU, where docs and spec disagree) | `endpoint_crud_queue: endpoint from template`, `endpoint_crud_queue: minimal endpoint` (`cpu[].memory`) |
| Stored `idleTimeout` hidden under `REQUEST_COUNT` and shown again under `QUEUE_DELAY` | `endpoint_crud_queue: idleTimeout under REQUEST_COUNT`, `idleTimeout back under QUEUE_DELAY` |
| A bound template is created per endpoint and listed in `GET /v2/templates` | `template_delete_bound: templates after endpoint a`, `templates after endpoint b`, `endpoint from template` |
| Bound template name follows an endpoint rename | `template_delete_bound: after rename` |
| Deleting the endpoint deletes its bound template, not the source template | `template_delete_bound: after endpoint deletes`; steps `delete bound template while endpoint exists`, `delete referenced source template while endpoint exists` |
| CUDA fields after clearing `minCudaVersion` | `cuda_patch_conflict: after clearing minCudaVersion` |

Bound-template discovery diffs `GET /v2/templates` before and after each endpoint create.
Only new templates whose name contains the endpoint's name or id are tracked (and deleted
at cleanup), so a template created meanwhile by someone else is never touched; the count
of all new templates is recorded either way.

## Unverified item → scenario map

Each row's verdict (settled or inconclusive) is in the design's "Probed rules".

| Unverified item (design) | Scenario(s) |
|---|---|
| `/runsync` response when `wait` expires | `runsync_wait_expiry` |
| completeness of status list | all job scenarios (union of observed statuses) |
| response after retention / ttl expiry | `runsync_retention`, `run_retention`, `ttl_expiry_in_queue` (queued job) |
| does ttl remove a started job | `ttl_started_job` — `policy.ttl` 20000 on a 60 s job that must be `IN_PROGRESS` before 20 s (else observation `inconclusive`); steps `status at 30 s` (404 live) and `cancel job` (404). On a warm worker the job starts at once, so submission and start nearly coincide and the ttl origin stays open; settling it would need a job queued ~15 s first (not done) |
| bare key vs `Bearer` on job API | `job_auth_forms` |
| execution timeout enforced at all | `execution_timeout_then_retry` — 60 s jobs against endpoint `timeout` 10000 alone (set at create), then `policy.executionTimeout` 10000 alone (endpoint PATCHed to 0); observation `execution timeout enforcement` (live: both `FAILED`, so its `…TimedOut` booleans read `false`) |
| endpoint timeout vs `policy.executionTimeout` | `endpoint_timeout_precedence`, read with `execution_timeout_then_retry` (table below) |
| deadlines on retry (origin, reset or not) | `execution_timeout_then_retry` — `POST /retry` without a body on a `TIMED_OUT` job (the policy-only one if it timed out, else the endpoint-only one after PATCHing the endpoint back to 10000); steps `after retry status N` until a non-terminal status shows (up to 15 s; the first polls may still show the first attempt's `TIMED_OUT`), then `retry attempt status N` to a terminal status; `delayTime`/`executionTime` per attempt and the steps' `elapsedMs` (observation `retry after timeout`: `nonTerminalSeenAfterRetry` false means `retryAttempt` may still be the first attempt's; `timedOutJobFound` false means no trial answered `TIMED_OUT`, so the retry took the policy-only trial — live, that trial had timed out and ended `FAILED`, so the retry still met a timed-out job) |
| error bodies for invalid job requests | `run_without_input`, `run_oversized` (both on `workers.max` 1), `missing_job_status`, `cancel_completed`, `retry_completed` |
| run on a paused (`workers.max` 0) endpoint: 409 `ENDPOINT_PAUSED` | `health_shape:run on a paused endpoint` |

`endpoint_timeout_precedence` reads its trials' final statuses (both jobs sleep 20 s) as
below (observation `timeout precedence`). Its two trials cannot tell "longer wins" from
"no limit enforced"; `execution_timeout_then_retry: execution timeout enforcement` (60 s
jobs, one 10 s limit each) settles that:

| Rule | endpoint 10000, policy 30000 | endpoint 30000, policy 10000 | enforcement trials (policy alone, endpoint alone) |
|---|---|---|---|
| job policy wins | COMPLETED | TIMED_OUT | TIMED_OUT, TIMED_OUT |
| endpoint wins | TIMED_OUT | COMPLETED | TIMED_OUT, TIMED_OUT |
| shorter wins | TIMED_OUT | TIMED_OUT | TIMED_OUT, TIMED_OUT |
| longer wins | COMPLETED | COMPLETED | TIMED_OUT, TIMED_OUT |
| no limit enforced | COMPLETED | COMPLETED | COMPLETED, COMPLETED |

A mix (one enforcement trial `TIMED_OUT`, the other `COMPLETED`) means only that source
of the limit is enforced; read the precedence trials with that in mind. The `executionTime`
of a `TIMED_OUT` trial (about 10000) shows which limit cut it.

Live, a timeout ended `FAILED`, not `TIMED_OUT`, so read `FAILED` with `executionTime` near
the limit for `TIMED_OUT` above. The re-probe answered COMPLETED / FAILED and FAILED,
FAILED: job policy wins (design, "Probed rules"); the observation's booleans, which key on
`TIMED_OUT`, all read `false`.

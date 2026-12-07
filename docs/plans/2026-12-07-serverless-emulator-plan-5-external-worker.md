# Serverless emulator, Plan 5: run the developer's own worker against the emulator

**Goal:** A developer points their unmodified queue-based worker (built on the `runpod`
Python SDK) at the emulator with environment variables, wherever it runs (a local
process, `docker run` of their production image, a GPU pod), and jobs submitted through
the job API are executed by that worker. Scripted behaviors keep working beside it, for
failure injection.

**Spec:** `docs/design.md`, "Architecture and extension points" (the worker seam),
"Job API", "Scripting and test clock" and "Verification". Global constraints from Plan 2
apply (public-information rule, `uv`, ruff/ty/pytest green at every commit, conventional
commits, explicit staging, no new suppressions without a reason). A rule this plan
invents is marked **assumed** here and in the README.

**Evidence:** the worker side of the protocol is not in Runpod's docs, and the
conformance harness cannot observe it: the platform speaks it only to the worker. The
only public source is the `runpod` SDK's worker code, allowed under the
public-information rule. This plan pins the SDK version in `uv.lock` (2.4.1 today; the
wheel on PyPI) and cites file and function for each rule. Fidelity is therefore "the
pinned SDK worker runs correctly against the emulator", not "matches what was observed
live". This is a deliberate exception to design goal 5, stated in the README, and the
SDK worker test (Task 5) is its gate.

**Scope:** queue-based endpoints only. Load-balanced endpoints use a different model (the
worker is an HTTP server on `PORT` with a `/ping` health check, and the platform forwards
requests to it); the emulator's analogue is a reverse proxy, which lands with
load-balanced support behind the endpoint-kind seam. See "Out of scope".

## The protocol, as the pinned SDK speaks it

All URLs come from environment variables read at import. In the take URL, `$ID` is
replaced by the worker id (`RUNPOD_POD_ID`, or a random uuid); in the result URLs,
`$RUNPOD_POD_ID` is replaced by the worker id at import and `$ID` by the job id per
request (`worker_state.py`, `rp_job.py`, `rp_http.py`). Every request carries
`Authorization: <key>`, bare, where the key is the default profile's from
`~/.runpod/config.toml` **if that file exists**, else `RUNPOD_AI_API_KEY`
(`http_client.py: get_auth_header`).

| Env var | Request | SDK expectation |
| --- | --- | --- |
| `RUNPOD_WEBHOOK_GET_JOB` | `GET <url>&job_in_progress=0\|1`; when it wants more than one job, `/job-take/` → `/job-take-batch/` plus `&batch_size=n` (`rp_job.py: _job_get_url, get_job`) | `204` or empty: no job. `200 application/json`: `{"id", "input"}` (single) or a list of them (batch). `400` is treated as "no job"; `429` backs off; other errors raise and are retried. The URL must already contain `?` and `/job-take/`. Fetcher timeout 90 s (`rp_scale.py`). |
| (derived) | `GET` the take URL with `/job-take/` → `/job-stop/` (`rp_job.py: get_stop_signals`) | Long poll. `204`: nothing. `200 application/json` `{"jobsToStop": [ids]}`: the SDK cancels the matching in-progress asyncio task; ids with no registered task are dropped (`rp_scale.py: stop_job`). |
| `RUNPOD_WEBHOOK_POST_STREAM` | `POST <url>&isStream=false`: the raw body is UTF-8 JSON under a form content type, with `X-Request-ID` (`rp_http.py: _transmit`) | One request per successful yield: `{"output": chunk}`. Retried on connection errors, so a chunk can arrive twice; there is no sequence number. |
| `RUNPOD_WEBHOOK_POST_OUTPUT` | `POST <url>&isStream=true\|false`, same encoding | The attempt's end. Plain handler (`isStream=false`): `{"output": ...}`, possibly with a truthy `error` of any type, or `{"error": ...}` alone, or `{"stopPod": true}` alone; a handler exception is `{"error": "<JSON-encoded object>"}` (`rp_job.py: run_job`). Generator (`isStream=true`): `{"output": []}` or the aggregate; an exception or a yielded dict with a truthy `error` ends it with `{"error": ...}` after the chunks already posted (`rp_job.py: handle_job, run_job_generator`). A serialization failure posts an `error`. HTTP errors are logged and swallowed (`rp_http.py: _handle_result`). |
| `RUNPOD_WEBHOOK_PING` | `GET` from a separate process | Sent only when the ping URL, `RUNPOD_AI_API_KEY` and `RUNPOD_POD_ID` are all set (`rp_ping.py`). |

On a prestart-hook failure the SDK fails the jobs it holds or makes one fresh single take
(10 s deadline) to fail, posts `{"error": ...}`, and exits (`rp_scale.py:
_claim_one_job_to_fail, _report_prestart_failure`). With `RUNPOD_ENDPOINT_ID` and the take
URL set, the SDK runs startup fitness checks, which `RUNPOD_SKIP_AUTO_SYSTEM_CHECKS` and
`RUNPOD_SKIP_GPU_CHECK` disable (`_health/__init__.py`, `_health/fitness.py`).

## Design decisions

1. **An external worker is a behavior, not an endpoint mode.** `Behavior` gains
   `worker: Literal["scripted", "external"] = "scripted"` (added, never repurposed; the
   design reserves this slot for a worker-image reference). The existing selector binds a
   behavior to each attempt (`jobs/behaviors.py`), so:
   - `PUT .../default-behavior {"worker": "external"}` sends every job to the developer's
     worker;
   - queued and retry behaviors still script individual attempts, so a test can fail
     attempt 1 with a scripted behavior and let the real worker run the retry.
   With `worker: "external"`, a non-default `executionMs`, `outcome`, `output`, `error`,
   `stream` or `returnAggregateStream` is a 422: the worker decides them. Comparing
   against defaults (not presence) keeps a behavior read back from the control API valid
   to resubmit. `queueDelayMs` still applies before the job becomes takeable.
2. **Handlers see the public job id.** The take response's `id` is the job id a client
   sees, as handlers rely on it in production. Retry keeps that id (design, "retry"), so
   the emulator attributes a result post to the live attempt held by the posting worker
   id, and ignores posts for a job with no live attempt held by that worker. **Known
   gap:** if the same worker process takes a retry while a stopped earlier attempt of
   that job is still running (a synchronous handler ignores task cancellation), the old
   attempt's late result is attributed to the new one. The wire carries nothing that
   distinguishes them; the README states it.
3. **The scheduler gains an external path beside `Worker.execute`.** `ScriptedWorker`
   and `Execution` are unchanged. Every external transition is atomic under the existing
   lock, with the existing timer settlement before and after:
   - **Claiming.** Scripted and external ready jobs are separate FIFO sets that share the
     endpoint's slots. `_claim` starts the oldest ready scripted job as today and never
     an external one; a take claims external ready jobs, oldest first. Take waiters are
     woken by readiness, slot release and capacity changes (endpoint update), and
     recheck eligibility atomically.
   - **`take(endpoint_id, worker_id, n)`** claims up to `min(n, free slots)` jobs
     (`batch_size` a positive integer, **assumed**; implementation dropped the planned cap
     of 100, since the SDK reads the 400 as "no job" and asks again at once), moves them to `IN_PROGRESS`, starts
     their execution-timeout timers, and records the worker id. The ttl timer starts at
     enqueue. `job_in_progress` is ignored.
   - **`post_chunk`** appends to the stream buffer Plan 4's `/stream` and OpenAI relay
     read, and wakes their waiters.
   - **`post_result`** ends the attempt per decision 4. The first result wins; later
     ones, and posts for an attempt that has ended, are ignored.
4. **Result mapping.** A result with a truthy `error` ends the attempt `FAILED` with that
   error as a string (`str` values as they are, others JSON-encoded); its `output`, if
   any, is kept in the control API's record but not shown in the status body, which has no
   `output` for `FAILED`. Otherwise `COMPLETED` with `output` (which may be `null`). A
   `stopPod`-only body ends nothing: on a live attempt it is ignored until a real result
   arrives, and after a stop it is stale. Chunks already posted stay readable whatever
   the outcome. (**assumed**, from the SDK's envelopes.)
5. **Slots release when the attempt ends.** An external attempt ended by result, cancel,
   execution timeout or ttl frees its slot at once; the scripted timeout's RELEASE hold
   (`scheduler.py`, `TIMEOUT`) does not apply, since the SDK sends no acknowledgement
   of a stop and the emulator cannot know when the handler stops. A worker that vanishes
   mid-job leaves the attempt to its execution timeout or ttl. `health` counts busy slots,
   so one SDK process running a batch counts as several running workers. (**assumed**;
   README states the difference from scripted jobs.)
6. **Cancel and timeout reach the worker through the stop channel.** When an external
   attempt ends by cancel, execution timeout or ttl, its job id is queued for the worker
   that took it and delivered on that worker's next stop poll. Delivery is best effort,
   as it is in the SDK (decision table). Job state follows the existing rules at once.
   If the same worker takes the job again, `_claim` drops a stop still queued for the
   earlier attempt. `_requeue_stops` returns undelivered batches to the front of the
   worker's queue and discards obsolete signals.
7. **Polls run on wall-clock time; job time stays on the emulator clock.** Take and stop
   polls are transport: each holds up to 20 s of wall-clock time (**assumed**, below the
   SDK's 90 s timeout; configurable for tests) and answers `204`, whatever the clock mode.
   Poll waiters are event-loop deadlines, never scheduler timers, and are invisible to
   `advance_if_waiting` and `pendingRunsync`. Queue delays, execution timeouts and ttl
   stay on the emulator clock: under the manual clock a running external job times out
   only when the test advances.
8. **A claim is delivered or returned.** A take that claims jobs for a request whose
   client has disconnected returns them to the front of the external ready set, as
   Plan 4 returns an undelivered `/stream` claim. Stop signals are dequeued only for a
   live poll the same way. Once the response is written the jobs are taken. This covers
   the SDK cancelling an outstanding take on prestart failure.
9. **Routes, auth and limits.** Worker routes live on the API port, not the control port,
   because workers may run in other containers or on remote machines: under
   `/_worker/v1/{endpointId}/` (`job-take/{workerId}`, `job-take-batch/{workerId}`,
   `job-stop/{workerId}`, `job-stream/{workerId}/{jobId}`, `job-done/{workerId}/{jobId}`).
   They take the job API's bare-key auth, so `EMULATOR_API_KEY` protects them, and
   anyone holding it can act as a worker (README). Responses, all **assumed**:
   - take and stop on an unknown or deleted endpoint hold for the poll wait and answer
     `204`, because the SDK retries a `404` with no delay; `reset`, shutdown and endpoint
     deletion end pending polls with `204`;
   - authenticated result posts within the body limit answer `200`, including for unknown
     jobs and endpoints and stale attempts, since the SDK swallows errors anyway;
   - result bodies are parsed as JSON whatever the content type, up to 32 MiB, above the
     SDK's advisory 20 MB return limit (`rp_tips.py`); a larger body answers `413` and
     ends the live attempt `FAILED` with an emulator error, so it does not hang until the
     timeout.
10. **Launching the worker.** No discovery endpoint: the URLs are fixed given the API
    origin, endpoint id and key, which the launcher already knows. The README gives the
    recipe and the Testcontainers module builds it:
    `worker_env(endpoint_id, api_origin=None)` returns `RUNPOD_WEBHOOK_GET_JOB`,
    `RUNPOD_WEBHOOK_POST_OUTPUT`, `RUNPOD_WEBHOOK_POST_STREAM` (each with a placeholder
    `?w=1` query, since the SDK appends `&...`), `RUNPOD_AI_API_KEY` and
    `RUNPOD_ENDPOINT_ID`, plus `RUNPOD_WEBHOOK_PING=""` to clear the inherited URL and a
    fresh `uuid4` string in `RUNPOD_POD_ID` per call. `api_origin` overrides the host for a
    worker in another container (e.g. `http://host.docker.internal:<port>`). Run
    the worker without `~/.runpod/config.toml` (a container, or `HOME` pointed at an
    empty directory): otherwise the SDK sends that profile's real key to the emulator.

    Implementation finding: `runpod` 2.4.1's `worker_state.py` uses an empty
    `RUNPOD_POD_ID` verbatim as the worker id, leaving an empty URL segment.
11. **Observability.** The control API's job record gains the worker id holding the
    current attempt and the normalized result of decision 4. Raw callback bodies and
    per-attempt history are not stored. Worker error strings can carry tracebacks and
    logs, and are shown as the worker sent them.
12. **No registry rows.** The registry drives strict mode, the client-facing
    compatibility matrix and live-fixture coverage; worker routes take part in none of
    them. Adding a `worker` surface would mean changing the coverage invariant in
    `tests/conformance/test_fixtures.py: test_supported_features_have_fixture_steps` to
    point at SDK tests it cannot verify ran. Instead, the README documents the worker
    protocol and its evidence, and Task 5's test asserts each route was exercised.

## Tasks

Each task's tests land with it.

### Task 1: the behavior field (`jobs/model.py`, control API)

- `worker` per decision 1.
- Tests: default unchanged; round-trips through default, queued and retry behaviors,
  including resubmitting what the control API returns; each conflicting non-default
  field is a 422.

### Task 2: scheduler (`jobs/scheduler.py`)

- Decisions 2–8: separate ready sets sharing slots, `take`, `post_chunk`, `post_result`,
  per-worker stop queues, immediate slot release, poll waiters on event-loop deadlines,
  claim return on disconnect.
- Tests with the manual clock and `workers.max=1` unless stated: mixed scripted and
  external jobs each reach their own executor in order, neither blocking the other
  beyond the shared slot; a take respects free slots, and a batch take with two free slots
  returns both jobs; `queueDelayMs` gates takeability; a slot freed by result, cancel,
  timeout or ttl lets the next job be taken without a second advance; result versus
  timeout at one instant; error mapping (string, object, with `output`, `stopPod` only);
  first result wins; posts after cancel, timeout or for another worker are ignored;
  chunks reach `/stream` and the OpenAI relay and survive a failure; cancel and timeout
  each queue one stop signal for the taking worker; a claim on a disconnected take is
  returned; endpoint deletion, `reset` and shutdown end polls with `204`; poll waiters
  never count in `pendingRunsync`.

### Task 3: worker routes (`worker/routes.py`, new; `app.py`)

- Routes, auth and limits per decision 9, on the API port.
- Tests over HTTP: single and batch take shapes; an empty take answers `204` after a
  short test wait; `batch_size` bounds; form-content JSON bodies; the stop poll answers a
  cancel; auth forms and `EMULATOR_API_KEY`; unknown endpoint polls answer `204`; a
  result between 10 MiB and 32 MiB is accepted and one above answers `413` and fails the
  job.

### Task 4: observability and the Testcontainers helper

- Decision 11's job-record fields.
- `clients/python`: `worker_env` per decision 10, built from `management_url` (the API
  port, never the control port) and the container's key.
- Tests: the URLs contain `/job-take/` and `?` and target the API port when API and
  control map to different host ports; `api_origin` overrides the host.

### Task 5: SDK worker test (`tests/sdk/`)

- Runs real workers from the pinned SDK in subprocesses, with `worker_env`, `HOME` set
  to an empty temporary directory, `RUNPOD_SKIP_AUTO_SYSTEM_CHECKS=1` and
  `RUNPOD_SKIP_GPU_CHECK=1` for a hermetic run, and outbound network blocked except to
  the emulator as the existing smoke test does. Handlers:
  - a plain return, read through `/run` + `/status` and through `/runsync`;
  - a returned `{"error": ...}` and a raised exception;
  - a generator with and without `return_aggregate_stream`, read through `/stream`; one
    that fails after a chunk; one yielding chat-completion chunks through the OpenAI
    route;
  - an async handler that sleeps until stopped: cancel and an execution timeout each
    reach it via `/job-stop/`, while a second job in the same batch continues;
  - a concurrency modifier of 2 with two prequeued jobs: one batch take carries both;
  - a failing prestart hook: the queued job ends `FAILED` with the startup error;
  - a scripted `FAILED` first attempt followed by a retry the worker completes.
- Each case asserts what a client sees and, through the control API's job records,
  which worker took the attempt. A final assertion checks that every worker route in
  decision 9 was hit at least once during the module.
- Real time: handlers sleep in wall-clock time, so these tests use the real clock with
  short durations, and the manual clock only for timeout and queue-delay cases. No
  assertion depends on wall-clock values beyond generous upper bounds.

### Task 6: docs

- `docs/design.md`: the worker seam row gains the external path; "Scripting and test
  clock" gains the `worker` field; "Verification" gains the SDK worker test as the
  evidence for worker routes and states the exception to goal 5; "Non-goals (v1)"
  rewords "Running real worker code or models" to say the emulator never runs them
  itself; "Later" keeps the container-backed worker (the emulator launching the image
  itself) and adds the load-balanced reverse proxy.
- `README.md`: a "Running your own worker" section: the env recipe and `worker_env`, a
  `docker run` example with `host.docker.internal`, the credential-file warning, the
  manual-clock and slot-release differences, the known gap of decision 2, the trust
  model of decision 9, and the evidence statement.

## Out of scope

- Load-balanced endpoints and their reverse proxy (with load-balanced support).
- The emulator launching the worker image itself (the container-backed worker in
  "Later"); this plan only serves a worker the developer starts.
- Heartbeat pings, `stopPod`/`refresh_worker` effects (the developer restarts their
  worker), FlashBoot, and workers not built on the `runpod` SDK (they work if they speak
  the protocol above, without a guarantee).
- Public Batch Jobs: `job-take-batch` is the transport the SDK uses for concurrency.
- Speeding up the developer's handler: its real duration is real.

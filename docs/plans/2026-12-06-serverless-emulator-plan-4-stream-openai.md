# Serverless emulator, Plan 4: implement `/stream` and the OpenAI-compatible route

**Goal:** The emulator serves `GET /v2/{id}/stream/{jobId}` and `/v2/{id}/openai/v1/...` as
probed live on 2026-12-06, scripted through the existing behavior API, and the nine probe
fixtures replay on it.

**Spec:** `docs/design.md`, "Probed rules" → "`/stream` and the OpenAI route" (the rules
this plan implements; cited below as **R**), "Scripting and test clock" and
"Verification". Global constraints from Plan 2 apply (public-information rule, `uv`,
ruff/ty/pytest green at every commit, conventional commits, explicit staging, no new
suppressions without a reason). Where this plan and **R** disagree, **R** wins. Labels
carry through: a rule **R** marks **inferred** or **not settled** stays so here, and a
rule this plan invents is marked **assumed** here, in **R**, and on its registry row.

**Evidence:** the raw fixtures from the Plan 3 run (`stream_lifecycle`, `stream_late_reader`,
`stream_aggregate`, `stream_failure_retry`, `stream_cancel_timeout`, `stream_errors`,
`openai_custom_worker`, `openai_shaped_worker`, `openai_vllm`) in
`~/conformance-raw/stream`, promoted in Task 7. Read the relevant raw fixture before
designing each replay stand-in: step order and read grouping are what replay compares.

## Design decisions

1. **Streaming is a behavior, not a worker.** `Behavior` gains two fields (added, nothing
   repurposed):
   - `stream: list[JsonValue] | None = None`: the attempt's yields, in order. When set,
     the job is a streaming job; `[]` is a streaming job with no yields. Chunk `k` of
     `n` is due at `start + round((k + 1) * executionMs / n)`, so the last is due as the
     attempt ends, like a handler that sleeps and then yields. With `outcome` `FAILED`,
     all chunks are yielded and the failure follows at `executionMs` (to fail after `k`
     yields, script `k` chunks).
   - `returnAggregateStream: bool = False`: with `stream` set, the final `output` is `[]`
     when false and the list of chunks when true (**R**, "Final output"). Setting
     `output` together with `stream` is a 422 at the control API: the output is derived.
   An attempt ended early (cancel, execution timeout, ttl) keeps only the chunks already
   yielded.
2. **One cursor per job, claimed atomically.** The scheduler keeps each job's yielded
   chunks and one read cursor. A `/stream` read claims everything past the cursor and
   samples the job status in one step under the scheduler lock (**R**, "One shared
   cursor"). If the reader's request is gone by the time its claim would be delivered,
   the claim is returned to the cursor, so a disconnect never eats chunks (**assumed**).
   Retry clears chunks and cursor (**R**, "Retry", **assumed** for unread chunks). The
   OpenAI relay keeps its own position and never moves the `/stream` cursor.
3. **Typed waiters.** Today every job waiter receives one broadcast terminal body. Waiters
   gain a kind: `RUNSYNC` (unchanged), `STREAM_READ` (woken by a chunk or the end; claims
   per decision 2 when woken; deadline `STREAM_READ_WAIT_MS = 10_000`, an observed value,
   not a contract, **R** "Reads wait") and `OPENAI` (woken by every chunk and the end;
   reads from its own position). `pendingRunsync` on the control clock keeps counting
   `RUNSYNC` waiters only; a new `pendingWaiters` count may be added if the replay driver
   needs it.
4. **Same-instant ordering.** At one instant: cancel requests that took the lock first
   win (unchanged); then `CHUNK` timers in chunk order, each waking its readers, who
   claim and sample status **before** `FINISH` or `TIMEOUT` fires; then `FINISH`, then
   `TIMEOUT`, then read-deadline expiry, then ttl (keep the existing order for the
   existing kinds). Evidence for the chunk-before-finish rule: the read woken by the
   last chunk answered `IN_PROGRESS` with it, and the `/status` right after answered
   `COMPLETED` (`stream_lifecycle: lifecycle reader B read 2`, `lifecycle status 4`).
   A `CHUNK` timer is live only while its attempt is `IN_PROGRESS`, like `FINISH`.
5. **Waiter endings.** Each removal path resolves `STREAM_READ` and `OPENAI` waiters with
   a typed result: job terminal → read answers status and remaining chunks; read
   deadline → `{status, stream: []}`; ttl, purge, retention → read answers 404 (as
   `/status` does after removal); endpoint deleted → 404; `reset` and shutdown → the
   existing behavior for `/runsync`. For an OpenAI streaming response already past its
   headers, every non-terminal ending just closes the stream.
6. **The OpenAI route is a job submission plus a relay.** It reuses the job API's auth,
   endpoint lookup and pause check, and its bounded body reading, then submits
   `{"openai_route": "/v1/<route>", "openai_input": <body>}` through the normal scheduler
   (scripted behaviors and the input log apply). `openai_input` is the request body
   exactly as sent, never passed through job-envelope validation; `GET models` sends
   `{}`. Bodies: malformed JSON, non-object JSON and an empty `POST` get the statuses
   `/run` gives for the same bodies (**assumed**: not probed on this route); the job
   API's 10 MB limit applies (**assumed**). Then (**R**, the OpenAI bullets):
   - non-streaming (`stream` absent or anything but `true`; **assumed** for non-boolean
     values): wait for the job to end; if it `COMPLETED` and its first chunk is a JSON
     object, answer 200 `application/json` with that chunk (first-chunk selection
     **assumed**); otherwise 502 `text/html` with a short page;
   - streaming (`stream: true`): answer 200 `text/event-stream` (headers sent at once,
     **assumed**); write each chunk as it is yielded: a string verbatim (**inferred**),
     anything else as one `data: {"error": {"message": ..., "type": ...}}` event, after
     which the response ends (**assumed** for non-object values and for ending); end when
     the job is terminal and every chunk is written.
   A client disconnect never cancels the job. There is no route-level wait limit: the
   job's own execution timeout and ttl end it (**assumed**). Other paths under
   `/v2/{id}/openai/` are a registry row, `unsupported` and blocking (501).
7. **Unscripted calls.** Without a script, a job echoes its input with no stream, so a
   non-streaming call answers 502 and a streaming call answers 200 with no events, as the
   custom worker did live (`openai_custom_worker: chat stream omitted`, `chat stream
   true`). The README shows the behavior that makes each answer.
8. **`FAILED` carries `error`.** `status_body` adds a string `error` to `FAILED`: the
   scripted `error`, or the emulator's own text when the behavior gives none or the job
   timed out (**R**, "`FAILED` carries `error`"; the live text was masked). Older
   fixtures recorded before `error` was in the harness allowlist show it only as a
   dropped key, so `compare_jobs` treats a key the emulator sends but the fixture lacks
   as matching when the fixture's body dropped at least that many keys (document this
   next to `_strip_dropped`). Re-recording those fixtures is the alternative if review
   prefers it.

## Tasks

Each task's tests land with it. Registry rows switch to `supported` only in Task 7,
together with the promoted fixtures their `fixture_steps` cite, so every commit stays green.

### Task 1: behavior fields (`jobs/model.py`, `jobs/worker.py`)

- Add `stream` and `returnAggregateStream` per decision 1, with the finiteness check
  extended to `stream` and the `output`-with-`stream` conflict as a validation error.
  `Execution` carries the chunks; timing stays the scheduler's.
- `FAILED` `error` per decision 8 (`status_body`, `compare_jobs`).
- Tests: defaults unchanged; the new fields round-trip through the control API; the
  conflict and non-finite values are 422; `[]` is accepted; `FAILED` bodies carry
  `error` for a scripted failure and a timeout.

### Task 2: scheduler (`jobs/scheduler.py`)

- `CHUNK` timers, the per-job buffer and cursor, typed waiters, ordering and endings per
  decisions 2–5. Retry clears the buffer and cursor before the new attempt.
- `read_stream(endpoint_id, job_id)`: 400 for an id the emulator never issued and 404
  for a removed job (both as `status`), and 404 for a job issued to another endpoint
  (**R**, "Errors"; today `_lookup` raises `JobUnknown`, a 400, for that case:
  distinguish it for `/stream` only, since `/status` on another endpoint's id is not
  probed). Returns `{"status", "stream": [{"output": chunk}, ...]}`.
- Tests with the manual clock: chunk timing, including several chunks due at one
  instant and a zero-duration stream; two readers share the cursor; simultaneous readers
  each claim once; a disconnect racing a chunk returns the claim; a queued read answers
  `IN_QUEUE` `[]` after 10 000 ms and keeps its original deadline after a lost claim; the
  last chunk's reader sees `IN_PROGRESS`, the next `/status` `COMPLETED`; a terminal read
  returns the rest then `[]`; failure, cancel and timeout keep the chunks already
  yielded; aggregation on and off; retry restarts at chunk 0 and an old attempt's
  `CHUNK` timer left in the heap does nothing; ttl, purge, endpoint deletion, reset and
  shutdown each end pending reads per decision 5; `pendingRunsync` unchanged by stream
  waiters.

### Task 3: the `/stream` route (`jobs/routes.py`, `kinds.py`)

- Replace the `jobs.stream` blocking stub with `GET /v2/{endpoint_id}/stream/{job_id}`,
  checking the endpoint as `/status` does; add `stream` to `QueueKind.job_operations`.
- `tests/jobs/test_routes.py::test_stream_and_status_sync_still_501` and
  `tests/test_registry.py` keep asserting 501 for `status-sync` only.
- Route tests over HTTP for the shapes, waits and errors of decision 2 and Task 2.

### Task 4: the OpenAI route (`jobs/openai.py`, new; `app.py`, `kinds.py`)

- Routes per decision 6, mounted under the job-auth dependency as the job router is,
  with the operations added to `QueueKind.job_operations`; a catch-all under
  `/v2/{id}/openai/` for the unsupported row.
- The streaming response is a `StreamingResponse` fed by an `OPENAI` waiter, so the
  manual clock drives it and nothing sleeps.
- Tests: the job input for each route (via the control API's job log), including `{}`
  for `GET models` and a body kept byte-for-byte equivalent; stream omitted, `false`,
  `true` and a non-boolean value; a non-object first chunk, a failed job and a
  non-streaming job → 502 `text/html`; an object yield on a streaming call → the error
  event; SSE text passed through verbatim, `[DONE]` included; the unscripted cases of
  decision 7; disconnect leaves the job running; auth forms, unknown endpoint, paused
  endpoint as on the job API; an authenticated unsupported path → 501 with strict mode
  on and off.

### Task 5: conformance stand-ins (`conformance/`)

- `HandlerBehaviors` models the handler's profiles. It needs the endpoint's env, so it
  takes a lookup (endpoint id → env) when the replay harness builds it:
  - `CONFORMANCE_PROFILE=stream`: `{"mode": "stream", count, seconds, failAfter?,
    marker}` → the chunks the handler actually yields (`min(count, failAfter)`), each
    `seconds` apart, with `executionMs` = yields × `seconds`; `failAfter: 0` fails at
    once with no yields. Other modes yield the plain result once.
    `RETURN_AGGREGATE_STREAM=1` sets `returnAggregateStream`.
  - `CONFORMANCE_PROFILE=openai`: an OpenAI input yields the chat completion the handler
    builds (`openaiRoute` and `inputShape` included), aggregated.
  - Plain profile: unchanged (no stream), which yields the custom-worker 502s.
- `VllmBehaviors` (new, `conformance/vllm_behaviors.py`), selected for endpoints with
  `MODEL_NAME` in their env: chat, completions and models answers shaped like the
  `openai_vllm` fixture; on `stream: true`, SSE text chunks ending with `data: [DONE]`,
  as many events as the fixture recorded, with a positive gap between the first chunk
  and the end so the disconnect trial can observe the job still running; an unknown
  `model` or a chat body without `messages` → `FAILED`. It is a stand-in for replay,
  not an emulated vLLM.

### Task 6: the replay driver (`conformance/compare.py`, `conformance/targets.py`)

- `ClockedTarget` drives the clock for `/stream` reads and OpenAI requests as it does for
  `/runsync`, but against the specific in-flight request: it advances only while that
  request has a waiter registered, checking waiter and next timer atomically (a
  scheduler method, not two calls).
- For a capture that stops after the first event, the driver stops advancing once a
  complete event has reached the consumer, and returns only after the response has
  closed, so the scenario's next `/health` read sees the job as live left it.
- Tests: the first-event capture leaves the job `IN_PROGRESS`; an explicit advance then
  completes it; a `/stream` read and an SSE request each replay deterministically.

### Task 7: promote, replay, and the registry (`fixtures/`, `registry.py`, tests)

- Promote the nine fixtures (`--promote ... --raw-dir ~/conformance-raw/stream`).
- Registry rows switch now: `jobs.stream` (`supported`, `assumed=True` for retry and
  disconnect, fixture steps from `stream_lifecycle`, `stream_late_reader`,
  `stream_aggregate`, `stream_failure_retry`, `stream_errors`);
  `jobs.openai.chat-completions`, `jobs.openai.completions`, `jobs.openai.models`
  (`supported`, `assumed=True`, fixture steps from the three OpenAI fixtures);
  `jobs.openai.other` (`unsupported`, blocking). `jobs.status-sync` stays blocking.
- Every step must replay. The one expected exception is the timeout trial in
  `stream_cancel_timeout` (**R**, "Timeout enforcement on a streaming job"): add exactly
  the steps the emulator cannot reproduce to `JOB_STEP_EXEMPT`, each with the gap cited
  in a comment. Any other mismatch is a bug in Tasks 1–6 or a misread of **R**: fix it,
  or stop and report; never widen the exemptions to make a replay pass.
- `compare` ignores observations and `cutShort`, so add a test that replays the three
  OpenAI fixtures and checks each `health delta` observation's `jobs` counts against the
  fixture (accepted calls add one job, refused calls none, custom-worker 502s are
  `completed`, the invalid vLLM calls `failed`, the disconnect `completed`), and that the
  disconnect step is `cutShort`. No wall-clock values in the assertions.
- `test_job_fixtures_were_recorded_live` gains the new fixture names.

### Task 8: SDK smoke test and docs

- `tests/sdk/smoke_script.py`: under the manual clock, a scripted three-chunk job read
  with `runpod.Endpoint(...).run(...)` then `job.stream()` yields the three chunk
  outputs in order (the SDK sleeps 1 s between polls in wall-clock time; advance the
  clock from the test, as for `run_sync`). No `openai` package is added: the OpenAI
  route is tested over HTTP.
- `docs/design.md`: remove `/stream` from "Non-goals (v1)", from "Strict mode"'s
  examples and from "Later"; add the `/stream` and OpenAI operations to "Job API"; add
  the two behavior fields to "Scripting and test clock"; mark this plan's assumed rules
  in **R**.
- `README.md`: fix the statements that `/stream` returns 501 (the support summary and the
  strict-mode note), add a short "Streaming and the OpenAI route" section with the
  behaviors of decision 7, and regenerate the compatibility matrix.

## Out of scope

- `/status-sync`, webhooks, load-balanced endpoints (they stay blocking or unsupported).
- Behaviors matched to job input (an OpenAI test scripts behaviors per endpoint, in
  submission order, like any other job).
- Simulating a real vLLM worker in the emulator itself.

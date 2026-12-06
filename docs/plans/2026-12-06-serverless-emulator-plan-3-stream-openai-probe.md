# Serverless emulator, Plan 3: probe `/stream` and the OpenAI-compatible route

**Goal:** One opt-in live run settles how `/stream` and `/v2/{id}/openai/v1/...` behave, so
Plan 4 can implement both from fixtures instead of guesses. This plan builds only the probe
tooling and tests it offline; it changes no emulator behavior.

**Spec:** `docs/design.md`, "Build order: probe first" and "Verification". Global
constraints from Plan 2 apply (public-information rule, `uv`, ruff/ty/pytest green at every
commit, conventional commits, explicit staging, no new suppressions without a reason).

## Public evidence (2026-12-06)

- docs.runpod.io `serverless/endpoints/operation-reference`: `GET /v2/{id}/stream/{job_id}`;
  the handler must stream; the example body is a JSON **array** of chunk objects
  (`[{"metrics": {...}, "output": {...}}]`, vLLM-shaped) with no `status`. Silent on
  blocking, post-completion behavior and errors. Chunks are at most 1 MB; "larger outputs
  are split across multiple chunks".
- `serverless/workers/handler-functions`: generator handlers `yield`; by default their
  output is available only through `/stream`; the worker option `return_aggregate_stream`
  also makes it available from `/run`/`/runsync`.
- `serverless/vllm/openai-compatibility`: base URL `https://api.runpod.ai/v2/{id}/openai/v1`,
  documented for vLLM workers: `/chat/completions`, `/completions`, `/models`; `stream=True`
  supported; the Runpod key is the OpenAI `api_key`. Silent on the job mapping, wire format
  and errors.
- `runpod-python` (pinned dev dependency): `Job.stream()` (sync and asyncio) sleeps 1 s,
  then polls `GET {id}/stream/{job_id}` and expects an **object**
  `{"status": ..., "stream": [{"output": ...}]}`; it yields every `chunk["output"]` with no
  cursor or de-duplication and stops when `status` is final and `stream` is empty. On the
  worker (`rp_job.py`), each yield is posted as its own result; the final output is `[]`
  with aggregation off and the list of yields with it on; a generator exception, or a
  yielded dict with a truthy `error`, ends the job with that error. `rp_handler.is_generator`
  classifies the registered callable, so a `yield` anywhere makes a handler a generator.

The docs and the SDK disagree on the `/stream` body; the probe decides.

## Questions the run must settle

`/stream`:
1. Body shape in each state (queued, in progress with and without unread chunks, terminal
   with and without unread chunks, after draining); status codes and content type.
2. Consumption: does a read remove the chunks it returns (drain), or return everything so
   far? Two readers back to back: does the second see what the first saw?
3. Does a read return at once or block until a chunk or the end arrives (time to response)?
4. After completion: are unread chunks still returned; how long; what after retention?
5. `/status` and `/runsync` output with aggregation off and on (absent, `null` or `[]`).
6. Failure after some yields, cancel mid-stream, timeout mid-stream, and retry of a failed
   stream job: which chunks survive, are a new attempt's chunks distinguishable.
7. `/stream` on a non-streaming job, an unknown id, another endpoint's id, an expired id.

OpenAI route:
8. On the plain conformance worker: status, content type, whether a job is created (health
   deltas), what `input` the handler receives (keys and types only), how its output becomes
   the HTTP body, for `chat/completions` (stream omitted, false, true), `completions` and
   `GET models`; auth forms; unknown and paused endpoints.
9. On a vLLM worker (positive control): the same requests, plus SSE framing and terminator,
   an unknown `model`, a missing required field, and a client that disconnects after the
   first event (what happens to the job/worker afterwards).

## Tasks

### Task 1: conformance handler profiles (`conformance/handler/`)

- Keep `handler` (plain) unchanged for inputs with a `mode`. For an input without `mode`
  (what an OpenAI request may deliver), return `{"value": null, "inputShape": <shape>}`:
  the input's keys mapped to JSON type names, two levels deep, values never echoed.
- Add `stream_handler`, a generator registered instead of `handler` when the worker env has
  `CONFORMANCE_PROFILE=stream`. Input `{"mode": "stream", "count": n, "seconds": s,
  "failAfter": k?, "marker": str}`: yields `{"i": 0..n-1, "marker": marker}` every `s`
  seconds; with `failAfter` it raises after `k` yields. Any other mode behaves as the plain
  handler would but yields its result once (so the warm-up echo works on both profiles).
- `RETURN_AGGREGATE_STREAM=1` in the worker env sets `return_aggregate_stream`.
- `conformance/handler_behaviors.py` mirrors the plain handler's new no-`mode` branch.
  It does not model streaming (the emulator has no `/stream` until Plan 4).

### Task 2: harness capture (`conformance/targets.py`, `scenarios.py`, `normalize.py`)

- `Target.stream(api, method, path, *, json=None, headers=None, max_s, max_bytes)` returns a
  `Capture`: status, content type, time to headers, and a list of `(t_ms, raw_line)` read
  incrementally until EOF, `max_s` or `max_bytes` (and whether it was cut short), times
  relative to the request. `RealTarget` uses `httpx.Client.stream`; `EmulatorTarget` too.
  A capture can stop after the first event to model a disconnecting client.
- `Recorder.step` keeps JSON **array** bodies in the fixture (today they become `{}` for
  scenario logic and that stays, but the fixture records them), and records per-request
  elapsed time beside the existing since-start `elapsedMs`.
- `Recorder.stream_step(label, capture, method, path)` records an SSE capture as events:
  each `data:` payload parsed as JSON and normalized like a body, `[DONE]` and other
  non-JSON payloads kept only if in a small literal set, otherwise `<non-json>`; other SSE
  fields (`event:`, `id:`, `retry:`, comments) recorded by field name only. Timings go in
  `timings` (evidence, not compared).
- `normalize.py`: allow the keys the scenarios need — `stream`, `i`, `marker`, `inputShape`
  and the OpenAI response keys (`object`, `choices`, `index`, `message`, `delta`, `role`,
  `content`, `text`, `finish_reason`, `model`, `usage`, `prompt_tokens`,
  `completion_tokens`, `total_tokens`, `data`, `created`, `owned_by`, `error`, `type`,
  `code`, `param`). Keep `i` (synthetic ordinals) and `marker` (synthetic, scenario-set)
  values literally; everything else follows the existing masking. `redact_check` must still
  pass on every fixture.

### Task 3: `/stream` scenarios (`conformance/scenarios.py`)

All on CPU endpoints using the handler image with `CONFORMANCE_PROFILE=stream` in the
template env (aggregation off unless stated), warmed with the existing warm-up. Each read of
`/stream` is a recorded step whose label says the reader and the read number.

- `stream_lifecycle`: a queued read (worker occupied by a stream job), then a 5-chunk job at
  2 s per chunk read by reader A every 1 s, with reader B reading immediately after every
  second A read; reads after `COMPLETED` (twice); `/status`; record the ordinals each reader
  saw (an observation) and per-read time to response.
- `stream_late_reader`: a 3-chunk job nobody reads until 5 s after `COMPLETED`, then two
  reads; `/status`.
- `stream_aggregate`: endpoint with `RETURN_AGGREGATE_STREAM=1`; `/run` + `/status` and a
  `/runsync` of a 3-chunk job; also one `/runsync` on the aggregation-off endpoint.
- `stream_failure_retry`: `failAfter: 2` of 4; reads until terminal; `/status`; retry;
  reads of the new attempt (a different `marker` is impossible on retry, so record whether
  ordinals restart and whether old chunks reappear).
- `stream_cancel_timeout`: cancel after the first chunk is read, then reads; a job with
  `policy.executionTimeout` 5000 yielding every 2 s for 10 chunks, reads until terminal.
- `stream_errors`: `/stream` for an unknown id and for another endpoint's job id, and for a
  completed echo job on a second endpoint without the profile (a non-generator handler;
  every job on the stream profile goes through the generator).

### Task 4: OpenAI scenarios (`conformance/scenarios.py`)

- `openai_custom_worker` (CPU, plain profile, warmed): health before; `POST
  openai/v1/chat/completions` with stream omitted, `false`, `true` (captured with
  `Target.stream`), `POST openai/v1/completions`, `GET openai/v1/models`; health after each
  to detect a job; auth bare, `Bearer` and none; unknown endpoint; paused endpoint
  (`workers.max` 0). Requests use a synthetic model name and tiny messages.
- `openai_vllm` (opt-in GPU: `--include-gpu`; needs `CONFORMANCE_VLLM_IMAGE`, and
  `CONFORMANCE_VLLM_MODEL`, default a small public instruct model): endpoint on the smallest
  GPU pools with the model env the vLLM worker docs name (verify the variable name against
  docs.runpod.io `serverless/vllm/environment-variables` before the run); warm by polling
  `GET openai/v1/models` until 200 (bounded, cold start + model download); then the same
  requests as the custom worker with the served model name, `max_tokens` ≤ 16, plus an
  unknown model, a missing `messages`, and a stream read that stops after the first event
  followed by health reads. Generated text is masked by normalization; only shapes, statuses,
  framing and timings survive.

### Task 5: offline tests

- `tests/conformance/test_job_scenarios_fake.py`: the scripted fake gains `/stream`
  (SDK-shaped, draining; labeled as a fake, not evidence) and `openai/v1/*` (JSON and a
  short SSE stream ending in `[DONE]`), so every new scenario runs end to end, cleans up and
  produces fixtures that pass `redact_check`. `openai_vllm` runs against the fake too.
- Capture tests against a real local HTTP server (uvicorn on 127.0.0.1, port 0) that emits
  SSE events with gaps: events arrive with increasing `t_ms`, `max_s`/`max_bytes` cut short
  and say so, stop-after-first-event closes the connection.
- Normalization tests for the new keys, the literal `i`/`marker`, SSE events, and that an
  OpenAI body's generated `content` is masked.
- Handler tests: import `conformance/handler/handler.py` with the SDK (dev dependency) and
  check `is_generator` is false for the plain profile and true for the stream profile, the
  no-`mode` shape output, and `failAfter`.
- `--include-gpu` is required for `openai_vllm` even when named, like `--include-slow`.

### Task 6 (Brian-gated): the live run

Publish the handler image, then run the new scenarios with `--target real` (and
`--include-gpu`). Review raw fixtures by eye, promote, and record the answers to the
questions above in `docs/design.md` "Probed rules". Plan 4 (implementation) is written from
them.

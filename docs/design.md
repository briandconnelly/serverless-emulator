# Runpod Serverless emulator: design

Date: 2026-12-04. Status: revised after builder check and Codex review; draft for approval.

## Intent

Help developers build production-grade AI systems on Runpod Serverless by letting their
test suites cover everything their code does with Serverless — deploying endpoints and
submitting jobs — without a Runpod account, GPUs or spend.

This is an exploration. Brian will build a working version, collect feedback from other
developers, and, if it meets their needs, propose it as an official Runpod project. The
first version is deliberately small, but its structure must let later versions grow
(more job operations, load-balanced endpoints, real worker images, other client
languages) without rewrites.

The model is LocalStack/Azurite: a local container that speaks the real APIs, plus a
Testcontainers module that starts it.

## Goals

1. A developer's code, unchanged except for configuration, can create a template and a
   queue-based endpoint, submit jobs, observe realistic job states, and tear down.
2. Tests can make jobs behave on demand — complete, fail, time out, stay queued,
   fail-then-succeed — and control time so these tests are fast and deterministic.
3. Tests can inspect what their code sent.
4. Runs anywhere Docker runs, starts in a few seconds, needs no GPU.
5. Every behavior the emulator promises is verified against the real API; everything it
   doesn't support fails visibly.
6. The codebase has clear extension points for the "Later" list below.

## Non-goals (v1)

- Running real worker code or models.
- GraphQL, so no `runpodctl`.
- Load-balanced endpoints, `/stream`, `/status-sync`, webhooks, `lowPriority`, `s3Config`
  handling, rate limits.
- Pods, clusters, volumes, billing, metrics, logs, builds/releases.
- Ordering guarantees for scripted behaviors across concurrent submissions.

## Anti-goals

- **Silent divergence.** Tests passing locally while production breaks. Unsupported
  inputs fail loudly; supported behavior is backed by conformance evidence.
- **Silently calling production.** A misconfigured test must never reach `api.runpod.*`.
- **A configuration language.** Scripting stays learnable from one example.
- **Requiring SDK changes.**
- **Speculative features.** Extension points are seams with one implementation, not
  unused features.

## Constraints and facts

- Management API: `https://api.runpod.io/v2/...`; OpenAPI 3.1 spec (v2.0.0) at
  `https://api.runpod.io/v2/openapi.json`. Errors are `application/problem+json`. The spec
  has **no license field**, so it is not committed to the public repo.
- `EndpointRequestUrls` is a `oneOf`: queue-based endpoints get run/runSync/status/
  stream/cancel/retry/purgeQueue/health; load-balanced endpoints get `base` and `health`.
- Spec rules live partly in prose, e.g. `allowedCudaVersions` and `minCudaVersion` are
  mutually exclusive and a PATCH setting one must explicitly clear the other (400).
- Job API: `https://api.runpod.ai/v2/{endpointId}/...`; no OpenAPI spec. Public docs
  (`serverless/endpoints/operation-reference`, `send-requests`) give:
  - `POST /run` → `{id, status: IN_QUEUE}`; `POST /runsync?wait=` (1000–570000 ms,
    default 90 s) → `{id, status, delayTime, executionTime, output}`
  - `GET /status/{id}`; `POST /cancel/{id}` → `CANCELLED`; `POST /retry/{id}` (FAILED or
    TIMED_OUT only; same id; output cleared) → `IN_QUEUE`; `POST /purge-queue` →
    `{removed, status: "completed"}`; `GET /health` → `{jobs: {completed, failed,
    inProgress, inQueue, retried}, workers: {idle, running}}`
  - Body: `input` (required), `webhook`, `policy {executionTimeout (default 600000 ms,
    min 5 s, max 7 d), ttl (default 86400000 ms, min 10 s, max 7 d), lowPriority}`,
    `s3Config`. Limits: `/run` 10 MB, `/runsync` 20 MB.
  - Statuses seen: IN_QUEUE, IN_PROGRESS, COMPLETED, FAILED, CANCELLED, TIMED_OUT.
  - Retention after completion: `/run` 30 min, `/runsync` 1 min. `ttl` expiry → 404.
- **Unverified until probed:** `/runsync` response when `wait` expires; completeness of
  the status list; response after retention or ttl expiry; bare-key vs `Bearer` auth on
  the job API; how endpoint-level timeout interacts with `policy.executionTimeout`;
  deadlines on retry; error bodies and status codes for invalid job requests.
- Python SDK (`runpod/runpod-python@791cdfa`):
  - Management calls (`create_template`, `create_endpoint`, `get_endpoints`) use REST v2
    and read `RUNPOD_API_BASE_URL` **at call time**.
  - `runpod.Endpoint` reads `runpod.endpoint_url_base`, a module attribute set from
    `RUNPOD_ENDPOINT_BASE_URL` **at import time**. Setting the env var after `runpod` is
    imported does not redirect job calls; they go to production.
- The SDK's existing local server (`rp_fastapi.py`) is a handler tester, not a base.
- Brian's defaults: `uv`, `ruff`, `ty`, MIT, Python ≥ 3.12.

## Approaches considered

- **Standalone Python (FastAPI) service — chosen.** Fastest to iterate; familiar to the
  developers giving feedback. Might be rewritten if adopted officially.
- **Standalone Go service.** Smaller and faster to start; slower to iterate.
- **Off-the-shelf mocks (Prism + WireMock).** Stateless; can't model jobs. Rejected.
- **Extending the SDK's local server.** Wrong purpose, Python-only, official repo.
  Rejected.

Scripted job behavior (B) was chosen over running the developer's worker image (A) or
both (C). A stays possible through the worker seam below.

## Design

### Build order

1. **Probe first.** Before implementing the job API, the conformance harness (below) runs
   against real Runpod and settles the unverified list. Its normalized observations become
   committed fixtures. The design's job-API rules are updated from them.
2. Management API for templates and queue-based endpoints.
3. Job API and scheduler with the test clock.
4. Testcontainers module, SDK smoke test, curl quickstart.

### Architecture and extension points

One container: an API port (management + jobs) and a separate control port. Code is organized so each "Later" item plugs into an existing
seam:

| Seam | v1 implementation | Later |
|---|---|---|
| **Surface modules**: each API group is its own router + models package (`management`, `jobs`, `control`) | the three groups | GraphQL, pods, volumes as new modules |
| **Endpoint kind**: per `type`, a strategy that validates creation, builds `requestUrls`, and mounts job routes | `QUEUE` | `LOAD_BALANCER` |
| **Worker**: turns a claimed job into an outcome over time | `ScriptedWorker` | container-backed worker running the developer's image (approach A) |
| **Behavior selection**: picks the behavior for a job | FIFO queue per endpoint, plus per-job-id retry behaviors | input matching for concurrent tests |
| **Clock**: monotonic time + timers | `RealClock`, `ManualClock` | — |
| **Feature registry**: one table listing every operation and request field as `supported`, `unsupported` or `ignored`, with its conformance fixture | v1 rows | rows flip as features land |
| **Spec source**: loads the pinned OpenAPI document | fetch by URL + SHA-256 at build | — |

The feature registry drives three things: strict-mode rejections, the generated
compatibility matrix in the README, and a test that every `supported` row has a
conformance fixture. Adding a feature means flipping a row, implementing it behind the
right seam, and adding its fixture.

The control API is versioned (`/_emulator/v1/...`) and is the only interface the
Testcontainers module uses, so modules for other languages are thin wrappers.

Cost of this structure: a few small interfaces and one registry table more than the
minimum. Accepted because Brian asked for expansion to be supported.

### Configuration and URLs

- API port routes: management `/v2/serverless...`, `/v2/templates...`; jobs
  `/v2/{endpointId}/...` (management routes register first). Control port:
  `/_emulator/v1/...`.
- `requestUrls` are built from the request's `Host` header unless `EMULATOR_PUBLIC_URL`
  is set, so the URL works with Docker's randomly mapped port without knowing it at
  startup. Tests follow a returned URL to prove this.
- Clients: `RUNPOD_API_BASE_URL=http://host:port`,
  `RUNPOD_ENDPOINT_BASE_URL=http://host:port/v2`, and for already-imported SDKs
  `runpod.endpoint_url_base = "http://host:port/v2"`. The Testcontainers module does all
  three.

### Auth

Non-control routes require `Authorization: Bearer <non-empty>`; missing → 401 in
Runpod's shape. `EMULATOR_API_KEY`, if set, must match. Bare-key handling follows the
probe result.

### Strict mode

On by default. A request using an `unsupported` operation or field (e.g. `webhook`,
`lowPriority`, `s3Config`, `/stream`, `type: LOAD_BALANCER`) fails with 501 and a
problem body naming the feature and linking the compatibility matrix. With strict mode
off, such fields are accepted, recorded, ignored, and flagged with `X-Emulator-Warning`.

### Management API

- Raw request bodies are validated with a JSON Schema 2020-12 validator against the
  pinned spec, resolving `$ref`s from the document root.
- Then the server applies, in order: operation defaults, template resolution
  (`templateId` snapshot plus overrides), PATCH merge and clear rules. The **resulting
  resource** is validated against the schema and every prose rule before it is stored.
- The builder enumerates the spec's prose rules into the feature registry; each is
  implemented or marked `unsupported` (a known gap).
- Status codes and `application/problem+json` bodies per the spec's documented responses
  for each operation.
- GPU, CPU-flavor and datacenter ids are checked only against spec enums; others are
  accepted with `X-Emulator-Warning`. No live catalog.
- GET and list return the stored resource projected per the response schema;
  pagination per the spec. Fixture tests cover these projections.
- Deleting an endpoint cancels its jobs.

#### Request-to-resource mapping: Template

How each property of `#/components/schemas/Template` is produced from a
`CreateTemplateRequest` (and, for PATCH, from the stored template merged with an
`UpdateTemplateRequest`). Derived only from the pinned spec's schemas and descriptions.
Values marked **assumed** are not stated by the spec; the conformance probe (Task 10)
replaces them with observed values. The implementation (`to_template_resource`) and its
tests follow this table.

| Property | Source | Value / rule |
|---|---|---|
| `id` | server | new emulator id (`ids.new_id()`), immutable |
| `name` | request | copied |
| `image` | request | copied |
| `args` | request+transform | `args` as sent, if sent. Otherwise, if `entrypoint` or `cmd` is sent, the compact JSON object `{"entrypoint":[...],"cmd":[...]}` holding only the non-empty lists of the two (spec: "the field `entrypoint` and `cmd` encode into"; exact encoding **assumed**). Otherwise `""` (**assumed**; the spec's examples return `""`). On PATCH, sending `entrypoint`/`cmd` without `args` replaces that half of the stored command and re-encodes. |
| `entrypoint` | request+transform | always returned, deconstructed from `args` (spec: "Responses always return both representations"). JSON-object `args` → its `entrypoint` list; shell-string `args` → `[]`; `""` → `[]` (empty-list form **assumed**). |
| `cmd` | request+transform | always returned, deconstructed from `args`. JSON-object `args` → its `cmd` list; shell-string `args` → split into arguments with POSIX shell rules (spec: "treated as CMD and split into arguments"; splitting rules **assumed**; unsplittable string → 400, **assumed**); `""` → `[]`. |
| `disk` | request / default | copied; when omitted `50` (**assumed**; the spec gives no default, `50` is its example) |
| `mounts` | request / default | copied; when omitted `{}` (**assumed**; `TemplateMounts` allows an empty object and has no default) |
| `ports` | request / default | copied; when omitted `[]` (**assumed**) |
| `env` | request / default | copied; when omitted `{}` (**assumed**) |
| `registry` | request / default | copied; when omitted `null` (**assumed**; the spec's examples return `null`) |
| `serverless` | default | `false` (spec default) unless sent |
| `public` | default | `false` (spec default) unless sent |
| `category` | default | `"NVIDIA"` (spec default) unless sent |
| `startSsh` | default | `true` (spec default) unless sent |
| `startJupyter` | default | `true` (spec default) unless sent |
| `allowedCudaVersions` | request+transform | copied; when omitted `[]` (spec: "Omit to accept any version" on create, "Empty means any version" on the resource) |

Not implemented here (prose rules and PATCH semantics, Task 8): rejecting `args` sent with
a different `entrypoint`/`cmd`; `mounts: {}` on PATCH leaving the stored mount unchanged
(until then PATCH is a shallow merge); rejecting DELETE of a template an endpoint uses.

### Job API (v1: run, runsync, status, cancel, retry, purge-queue, health)

**Scheduler.** One scheduler owns all job state and all transitions, driven by the Clock.
Every transition is atomic under a single lock. Each endpoint has worker slots equal to
its maximum worker count (`workers.max`; with 0, jobs stay `IN_QUEUE`).

Lifecycle: `IN_QUEUE` → (slot free and scripted `queueDelayMs` elapsed) → `IN_PROGRESS`
→ (scripted `executionMs` elapsed) → `COMPLETED` or `FAILED`; or → `TIMED_OUT` when the
effective execution timeout elapses first; `CANCELLED` from `IN_QUEUE` or `IN_PROGRESS`.

**Tie-breaking**, when events fall on the same instant: cancel requests win over timers;
among timers, completion beats timeout. A slot is released in the same transition that
ends the job, and the next queued job (FIFO by submission) is claimed in the same step.

**Effective policy.** Timeout and ttl precedence (job policy vs endpoint settings),
bounds, deadline origins (submission vs start) and behavior on retry come from the probe
results. The design records the probed rule before the scheduler is built. One test
proves that updating an endpoint's settings changes the behavior of a subsequent job.

**Expiry.** ttl expiry and post-completion retention remove jobs; responses for removed
jobs follow the probe results.

**runsync** waits on the scheduler (woken by transitions, not polling) up to `wait`, then
responds per the probe result.

**retry** applies only to FAILED and TIMED_OUT, keeps the id, clears output, and takes a
behavior scripted for that job id if one exists, else the endpoint's next FIFO behavior.

**health** is computed from scheduler state: `workers.running` = busy slots,
`workers.idle` = `max(workers.min - running, 0)`.

### Scripting and test clock (control API)

A behavior describes one job:

```json
{"queueDelayMs": 0, "executionMs": 0, "outcome": "COMPLETED", "output": {"text": "hi"}, "error": null}
```

`outcome` is `COMPLETED` or `FAILED`. Timeouts come from `executionMs` exceeding the
effective timeout, so the real policy path runs. The schema is extensible: later fields
(stream chunks, worker-image reference) are added, never repurposed.

- `PUT /_emulator/v1/endpoints/{id}/default-behavior`. Without one, jobs complete
  immediately with `output` equal to `input`.
- `POST /_emulator/v1/endpoints/{id}/behaviors`: append one-shot behaviors, bound in
  submission order. **Guaranteed only for jobs submitted sequentially.**
- `POST /_emulator/v1/jobs/{jobId}/retry-behavior`: the behavior a specific job's next
  retry uses.
- `GET /_emulator/v1/endpoints/{id}/jobs`: every job received, with input, policy,
  status history and timestamps. Sensitive fields (`s3Config` credentials, auth headers)
  are redacted.
- **Clock:** `EMULATOR_CLOCK=manual` makes time advance only via
  `POST /_emulator/v1/clock/advance {"ms": N}`, which runs all transitions due in order
  and returns when they've settled. `GET /_emulator/v1/clock`. Real time is the default
  for ordinary use; the Testcontainers module defaults to manual.
- `POST /_emulator/v1/reset`.

**Exposure:** the control API is served only on a separate port bound to the
container's network and published only to the test host by the Testcontainers module.
`EMULATOR_CONTROL_TOKEN`, if set, is required on control calls.

**Test isolation:** one container per test session (one per pytest-xdist worker), a
fresh endpoint per test; `reset` only at teardown.

### Testcontainers module (Python)

`RunpodServerlessEmulator(DockerContainer)`:

- starts the image with the manual clock and strict mode;
- exposes `.management_url`, `.jobs_url`, `.control_url`;
- `.configure_sdk()` sets both env vars and `runpod.endpoint_url_base`;
- a control client: `set_default_behavior`, `queue_behaviors`, `set_retry_behavior`,
  `advance(ms)`, `jobs(endpoint_id)`, `reset`;
- readiness wait on `GET /_emulator/v1/health`.

Example suite: a sample app creates a template and endpoint via the SDK, submits jobs,
and tests fail-then-succeed retry, a timeout, a cancel during `IN_PROGRESS`, and a
management update affecting a later job — all with the manual clock.

### Verification

1. **Conformance harness (opt-in, live).** Runs scenarios against real Runpod (a
   throwaway CPU endpoint with an echo/sleep/fail handler) and records normalized
   observations: status codes, content types, field presence and types, status sequences.
   Covers both auth forms, malformed and oversized input, invalid transitions, missing and
   expired jobs. Output is reduced to synthetic, allowlisted fixtures with provenance (date,
   scenario); raw responses, keys and real ids never leave the machine.
2. **Offline fixture tests.** The emulator is checked against committed fixtures in every
   CI run.
3. **SDK smoke test.** A pinned released `runpod` SDK, fresh process, dummy key, outbound
   network blocked except to the emulator: management calls and `runpod.Endpoint`
   run/status must succeed, proving nothing reaches production.
4. **Spec drift.** CI fetches the live spec; a digest change fails the job so the pin is
   bumped deliberately.
5. **Registry coverage.** Every `supported` registry row has a fixture.

### Distribution

New repo `serverless-emulator`, public from the start on Brian's GitHub, MIT. Public GHCR
image. Python module from the same repo (PyPI later). README: quickstart (Python and
curl), compatibility matrix generated from the registry, known gaps.

### Public-information rule

Because the repo is public, everything in it — code, tests, fixtures, docs, commit
messages, issues — may draw only on public sources:

- Runpod's public docs, the public OpenAPI spec (fetched, not committed), and public repos
  (`runpod/runpod-python`, `runpod/runpodctl`), plus behavior observed by the conformance
  harness against the public API.
- **Not allowed:** Runpod's internal repos, internal
  hostnames, internal service names, warehouse data, Slack or Linear content, real
  endpoint/template/user ids, API keys, or behavior known only from inside Runpod.

The builder works in an environment that can read internal repos; it must not consult
them for this project. Where public sources are silent, the emulator follows the
conformance observations or documents the gap. This design doc is copied into the repo
with this section intact and with no internal references.

## Success

- The example suite passes in GitHub Actions with no Runpod credentials, in under a
  minute, with no sleeps.
- The SDK smoke test proves no production calls.
- Every `supported` feature has a conformance fixture; the compatibility matrix is
  accurate.
- Developers Brian asks can point an existing project at it with only configuration.

## Left to the builder

- Package and image names; internal module layout within the seams above.
- Id formats beyond "looks like Runpod's".
- Wording of problem bodies, within Runpod's shape.
- Conformance handler implementation.

## Later, if feedback asks for it

Each maps to a seam: `/stream`, `/status-sync`, webhooks, `lowPriority` (registry rows +
scheduler); load-balanced endpoints (endpoint kind); real worker images (worker);
input-matched behaviors for concurrent tests (behavior selection); GraphQL/`runpodctl`
and other resources (surface modules); Testcontainers modules for other languages
(control API).

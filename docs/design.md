# Runpod Serverless emulator: design

Date: 2026-12-04. Status: revised after builder check and Codex review; draft for approval.

## Intent

Help developers build production-grade AI systems on Runpod Serverless by letting their
test suites cover everything their code does with Serverless — deploying endpoints and
submitting jobs — without a Runpod account, GPUs or spend.

This is an exploration. Brian will build a working version, collect feedback from other
developers, and, if it meets their needs, propose it as an official Runpod project. The
first version is deliberately small, but its structure must let later versions grow
(more job operations, real worker images, other client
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

- Launching workers or executing their handler code or models. Developers start their
  own workers.
- GraphQL, so no `runpodctl`.
- `/status-sync`, webhooks, `lowPriority`, `s3Config` handling,
  rate limits, OpenAI-route paths other than chat/completions, completions and models.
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
  deadlines on retry; error bodies and status codes for invalid job requests. The probe's
  answers, including where it contradicts the docs above, are in "Probed rules".
- Python SDK (`runpod/runpod-python@791cdfa`):
  - Management calls (`create_template`, `create_endpoint`, `get_endpoints`) use REST v2
    and read `RUNPOD_API_BASE_URL` **at call time**.
  - `runpod.Endpoint` reads `runpod.endpoint_url_base`, a module attribute set from
    `RUNPOD_ENDPOINT_BASE_URL` **at import time**. Setting the env var after `runpod` is
    imported does not redirect job calls; they go to production.
  - Job client (`runpod/endpoint/runner.py`, `helpers.py`): final states are `COMPLETED`,
    `FAILED`, `TIMED_OUT`, `CANCELLED`; the last three raise `JobError`. `Job.output()`
    polls `/status/{id}` every 1 s (10 s per-request timeout). `run_sync` posts
    `/runsync`; if the job isn't final, it polls `/status` within one shared budget.
    `cancel`, `health` and `purge-queue` use a 3 s timeout. 401 is a hard error;
    408 and 429 are retried up to 5 times with backoff.
  - REST client (`runpod/api/rest.py`, `_rate_limit.py`): 401 → `AuthenticationError`,
    429 → `RateLimitError` after bounded retries, other ≥ 400 → `QueryError`. On 429 it
    honors `Retry-After` (seconds or HTTP date) and parses a `RateLimit` header with
    `"minute"`, `"hour"`, `"day"` windows (`r=` remaining, `t=` seconds to reset). List
    helpers require `pagination.hasNextPage` (bool) and a non-empty `nextCursor` when
    true, and reject a repeated cursor.
- The SDK's existing local server (`rp_fastapi.py`) is a handler tester, not a base.
- Brian's defaults: `uv`, `ruff`, `ty`, MIT, Python ≥ 3.12.

## Approaches considered

- **Standalone Python (FastAPI) service — chosen.** Fastest to iterate; familiar to the
  developers giving feedback. Might be rewritten if adopted officially.
- **Standalone Go service.** Smaller and faster to start; slower to iterate.
- **Off-the-shelf mocks (Prism + WireMock).** Stateless; can't model jobs. Rejected.
- **Extending the SDK's local server.** Wrong purpose, Python-only, official repo.
  Rejected.

Scripted job behavior (B) is the default. The worker seam also accepts results from a
developer-started worker and leaves room for the emulator to launch the worker image (A).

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
| **Surface modules**: each API group is its own router + models package (`management`, `jobs`, `control`, and `worker` for the SDK's worker protocol) | the four groups | GraphQL, pods, volumes as new modules |
| **Endpoint kind**: per `type`, a strategy that validates creation, builds `requestUrls`, and mounts job routes | `QUEUE`; `LOAD_BALANCER` (HTTP and WebSocket relay and worker affinity; see [design-load-balanced.md](design-load-balanced.md)) | — |
| **Worker**: turns a claimed job into an outcome over time | `ScriptedWorker` or a developer-started SDK worker through `/_worker/v1/...` | container-backed worker running the developer's image (approach A) |
| **Behavior selection**: picks the behavior for a job | FIFO queue per endpoint, plus per-job-id retry behaviors | input matching for concurrent tests |
| **Clock**: monotonic time + timers | `RealClock`, `ManualClock` | — |
| **Feature registry**: one table listing every operation and request field as `supported`, `unsupported` or `ignored`, with its conformance fixture | v1 rows | rows flip as features land |
| **Spec source**: loads the pinned OpenAPI document | fetch by URL + SHA-256 at build | — |

Plan 2 places the seams as follows: the `Scheduler` owns time, slots and state; `ScriptedWorker` (the worker seam) turns a claimed job into an outcome; the endpoint kind lists the job operations it serves; `BehaviorSelector` is the behavior-selection seam.

The feature registry drives three things: strict-mode rejections, the generated
compatibility matrix in the README, and a test that every `supported` row has a
conformance fixture. The worker routes have no rows: the platform speaks them only to
workers, so no fixture can observe them, and the SDK worker test is their evidence. Adding a feature means flipping a row, implementing it behind the
right seam, and adding its fixture.

The control API is versioned (`/_emulator/v1/...`) and is the only interface the
Testcontainers module uses, so modules for other languages are thin wrappers.

Cost of this structure: a few small interfaces and one registry table more than the
minimum. Accepted because Brian asked for expansion to be supported.

### Configuration and URLs

- API port routes: management `/v2/serverless...`, `/v2/templates...`; jobs
  `/v2/{endpointId}/...` (management routes register first), worker callbacks and polls
  `/_worker/v1/{endpointId}/...`. Control port:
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
Runpod's shape. `EMULATOR_API_KEY`, if set, must match. The job API also accepts the bare
key (`Authorization: <key>`; **probed**, see "Probed rules"); Plan 2 adds that form for job
routes. The worker routes (`/_worker/v1/...`, Plan 5) take the job API's auth, since the
SDK worker sends the bare key.

### Strict mode

On by default. A request using an `unsupported` operation or field (e.g. `webhook`,
`lowPriority`, `s3Config`, `/status-sync`) fails with 501 and a
problem body naming the feature and linking the compatibility matrix. With strict mode
off, such fields are accepted, recorded, ignored, and flagged with `X-Emulator-Warning`.

### Management API

- Raw request bodies are validated with a JSON Schema 2020-12 validator against the
  pinned spec, resolving `$ref`s from the document root. Malformed JSON (including an
  empty body) is a 422 with one entry in `errors`; a body that is valid JSON but not an
  object fails the schema like any other invalid body (422; for `[]` the validator's three
  errors match the live count). **Probed** for malformed JSON and `[]`
  (`management_errors`); a JSON string and `null` are **inferred** to match. This
  overrides the plan's "non-object body → 400". Never a 500.
- Then the server applies, in order: operation defaults, template resolution
  (`templateId` snapshot plus overrides), PATCH merge and clear rules. The **resulting
  resource** is validated against the schema and every prose rule before it is stored.
- The builder enumerates the spec's prose rules into the feature registry; each is
  implemented or, when it needs Runpod's catalog or account state, marked `ignored` (a
  known gap, flagged with `X-Emulator-Warning`; see "Management prose rules").
- Status codes and `application/problem+json` bodies per the spec's documented responses
  for each operation.
- GPU, CPU-flavor and datacenter ids are checked only against spec enums; others are
  accepted with `X-Emulator-Warning`. No live catalog.
- GET and list return the stored resource projected per the response schema;
  pagination per the spec. Fixture tests cover these projections.
- Deleting an endpoint discards its jobs and ends pending worker polls with 204.

#### Request-to-resource mapping: Template

How each property of `#/components/schemas/Template` is produced from a
`CreateTemplateRequest` (and, for PATCH, from the stored template merged with an
`UpdateTemplateRequest`). Derived from the pinned spec's schemas and descriptions, with
values the spec does not state taken from the conformance probe (Task 10; **probed**, with
the fixture and step or observation, see "Probed rules"). Values still marked **assumed**
were not covered by the probe; **inferred** values extend a probed one to cases the probe
did not send. The implementation (`to_template_resource`) and its tests follow this table.

| Property | Source | Value / rule |
|---|---|---|
| `id` | server | new emulator id (`ids.new_id()`), immutable |
| `name` | request | copied |
| `image` | request | copied |
| `args` | request+transform | `args` as sent, if sent, whatever its shape (no `args-shape` rule: **probed**, `management_rules: rule args-shape: create template with args of neither shape` is a 201). Otherwise, if `entrypoint` or `cmd` is sent, a JSON object `{"entrypoint": [...], "cmd": [...]}` holding only the non-empty lists of the two (spec: "the field `entrypoint` and `cmd` encode into"). It is a JSON object but not compact JSON (**probed**, `template_crud: observation command encoding`); the exact separators are masked in the fixture, so the emulator uses Python's default `json.dumps` separators (`", "`, `": "`; **inferred**), and the key order `entrypoint`, `cmd` is **assumed**. Otherwise `""` (**probed**, `template_crud: observation template defaults`). On PATCH, sending `entrypoint`/`cmd` without `args` replaces that half of the stored command and re-encodes. |
| `entrypoint` | request+transform | deconstructed from `args` and **omitted when empty** (**probed**: absent from `template_crud` steps `create template`, `patch template args shell string` and `patch template clear args`; the observations' `null` for it is a missing key, not a JSON `null`). JSON-object `args` → its `entrypoint` value if that is a list of strings, else empty; shell-string `args` → empty. |
| `cmd` | request+transform | deconstructed from `args` and **omitted when empty** (**probed**, as `entrypoint`). JSON-object `args` → its `cmd` value if that is a list of strings, else empty (`{"foo": 1}` shows neither field: **probed**, `management_rules: rule args-shape: ...`); shell-string `args` → split into arguments with POSIX shell rules (**probed**, `template_crud: observation shell args`, `cmdIsShellSplit`); a string `shlex` cannot split (an open quote) → split on whitespace (**inferred**; never a 400). |
| `disk` | request / default | copied; when omitted `0` (**probed**, `template_crud: observation template defaults`). `0` breaks the spec's own `Template.disk` minimum of 1, so resource validation tolerates exactly that error (see "Probed rules") |
| `mounts` | request / default | copied; when omitted `{}` (**probed**) |
| `ports` | request / default | copied; when omitted `[]` (**probed**) |
| `env` | request / default | copied; when omitted `{}` (**probed**) |
| `registry` | request / default | copied; when omitted `null` (**probed**) |
| `serverless` | default | `false` (spec default; **probed**) unless sent |
| `public` | default | `false` (spec default; **probed**) unless sent |
| `category` | default | `"NVIDIA"` (spec default; **probed**) unless sent |
| `startSsh` | default | `true` (spec default; **probed**) unless sent |
| `startJupyter` | default | `true` (spec default; **probed**) unless sent |
| `allowedCudaVersions` | request+transform | copied; when omitted `[]` (spec: "Omit to accept any version" on create, "Empty means any version" on the resource; **probed**) |

PATCH merges per the "PATCH merge table" below; the resulting template is checked against
the "Management prose rules". DELETE of any existing template succeeds: no template a
client can reach is ever bound to an endpoint (see "Bound template").

#### Request-to-resource mapping: Endpoint

How each property of `#/components/schemas/Endpoint` is produced from a
`CreateEndpointRequest` (and, for PATCH, from the stored endpoint merged with an
`UpdateEndpointRequest`). Same sources and **probed** / **assumed** / **inferred**
convention as the Template table. "Probed" here cites `endpoint_crud_queue` unless stated:
its observations `endpoint from template` and `minimal endpoint` (no template), whose
requests sent `name`, `type`, `image` or `templateId`, `cpu`, `workers` `{min: 0, max: 0}`
(plus `idleTimeout: 7` for the endpoint from a template) and `scaling`, and nothing else.
The implementation (`to_endpoint_resource`) and its tests follow this table.

Order on create: validate the raw body; resolve the endpoint kind from `type`; apply the
operation defaults (conditional defaults below); resolve `templateId`; fold
`entrypoint`/`cmd` into `args`; check the "Management prose rules" (the spec rules first,
then `endpoint-name-reserved`); validate the resulting resource against `Endpoint`. Order
on PATCH: validate the raw body; resolve `templateId` into body fields; merge per the
"PATCH merge table"; fold `entrypoint`/`cmd`; re-evaluate conditional defaults; check the
prose rules (same order as create); validate the resource.

| Property | Source | Value / rule |
|---|---|---|
| `id` | server | new emulator id, immutable |
| `name` | request | copied |
| `type` | request | copied (required on create, immutable). `QUEUE` and `LOAD_BALANCER` each have an endpoint kind; load-balanced endpoints are specified in [design-load-balanced.md](design-load-balanced.md) |
| `requestUrls` | server | built per request by the endpoint kind. `QUEUE`: `run`, `runSync`, `status`, `stream`, `cancel`, `retry`, `purgeQueue`, `health` under `<base>/v2/<id>/` with the spec's paths (`runsync`, `status/{job_id}`, `purge-queue`, ...; `{job_id}` is a literal placeholder, as in the spec's examples). `<base>` is `EMULATOR_PUBLIC_URL` (trailing `/` stripped) if set, else `<scheme>://<Host header>` of the request being answered |
| `image`, `registry` | request / template / default | body, else the template's (see Template resolution); an unset `registry` (`null`) is **omitted** from the response (**probed**: no `registry` key in either observed endpoint) |
| `args`, `entrypoint`, `cmd` | request+transform | as in the Template table: `args` stored and always returned, `entrypoint`/`cmd` deconstructed and omitted when empty (**probed** for the empty case: `args` `""` with neither field; shown when non-empty is **inferred** from templates). Without body or template value, `args` is `""` (**probed**) |
| `disk` | request / template / default | body, else the template's if not `0`, else `10` (**probed**: `10` with no template, and `10` from a template whose `disk` was its default `0`; a template's non-zero `disk` filling the endpoint is the spec's rule, not probed) |
| `ports` | request / template / default | body, else the template's; `[]` is **omitted** from the response (**probed**) |
| `env` | request+template | the template's env merged per key with the body's, body winning; otherwise body; `{}` is **omitted** from the response (**probed**) |
| `gpu` | request | GPU endpoints only; omitted on CPU endpoints (spec's CPU example). `pools` copied; `excludedTypes` copied, omitted when not sent (**probed**, `cuda_patch_conflict: gpu endpoint`); `count` copied, default `1` (spec default; **probed**); `allowedCudaVersions` copied, else seeded from the template (see below; seeding not probed), else `[]` ("Empty means any version"; **probed**); `minCudaVersion` copied, else `null` ("Null means no floor"; **probed**, `cuda_patch_conflict: after clearing minCudaVersion`) |
| `cpu` | request+transform | CPU endpoints only; omitted on GPU endpoints ("omitted for GPU endpoints"). Each entry keeps `id` and `vcpuCount` in submitted order and gains `memory` = `vcpuCount` × the flavor's GB per vCPU (spec: "derived from the selected flavor's catalog RAM multiplier"). Multipliers from the public CPU types table at <https://docs.runpod.io/sdk/configuration/cpu-types>: `cpu3c` 2, `cpu5c` 2, `cpu3g` 4. **Probed**: `cpu3c` with 2 vCPU shows `memory: 4` and `cpu5c` with 4 vCPU (sent by the harness, not a default) shows `memory: 8`, so the docs table is right and the spec's own CPU example (`cpu5c`, 4 vCPU, `memory: 16`) is wrong. `cpu3g` (4) is from the docs table, not probed. Any other flavor (including `cpu5g`, used in the spec's examples) is accepted with an `X-Emulator-Warning` and uses 4 GB per vCPU (**assumed**) |
| `workers.min` | request / default | copied; default `0` (spec default) |
| `workers.max` | request / default | copied; default `3` (spec default; **assumed**: the harness always sent `max`) |
| `workers.idleTimeout` | request / conditional default | copied; default `10` (spec default; **probed**, `minimal endpoint`, which did not send it) except for a `QUEUE` endpoint scaling on `REQUEST_COUNT`, where sending it in the request (create or PATCH) is a 400 and the stored value is omitted from responses (`EndpointWorkers.idleTimeout`: "rejected on create/update and omitted from responses for that combination"). The value is always stored: the default `10` is stored even on a `REQUEST_COUNT` create, and a PATCH switching to `REQUEST_COUNT` keeps the stored value (default or explicit) and only hides it. A PATCH switching back to `QUEUE_DELAY` shows the stored value again (**probed**: `idleTimeout under REQUEST_COUNT` hides the explicit `7`, `idleTimeout back under QUEUE_DELAY` shows `7` again) |
| `workers.initTimeout` | request / default | copied; `null` when unset ("the endpoint setting, or null if none is set"; **probed**) |
| `scaling` | request | copied (required on create; replaced whole on PATCH) |
| `dataCenterIds` | request / default | copied; `[]` when omitted ("Omit or pass an empty array to let the scheduler choose"; **probed**) |
| `mounts` | request / default | always an object with all three lists `network`, `global`, `external`, each `[]` unless set (`EndpointMounts` requires all three). A list sent in `mounts` replaces that list; sending the deprecated `networkVolumes` without `mounts.network` sets `mounts.network` to `[{"volumeId": id}, ...]` |
| `networkVolumes` | derived | the `volumeId`s of `mounts.network`, in order (the spec's example shows the two agreeing) |
| `timeout` | request / default | copied; default `0` (**probed**; **contradicts** the spec's `CreateEndpointRequest.timeout` default `300000`). What `0` means for jobs is a job-API question (see "Probed rules") |
| `flashboot` | request / default | copied; default `"OFF"` (spec default; **probed**) |
| `createdAt` | server | UTC time of creation, RFC 3339 with `Z`, second precision (**assumed**). The probe found the live value is *not* of the form `YYYY-MM-DDTHH:MM:SSZ` (`createdAtSecondPrecisionUtc: false`) but the string is masked, so its actual form (fractional seconds, an offset, or something else) is **inconclusive** |
| `tags` | server | `[]` (**probed**; the spec allows omission; tags cannot be set through this API) |
| `userId` | server | a fixed synthetic id, `user_emulator` (**probed** that a string is present; the value is the emulator's) |
| `version` | server | `1` (**probed** on create). The spec says it changes on edits that roll out new workers; the emulator keeps `1` (**assumed**: edits were not probed for it) |
| `costCenter` | none | omitted (**probed**: absent from both observed endpoints) |

**Conditional defaults.** `workers.idleTimeout` (above) is the only schema default with a
prose rule restricting it in some configurations. The prose rejects only a value sent in
the request and hides a stored one, so no stored field ever becomes forbidden after a
merge, and records need not track which fields came from defaults.

**Template resolution** (`templateId` on `CreateEndpointRequest`). Unknown id → 404
`template not found`; a template with `serverless: false` → 422. The template's `image`,
`args`, `disk`, `ports`, `env` and `registry` (as its `Template` resource shows them) fill
body fields that are absent, except `env`, merged per key with body values winning, and
except a `disk` of `0`, which leaves the endpoint default `10` (**probed**, see the
Endpoint table). For a
create with a `gpu` block that omits both `gpu.allowedCudaVersions` and
`gpu.minCudaVersion`, the template's `allowedCudaVersions` seeds `gpu.allowedCudaVersions`.
`startSsh`/`startJupyter` and the template's other fields are ignored. The values are
copied, so later template edits do not affect the endpoint, and `templateId` is not
stored. On PATCH (`UpdateEndpointRequest.templateId`) the same container settings apply as
if sent in the PATCH body, `env` being the template's merged with the body's and replacing
the endpoint's; no CUDA seeding (the PATCH description names only container settings).

**Bound template** (**probed**, `template_delete_bound`; this replaces the design's earlier
assumption that the bound template is an ordinary, listed template). `deleteEndpoint`
"permanently deletes a serverless endpoint and its bound template". Live, creating an
endpoint, with or without `templateId`, adds no template to `GET /v2/templates`
(`templates after endpoint a` and `templates after endpoint b`: `newTemplates: 0`), so
whatever template Runpod binds to an endpoint is hidden: never listed and its id never
returned. Deleting the source template named by `templateId` while the endpoint exists
is a 204 (step `delete referenced source template while endpoint exists`), and it stays
deleted after the endpoints go (`after endpoint deletes`: `sourceTemplateListed: false`,
`boundTemplatesRemaining: 0`). Since no client can reach a bound template, the emulator
does not model one: it stores no template for an endpoint, and `deleteTemplate`'s "bound to
a serverless endpoint" 400 can never apply (the `template-delete-bound` rule is removed;
the emulator has no pods either). The `after rename` observation
(`boundNameFollowsRename: false`) is vacuous, as no bound template was found to rename.
The one visible trace of a bound template is name reservation (rule
`endpoint-name-reserved`, below).

**Catalog ids.** The spec enumerates no GPU pool, GPU type, CPU flavor or data center ids,
so every sent `gpu.pools`, `gpu.excludedTypes`, `cpu[].id` and `dataCenterIds` value is
accepted with the `management.endpoints.catalog-ids` warning.

PATCH merges per the "PATCH merge table"; compute family, CUDA, mount and command
constraints are "Management prose rules". `excludedTypes` values are stored as sent; the
spec's whitespace trimming ("Surrounding whitespace is trimmed") is not applied.

#### PATCH merge table

How each field of `UpdateEndpointRequest` and `UpdateTemplateRequest` combines with the
stored record (`management/merge.py`; `test_merge_table_covers_update_schemas` keeps the
two in step). Both operations: "This is a PATCH: only the fields present in the body are
changed; omitted fields are left untouched", so every rule leaves omitted fields, at any
depth, unchanged. Rules:

- `replace`: the sent value replaces the stored one. Arrays are always replaced whole;
  their items are never merged.
- `merge-object`: recurse; the object's own fields follow their rows.
- `clear-on:<sentinel>`: as `replace`, except that sending the sentinel removes the field,
  so the resource shows its unset value (`[]`, `null` or `""` per the mapping tables) or
  omits the field where the tables say so (`entrypoint`/`cmd`, and an endpoint's unset
  `ports`, `env`, `registry`; **probed**, `template_crud: patch template clear args`).
- `group-anchor:<anchor>`: the field and `<anchor>` are one selection. Sending the anchor
  without the field clears the field; sending only the field replaces it and keeps the
  anchor (unreachable for `gpu.excludedTypes`, whose schema `dependentRequired` makes it a
  422).

No field is merged per key: `env` is replaced (`UpdateEndpointRequest.templateId`: "per
PATCH semantics, replaces the endpoint's env").

**`UpdateEndpointRequest`**

| Path | Rule | Source |
|---|---|---|
| `name`, `image`, `disk`, `ports`, `registry`, `flashboot`, `timeout` | `replace` | updateEndpoint: "only the fields present in the body are changed" |
| `env` | `replace` | `templateId`: "per PATCH semantics, replaces the endpoint's env" |
| `args` | `clear-on:""` | `BaseContainerConfig.args`: "Send `""` to clear, omit to leave unchanged." |
| `entrypoint` | `clear-on:[]` | `BaseContainerConfig.entrypoint`: "Send `[]` to clear, omit to leave unchanged." |
| `cmd` | `clear-on:[]` | `BaseContainerConfig.cmd`: "Send `[]` to clear, omit to leave unchanged." |
| `templateId` | `replace` | resolved into container fields before the merge and never stored: "applied as if they were provided in this PATCH body" |
| `cpu` | `replace` | "Complete replacement CPU selection." |
| `dataCenterIds` | `clear-on:[]` | "Omit or pass an empty array to let the scheduler choose." |
| `gpu` | `merge-object` | `UpdateEndpointGpuConfig`: "every field is optional and an omitted one is left unchanged" |
| `gpu.pools` | `replace` | `pools`: "`pools` and `excludedTypes` are one selection and are replaced together" |
| `gpu.excludedTypes` | `group-anchor:pools` | `excludedTypes`: "a `PATCH` sending `pools` **without `excludedTypes`** **clears** them ... A `PATCH` that omits `pools` leaves both the pools and the exclusions untouched" |
| `gpu.count` | `replace` | `pools`: "Changing only `count` or a CUDA constraint — omit `pools`" |
| `gpu.allowedCudaVersions` | `clear-on:[]` | "An explicit `[]` clears the constraint; omitting the field leaves it unchanged." |
| `gpu.minCudaVersion` | `clear-on:""` | "An explicit `""` clears the floor; omitting the field leaves it unchanged." |
| `networkVolumes` | `clear-on:[]` | "Network volume IDs. Pass `[]` to detach." (stored as `mounts.network`) |
| `mounts` | `merge-object` | `EndpointMountsInput`: "an omitted list is left unchanged" |
| `mounts.network`, `mounts.global`, `mounts.external` | `clear-on:[]` | "A `network` or `global` list that is present replaces the endpoint's current list of that kind; an empty list detaches it"; `external`: "present replaces, `[]` detaches, omitted leaves it" |
| `scaling` | `replace` | `EndpointScaling`: a discriminated union that "can be switched on update" |
| `workers` | `merge-object` | updateEndpoint: "omitted fields are left untouched" |
| `workers.min`, `workers.max`, `workers.idleTimeout` | `replace` | as above |
| `workers.initTimeout` | `clear-on:null` | "In PATCH, null clears the endpoint setting so the platform default applies." |

**`UpdateTemplateRequest`**

| Path | Rule | Source |
|---|---|---|
| `name`, `image`, `disk`, `ports`, `env`, `registry`, `category`, `public`, `serverless`, `startJupyter`, `startSsh` | `replace` | updateTemplate: "only the fields present in the body are changed" |
| `args` | `clear-on:""` | as for endpoints |
| `entrypoint`, `cmd` | `clear-on:[]` | as for endpoints |
| `allowedCudaVersions` | `clear-on:[]` | "An explicit `[]` clears the constraint; omitting the field leaves it unchanged." |
| `mounts` | `merge-object` | `TemplateMounts`: "omitting `mounts` or sending `{}` leaves the existing mount unchanged" |
| `mounts.persistent` | `replace` | `PersistentMount` requires both `size` and `path`, so it is always sent whole |

#### Management prose rules

Constraints the spec states only in prose, enumerated from every description reachable
from `CreateEndpointRequest`, `UpdateEndpointRequest`, `CreateTemplateRequest` and
`UpdateTemplateRequest` and from the ten template/serverless operation descriptions, plus
one rule observed live (`endpoint-name-reserved`). Each has a registry row
`management.rule.<slug>` and lives in `management/rules.py` (except
`endpoint-name-reserved`, checked by the endpoint routes because it needs the store).
Supported rules answer 400 with the detail shown; the slug, trigger and detail are stable
(Task 9 conformance steps exercise each spec rule; the probe confirmed every supported
spec rule below with a 400, see "Probed rules"). Ignored rules need Runpod's catalog or account state: the request
succeeds and `X-Emulator-Warning` names the skipped check. They are `ignored` rather than
`unsupported` because a skipped check is not a feature the client uses; `unsupported`
would turn every CPU endpoint create into a 501 under strict mode.

| Slug | Status | Applies to | Trigger | 400 detail | Spec |
|---|---|---|---|---|---|
| `compute-exactly-one` | supported | endpoint create | body has both or neither of `gpu`, `cpu` | `Specify exactly one of gpu or cpu.` | createEndpoint: "Callers specify exactly one of `gpu` or `cpu`; neither or both returns 400." |
| `compute-family-immutable` | supported | endpoint PATCH | body has `gpu` for a CPU endpoint, `cpu` for a GPU endpoint, or both | `Endpoint compute family cannot be changed: send gpu only to a GPU endpoint and cpu only to a CPU endpoint, never both.` | updateEndpoint: "compute family is immutable. `gpu` on CPU, `cpu` on GPU, or both fields returns 400." |
| `cuda-exclusive` | supported | endpoint create, PATCH | resulting `gpu` has a non-empty `allowedCudaVersions` and a `minCudaVersion` | `A non-empty gpu.allowedCudaVersions and gpu.minCudaVersion are mutually exclusive; on PATCH, clear the one the endpoint already carries in the same request.` | "A non-empty set is mutually exclusive with minCudaVersion (400 if both are sent)."; "Setting one does not clear the other — clear it explicitly in the same patch if the endpoint already carries it." |
| `idle-timeout-request-count` | supported | endpoint create, PATCH | resulting endpoint is `QUEUE` scaling on `REQUEST_COUNT` and the request body sends `workers.idleTimeout` (a stored value is kept and hidden, never rejected) | `workers.idleTimeout does not apply to a QUEUE endpoint scaling on REQUEST_COUNT.` | `EndpointWorkers.idleTimeout`: "Not applicable to queue-based endpoints scaling on `requestCount` — rejected on create/update" |
| `cpu-vcpu-power-of-two` | supported | endpoint create, PATCH | a resulting `cpu[].vcpuCount` is not a power of two | `cpu[].vcpuCount must be a power of two.` | `BaseCpuConfig.vcpuCount`: "must be a power of two" |
| `mounts-one-kind` | supported | endpoint create, PATCH | more than one of the resulting `mounts.network`, `mounts.global`, `mounts.external` is non-empty | `An endpoint can carry only one kind of volume (network, global or external); to switch kinds, send [] for the current kind and the new list in the same request.` | `EndpointMountsInput`: "Both kinds cannot be present on the endpoint at once"; `external`: "it cannot be on the endpoint together with a network or global volume" |
| `network-volumes-agree` | supported | endpoint create, PATCH | body has `networkVolumes` and `mounts.network` with different volume ids | `mounts.network and the deprecated networkVolumes must agree exactly when sent together.` | "`network` may accompany the deprecated `networkVolumes` field only if the two agree exactly." |
| `args-command-agree` | supported | template and endpoint create, PATCH | body has `args` and an `entrypoint` or `cmd` that differs from `args` deconstructed | `args and entrypoint/cmd must describe the same command when sent together.` | "Supplying `args` together with `entrypoint` or `cmd` is allowed only when they describe the same command" |
| `endpoint-name-reserved` | supported | endpoint create, PATCH that changes `name` | the resulting name is one a deleted endpoint had when it was deleted | `endpoint template names must be unique. check that you do not already have an endpoint with a similar template.` (the live detail, verbatim) | none: observed live (`endpoint_name_reserved`; see "Probed rules") |
| `gpu-excluded-types-catalog` | ignored | endpoint create, PATCH | body has `gpu.excludedTypes` | — | "Rejected with 400 if a value is not a GPU type in one of `pools`"; createEndpoint: "a selection that leaves none is rejected" |
| `cpu-vcpu-flavor` | ignored | endpoint create, PATCH | body has `cpu` | — | `vcpuCount`: "Must be valid for the selected CPU flavor" |
| `cpu-disk-limit` | ignored | endpoint create, PATCH | CPU endpoint, on create (also with `disk` omitted) or when the PATCH sends `disk`, `cpu` or `templateId` | — | `BaseContainerConfig.disk`: "On CPU, bounded by the selected vCPU count times `maxContainerDiskGbPerVcpu` ...; a larger value is a 400." |
| `network-volume-per-data-center` | ignored | endpoint create, PATCH | body sets more than one network volume | — | `EndpointMountsInput.network`: "at most one per data center" |
| `ecr-delegation` | ignored | endpoint create, PATCH | resulting image is in a private Amazon ECR registry with no `registry`, on create or when the PATCH sends `image`, `registry` or `templateId` | — | createEndpoint: "must be covered by one of your ECR delegations ...; otherwise the create returns 400"; updateEndpoint: "a patch that changes neither `image` nor `registry` is not" |
| `flashboot-tier-limit` | ignored | endpoint create, PATCH | the request turns FlashBoot on | — | createEndpoint/updateEndpoint 409: "the account is at a usage tier limit on endpoints with FlashBoot enabled" |

Removed after the probe (see "Probed rules"): `args-shape` ("Two shapes are accepted"; the
live API accepts and stores `args` of any shape) and `template-delete-bound` (no
client-reachable template is ever bound).

Not rules here: duplicate `cpu` entries ("Exact duplicate configurations are rejected"),
`excludedTypes` without `pools`, "At most one global volume" and "At most one external
volume" are enforced by the schema (`uniqueItems`, `dependentRequired`, `maxItems: 1`;
422). Template resolution's 404/422 is in "Template resolution".
Ownership (public catalog templates → 404 on PATCH/DELETE), pods and organization roles
(403) have no emulator counterpart.

### Job API (v1: run, runsync, status, cancel, retry, purge-queue, health)

**Scheduler.** One scheduler owns all job state and all transitions, driven by the Clock.
Every transition is atomic under a single lock. Each endpoint has worker slots equal to
its maximum worker count (`workers.max`). With `workers.max` 0, the live API refuses the
job instead of queueing it (409 `ENDPOINT_PAUSED`, before any validation; **probed**,
this **contradicts** the earlier "jobs stay `IN_QUEUE`"; see "Probed rules").

Lifecycle: `IN_QUEUE` → (slot free and scripted `queueDelayMs` elapsed) → `IN_PROGRESS`
→ (scripted `executionMs` elapsed) → `COMPLETED` or `FAILED`; or → `FAILED` when the
effective execution timeout elapses first (**probed**; this **contradicts** the docs'
`TIMED_OUT`, which the emulator never produces), its slot staying busy for the rest of the
scripted `executionMs`, at most 25 s; `CANCELLED` from `IN_QUEUE` or `IN_PROGRESS`. An
external attempt (`worker: "external"`) moves to `IN_PROGRESS` when a worker takes it and
ends with the result the worker posts, or by cancel, timeout or ttl as above, its slot
freed at once (Plan 5).

**Tie-breaking**, when events fall on the same instant: cancel requests win over timers;
among timers, completion beats timeout. A scripted attempt that times out holds its slot
until a later RELEASE timer (see "Probed rules"). Other scripted attempts and all external
attempts release their slot as soon as they end (**assumed** for external attempts). The
scheduler fills a free slot with the oldest eligible ready job. An external job is eligible
after its `queueDelayMs` elapses and a worker polls for work.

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

**health** is computed from scheduler state: `workers.running` = busy slots (including one
a timed-out job still holds; **assumed**), `workers.idle` = `max(workers.min - running, 0)`.

### Probed rules

Results of the live conformance probe of 2026-12-05 (Task 10) and its re-probe of execution
timeouts, ttl on a started job and reserved endpoint names the same day (Task 11), against
the public API with a throwaway CPU endpoint running `conformance/handler/handler.py`.
Where the re-probe contradicted the emulator's assumed rules, Task 11 changed the emulator
to what was observed (rather than exempting the fixtures). Evidence is cited as
`<scenario>: <step label>` for a step of `fixtures/<scenario>.json`, as `<scenario>:
observation <name>` for its `observations`, or as **observed live, not fixtured** for what
was seen in the same session but is not in a committed fixture. `elapsedMs` and `timings`
are evidence, not contract. Plan 2 is written from this section: where it disagrees with
"Constraints and facts" or "Job API" above, this section wins, and each disagreement is
marked **contradicts**.

#### Management API

Settled and implemented (the mapping tables cite the details):

- Template defaults: `disk` 0, `serverless` false, `public` false, `startJupyter` true,
  `startSsh` true, `args` `""`, `mounts` `{}`, `ports` `[]`, `env` `{}`, `registry` null,
  `allowedCudaVersions` `[]`, `category` NVIDIA (`template_crud: observation template
  defaults`). `disk` 0 **contradicts** the spec's own `Template.disk` minimum of 1 (the
  only tolerated resource-validation error) and the design's assumed 50.
- `entrypoint` and `cmd` are omitted when empty, on templates and endpoints; they are
  present only when non-empty (`template_crud` steps `create template`, `patch template
  entrypoint and cmd`, `patch template args shell string`, `patch template clear args`).
  This **contradicts** the spec's "Responses always return both representations" and the
  design's assumed `[]`; clearing `args` shows neither field (not `null`, not `[]`).
- `entrypoint`/`cmd` encode into `args` as a JSON object that is not compact JSON
  (`template_crud: observation command encoding`); a shell string becomes `cmd` split by
  shell rules (`observation shell args`).
- No `args-shape` rule: `{"foo": 1}` is accepted (201) and shows neither `entrypoint` nor
  `cmd` (`management_rules: rule args-shape: create template with args of neither shape`).
  **Contradicts** the design's reading of "Two shapes are accepted" as a 400.
- Endpoint defaults: `disk` 10, `timeout` 0, `flashboot` OFF, `workers.idleTimeout` 10,
  `workers.initTimeout` null, `dataCenterIds` `[]`, `version` 1, `tags` `[]`, `userId`
  present; `ports`, `env`, `registry` omitted when unset; `costCenter` absent
  (`endpoint_crud_queue: observation minimal endpoint`, `observation endpoint from
  template`). `timeout` 0 **contradicts** the spec default 300000; `disk` 10
  **contradicts** the assumed 20; `tags`/`userId`/`version` being present
  **contradicts** the design's "omitted".
- A template's `disk` of 0 does not fill an endpoint created from it: the endpoint shows
  10 (`endpoint_crud_queue: observation endpoint from template`).
- CPU memory: `cpu3c` 2 vCPU → 4 GB, `cpu5c` 4 vCPU → 8 GB (both sent by the harness),
  so the public CPU types table is right and the spec's `cpu5c` example (16 GB) is wrong
  (`endpoint_crud_queue` observations).
- A stored `idleTimeout` is hidden under `REQUEST_COUNT` and shown again under
  `QUEUE_DELAY` (`endpoint_crud_queue: observation idleTimeout under REQUEST_COUNT`,
  `observation idleTimeout back under QUEUE_DELAY`).
- CUDA: a GPU endpoint shows `allowedCudaVersions` `[]` beside a set `minCudaVersion`, and
  `minCudaVersion` null after clearing it with `""`; `excludedTypes` is omitted when not
  sent (`cuda_patch_conflict` observations).
- Every supported spec prose rule answers 400 problem+json: `compute-exactly-one` (both
  and neither), `compute-family-immutable`, `cuda-exclusive` (create, and PATCH in
  `cuda_patch_conflict: patch allowedCudaVersions without clearing minCudaVersion`),
  `idle-timeout-request-count`, `cpu-vcpu-power-of-two`, `mounts-one-kind`,
  `network-volumes-agree`, `args-command-agree` (`management_rules`, one step each).
- The bound template is hidden: endpoint creates add no listed template, and deleting the
  source template while its endpoint exists is a 204 (`template_delete_bound`; see "Bound
  template"). **Contradicts** the design's listed, renamed bound template and its
  `template-delete-bound` 400, both removed.
- A deleted endpoint's name stays reserved: after a template and an endpoint created with
  the same fresh name are both deleted, creating an endpoint with that name is a 400 with
  detail `endpoint template names must be unique. check that you do not already have an
  endpoint with a similar template.`, still at least 8 minutes later, and the reservation
  is not visible in either list (**observed live, not fixtured**). The re-probe fixtured
  the core of it without a template: create an endpoint, delete it, create one with the
  same body → 400 problem+json (`endpoint_name_reserved: rule endpoint-name-reserved:
  create endpoint with a deleted endpoint's name`); the detail text, the 8 minutes and the
  lists stay observed live, not fixtured. The emulator reserves
  the name an endpoint had when it was deleted (which name, creation or final, is reserved
  after a rename is not probed) and rejects a create or a renaming PATCH to it. Whether a
  *live* endpoint's name also blocks a new one was not probed; the emulator allows it.
- Errors: no auth → 401; malformed JSON and `[]` → 422 with `errors`; unknown field →
  422; unknown template or endpoint id on GET, or on endpoint DELETE → 404; GET after
  DELETE → 404; DELETE → 204 with no body or content type (`management_errors`,
  `template_crud`, `endpoint_crud_queue`).

Inconclusive:

- `createdAt` is not of the form `YYYY-MM-DDTHH:MM:SSZ` (`createdAtSecondPrecisionUtc:
  false` in both `endpoint_crud_queue` observations), but the string is masked, so its
  real form is unknown. The emulator keeps second-precision UTC with `Z` (the spec's own
  example form); a later probe should record the shape (for example a regex match per
  candidate form) rather than one boolean.
- `version` after edits; `workers.max` default; template CUDA seeding; a template's
  non-zero `disk` filling an endpoint. Not exercised; the emulator follows the spec.

#### Job API

Shapes (all job responses are `application/json`; all errors `application/problem+json`
with `title`, `status`, `detail`, plus `code` on the 409). Keys outside the harness's
allowlist are dropped and counted, so a response may carry keys not listed here:

- `POST /run` → 200 `{id, status: "IN_QUEUE"}` (every job scenario's run step).
- `GET /stream/{id}` and `/openai/v1/{chat/completions, completions, models}`: see
  "`/stream` and the OpenAI route".
- `GET /status/{id}` by state: `IN_QUEUE` → `{id, status}` (`ttl_expiry_in_queue: status
  before ttl`); `IN_PROGRESS` → `{id, status, delayTime}` plus one undocumented key;
  `COMPLETED` → `{id, status, delayTime, executionTime, output}` plus one; `FAILED` →
  `{id, status, delayTime, executionTime}` plus two, no `output` (`fail_status: fail
  status 2 FAILED`; one of the two is a string `error`, named by the 2026-12-06 probe, see
  "`/stream` and the OpenAI route"); `CANCELLED` → `{id, status, delayTime, executionTime}` plus one
  (`cancel_in_progress: after cancel status 1 CANCELLED`). The undocumented keys' names
  were not recorded; Plan 2 should not invent them (a later probe can extend the allowlist,
  for example to learn whether the FAILED one carries the handler's error).
- `POST /runsync` that finishes within `wait` → 200 with the `COMPLETED` status shape
  (`retry_completed: runsync echo`).
- `GET /health` → 200 `{jobs: {completed, failed, inProgress, inQueue, retried}, workers:
  {idle, running}}` plus four undocumented `workers` keys (`health_shape: health`).
- `POST /purge-queue` → 200 `{removed, status: "completed"}`, status lowercase as the docs
  say (`purge_queue: purge-queue`).

Rules (settled unless marked):

- **Auth.** `Authorization: Bearer <key>` and the bare key both work; no header → 401
  problem+json (`job_auth_forms`: `health with Bearer key`, `health with bare key`,
  `health without auth`).
- **Paused endpoint.** A run or runsync on an endpoint with `workers.max` 0 → 409
  problem+json, `code: ENDPOINT_PAUSED`, checked before any input validation
  (`health_shape: run on a paused endpoint`; before-validation **observed live, not
  fixtured**). **Contradicts** "with 0, jobs stay `IN_QUEUE`".
- **Input not required.** A run or runsync body without `input` is accepted: `/run` → 200
  `IN_QUEUE`, `/runsync` → 200 (`run_without_input`: `run without input`, `runsync without
  input`). **Contradicts** the docs' "`input` (required)".
- **Size limit.** An 11 MB `/run` body → 400 problem+json (`run_oversized: run with 11 MB
  body`), consistent with the documented 10 MB limit. The exact threshold and the
  `/runsync` 20 MB limit were not probed; Plan 2 uses the documented limits.
- **Unknown job id** → 400 problem+json, not 404 (`missing_job_status: status of unknown
  job`). The id sent was not in Runpod's id format, so a well-formed unknown id may differ
  (**inconclusive** for that case). Plan 2: an id the emulator never issued → 400; an id
  it issued and later removed (ttl, retention, purge) → 404 (next rules).
- **ttl expiry.** A job still queued when its `policy.ttl` (10000 ms) elapses is removed:
  status → 404 problem+json about 15 s after submission (`ttl_expiry_in_queue: status after
  ttl`). A job already running is removed too: a 60 s job with ttl 20000, `IN_PROGRESS`
  0.2 s after submission, answers status 404 at 30 s, and cancel 404 (`ttl_started_job:
  status at 30 s`, `cancel job`; `observation ttl on a started job`). On a warm worker
  submission and start nearly coincide, so the ttl origin for a started job (submission or
  start) is still not settled; the emulator counts ttl from each enqueue (submission, or a
  retry; **assumed**). ttl removes only queued or running jobs: a finished job is kept
  until retention, because Runpod's public send-requests docs say "After completion, results
  are retained for a fixed period separate from TTL".
- **Purge.** `purge-queue` removes queued jobs only (the running job is untouched and can
  be cancelled afterwards); a purged job's status → 404 (`purge_queue: status of purged
  job`, `cancel occupying job`).
- **runsync retention.** A completed runsync job's status → 404 70 s later
  (`runsync_retention: status after 70 s`), consistent with the documented 1 min.
- **runsync `wait` expiry.** When `wait` (2000 ms) elapses first, `/runsync` answers 200
  with the job's current status and `{id, status, delayTime}` (`IN_PROGRESS` here, no
  `executionTime` or `output`), and the job keeps running to `COMPLETED`
  (`runsync_wait_expiry`). A job still queued at expiry answers `IN_QUEUE` (**inferred**).
  The default `wait` is about 90 s, as documented: `run_without_input: runsync without
  input` answered `IN_PROGRESS` after about 90 s (`elapsedMs`) on a cold worker.
- **Cancel.** In progress → 200 `CANCELLED` with `{id, status, delayTime, executionTime}`,
  and status stays `CANCELLED` (`cancel_in_progress`). On a `COMPLETED` job → 200 with body
  `{status: "COMPLETED"}` (no `id`) plus one undocumented key; the job stays `COMPLETED`
  (`cancel_completed: cancel completed job`, `status after cancel`).
- **Retry of a completed job** → 400 problem+json; the job stays `COMPLETED` with its
  output (`retry_completed: retry completed job`, `status after retry`). Consistent with
  the docs (FAILED/TIMED_OUT only).
- **Failure.** A handler that raises ends `FAILED` (`fail_status: fail status 2 FAILED`).
- **Execution timeout.** Enforced, and a job past it ends `FAILED`, not `TIMED_OUT`: a
  60 s job against endpoint `timeout` 10000 alone (`execution_timeout_then_retry: endpoint
  10000 no policy status 2 FAILED`, `executionTime` 10608) and against
  `policy.executionTimeout` 10000 alone, with the endpoint PATCHed to 0 (`policy 10000
  endpoint 0 status 3 FAILED`, `executionTime` 16734; `observation execution timeout
  enforcement`). The FAILED body has the usual shape, `{id, status, delayTime,
  executionTime}` plus two undocumented keys. This **contradicts** the docs' `TIMED_OUT`
  status for a timed-out job; the emulator ends it `FAILED` and keeps `TIMED_OUT` only in
  its list of documented statuses (retry still accepts it). The first probe's 5 s limits
  on a 10 s job were never enforced; with 10 s limits they were, 0.6–6.7 s late (see the
  gaps below).
- **Timeout precedence.** `policy.executionTimeout` wins over the endpoint `timeout` in
  both directions: endpoint 10000 / policy 30000 → a 20 s job `COMPLETED` (`executionTime`
  20095; `endpoint_timeout_precedence: endpoint 10000 policy 30000 status 2 COMPLETED`),
  endpoint 30000 / policy 10000 → `FAILED` (`executionTime` 12794; `endpoint 30000 policy
  10000 status 2 FAILED`; `observation timeout precedence`). With no policy the endpoint
  `timeout` applies (above). So the effective execution timeout is `policy.executionTimeout`
  when sent, else the endpoint's `timeout` when greater than 0 (0, the live default, sets
  none), else the documented 600000 ms (that default is not probed); it runs from
  `IN_PROGRESS` and is computed when an attempt starts. (The scenario's precedence
  booleans key on `TIMED_OUT`, so all read `false`; the statuses carry the answer.)
- **The next job waits for a timed-out job's worker.** After the endpoint-only timeout,
  the policy-only job queued (`execution_timeout_then_retry: policy 10000 endpoint 0
  status 1 IN_QUEUE`) and started 20083 ms after submission; after the policy-only
  timeout, the retried attempt queued about 26 s (both start times from `delayTime` and
  `elapsedMs`). The emulator models this minimally: a timed-out attempt's slot stays busy
  for the rest of its scripted `executionMs`, at most 25 000 ms
  (`TIMED_OUT_SLOT_HOLD_MS`, derived from the ~22–27 s above: an observed value, not a
  contract), then a RELEASE timer frees it, even if the job has since been retried or
  removed. During the hold `workers.running` counts the slot and `jobs.inProgress` does
  not (**assumed**: health was not read during a hold live). See the gaps for how the
  timing differs.
- **Retry after a timeout.** `POST /retry` on the timed-out job → 200 `{id, status:
  "IN_QUEUE"}` (`execution_timeout_then_retry: retry`). The status right after the retry
  showed `IN_QUEUE` with `{id, status}` plus two undocumented keys (`after retry status 1
  IN_QUEUE`; names not recorded), where a fresh job's `IN_QUEUE` showed none; the emulator
  does not invent them (`compare_jobs` ignores dropped keys). The job then goes `IN_QUEUE` →
  `IN_PROGRESS` → `FAILED` (`after retry status 1 IN_QUEUE`, `retry attempt status 1
  IN_QUEUE` … `retry attempt status 3 FAILED`; `observation retry after timeout`). The
  retried attempt's `delayTime` (63593) runs from the **original submission**, not from
  the retry: it equals the attempt's start minus the first submission. Its execution
  deadline is fresh per attempt (`executionTime` 12303 against 10000). The emulator does
  both: `delayTime` = attempt start − original submission, and a new deadline per attempt.
- **Statuses seen:** `IN_QUEUE`, `IN_PROGRESS`, `COMPLETED`, `FAILED`, `CANCELLED`; no
  status outside the documented list appeared in any scenario. `TIMED_OUT` was never
  observed, not even for jobs that exceeded their execution timeout (they end `FAILED`,
  above), so it stays in the list on the docs' word only.

Known gaps (the emulator differs from live; `timings` are evidence, not contract, so
replay does not compare them):

- **Enforcement slack.** Live ended timed-out jobs 0.6–6.7 s after the limit
  (`executionTime` 10608, 16734, 12303, 12794 against 10000); the emulator ends them
  exactly at the limit.
- **How long the worker stays busy.** Live freed the worker about 22–27 s after a
  timeout, earlier than the handler's 60 s sleep would have ended (consistent with the
  worker being stopped and replaced rather than the handler running on; not observed
  directly). The emulator holds the slot for the rest of the scripted `executionMs`, at
  most 25 000 ms (a fixed value inside the observed range, not a model of the
  replacement), so its `delayTime` after a timeout differs a little (replay: 25000 and
  60000 against live 20083 and 63593). Without the cap, a huge `executionMs` would hold
  the slot (and block the endpoint) indefinitely.

Inconclusive:

- **ttl origin for a started job** (submission or start; see "ttl expiry").
- **`/run` retention (30 min).** The slow `run_retention` scenario was skipped. Plan 2
  removes a completed `/run` job 30 min after completion (docs) and answers its status
  with 404, as for the other removals (**assumed** by analogy).

#### `/stream` and the OpenAI route

Results of the live probe of 2026-12-06 (Plan 3, Task 6): CPU endpoints running
`conformance/handler/handler.py` on its stream and openai profiles, and one GPU endpoint
running the public vLLM worker image `runpod/worker-v1-vllm:v2.30.3` with
`Qwen/Qwen2.5-0.5B-Instruct` as the positive control. Plan 4 implements these rules and
promoted the fixtures; they replay except for the steps the known gaps below name.

`/stream` (`GET /v2/{id}/stream/{jobId}`), settled unless marked:

- **Shape.** 200 `application/json` `{"status": <job status>, "stream": [{"output": <one
  yield>}, ...]}` in every state, as `runpod-python`'s `Job.stream()` expects
  (`stream_lifecycle`, every read). This **contradicts** the docs' example, a bare JSON array
  of `{metrics, output}` chunks.
- **One shared cursor.** A read returns the chunks no reader has received yet, and removes
  them for every reader: with readers A and B alternating, each chunk reached exactly one of
  them (`stream_lifecycle: observation stream ordinals by read`); after completion the first
  late read returned all three chunks and the second `[]` (`stream_late_reader`).
- **Reads wait.** With no unread chunk and the job not finished, a read waits for the next
  chunk or the end, at most about 10 s: a read of a queued job answered `{"status":
  "IN_QUEUE", "stream": []}` after 10.1 s (`stream_lifecycle: queued reader A read 1`), and
  reads of a running job answered about 2 s later with the one chunk the handler had just
  yielded (`lifecycle reader A read 2`…). A read of a finished job answers at once. The
  10 s is a `timings` value (evidence, not contract).
- **Finished jobs.** Once the job is terminal, a read returns any unread chunks with the
  final status, then `[]` from then on (`stream_lifecycle: completed reader A read 1`,
  `stream_late_reader`). Chunks yielded before a failure, a cancel or an execution timeout
  stay readable before the end; after it, reads answer `FAILED` or `CANCELLED` with `[]`
  (`stream_failure_retry`, `stream_cancel_timeout`). The failure's error is not in the
  stream.
- **Ending after the last chunk.** The read woken by a completing job's last chunk answered
  `IN_PROGRESS` with it, and the `/status` right after `COMPLETED` (`stream_lifecycle:
  lifecycle reader B read 2`, `lifecycle status 4`). A failing job was still `IN_PROGRESS`
  right after its last chunk and `FAILED` about 0.4 s later (`stream_failure_retry: first
  attempt status 2`, `first attempt status 3`; `retry attempt status 1`, `status 2`). So a
  scripted stream's last chunk is due as the attempt ends when it completes, and one
  interval before the end when it fails (n chunks over n + 1 intervals).
- **`FAILED` carries `error`.** A `FAILED` `/status` body has a string `error` key, for a
  handler that raised and for an execution timeout alike (`stream_failure_retry: first
  attempt status 3`, `retry attempt status 2`; `stream_cancel_timeout: timeout trial
  status 9`). This names one of the `FAILED` body's undocumented keys (see "Shapes" under
  "Job API"); the value was masked, so its text is the emulator's own. The other key is
  still unnamed.
- **Final output.** With `return_aggregate_stream` off, a streaming job's `/status` and
  `/runsync` `output` is `[]`; with it on, the list of every yield, in order
  (`stream_aggregate`: `aggregate on status 2 COMPLETED`, `runsync aggregate on`, `runsync
  aggregate off`). `/status` while streaming has the usual `IN_PROGRESS` shape, no output.
- **Retry.** A retried stream job streams the new attempt's chunks from its first yield
  (ordinal 0 again) (`stream_failure_retry: after retry reader A read 1`,
  `observation stream retry`). The first attempt had been read to the end, so whether a
  retry discards unread chunks of the old attempt is **not settled**; the emulator discards
  them (**assumed**).
- **Non-streaming job.** 200 with the job's status and `[]`; its output appears only on
  `/status` (`stream_errors: plain job reader A read 1`).
- **Errors.** An id not in Runpod's format → 400 problem+json, like `/status`
  (`stream_errors: unknown job reader A read 1`); another endpoint's job id → 404
  problem+json (`other endpoint reader A read 1`).
- **ttl on a finished job.** A completed stream job with `policy.ttl` 10000 was still
  readable (`COMPLETED`, `[]`) 12 s later (`stream_errors: after ttl reader A read 1`),
  consistent with ttl removing only unfinished jobs (see "ttl expiry").

Known gaps for `/stream` (the emulator differs from live; `timings` are not compared):

- **Timeout enforcement on a streaming job.** A 10-chunk job at 2 s per chunk with
  `policy.executionTimeout` 5000 streamed 9 chunks and ended `FAILED` about 21 s after
  submission (`stream_cancel_timeout: timeout trial status 9`), far later than the slack
  seen for 10 s limits (see "Enforcement slack"). The emulator ends it exactly at the limit,
  so the trial's later reads cannot replay (exempt: `timeout trial reader A read 3`–`9`,
  `timeout trial status 3`–`9`).
- **Slot after a cancel.** With one worker, the job queued behind a cancelled streaming job
  started about 10.2 s after the cancel (`stream_lifecycle: lifecycle reader A read 1`
  answered `IN_QUEUE` after its 10 s wait, `lifecycle status 1` `IN_PROGRESS`), but in
  `stream_cancel_timeout` the next job started about 2.5 s after one (`timeout trial reader
  A read 1`). Two samples disagree, so the emulator keeps freeing the slot at the cancel,
  and the six `stream_lifecycle` reads from `lifecycle reader A read 1` to `lifecycle reader
  B read 2` are exempt from replay (they see each chunk one read earlier).

The OpenAI-compatible route (`/v2/{id}/openai/v1/...`), settled unless marked:

- **Every call is one job.** `POST chat/completions`, `POST completions` and `GET models`
  each add exactly one job to `/health` (`openai_custom_worker`, `openai_shaped_worker`,
  `openai_vllm`: `observation <request> health delta`). The job's input is
  `{"openai_route": <route>, "openai_input": <the request body as sent>}`, with `<route>`
  `/v1/chat/completions`, `/v1/completions` or `/v1/models`, and `openai_input` `{}` for
  `models` (`openai_shaped_worker`, every 200 step's `openaiRoute` and `inputShape`). No
  field is added or dropped: `stream` is present only when the client sent it.
- **Refused before any job**, as on the job API: no auth → 401, unknown endpoint → 404,
  paused endpoint → 409 `ENDPOINT_PAUSED`, all `application/problem+json`, health
  unchanged (`chat without auth`, `chat unknown endpoint`, `chat paused endpoint` in each
  OpenAI fixture). The bare key works like `Bearer` (`chat bare auth`).
- **Non-streaming response.** The worker's single yield, a JSON object, becomes the 200
  `application/json` body unchanged, extra fields included (`openai_shaped_worker: chat
  stream omitted`, `completions`, `models`; `openai_vllm` likewise). A worker whose handler
  returns a plain object, not a yield, gives a 502 `text/html` page even though its job
  completes (`openai_custom_worker: chat stream omitted`, `models`). The probe's yielding
  handler also aggregated, so whether the route reads the stream or the aggregated output is
  **not settled**; the emulator serves the first streamed chunk (**assumed**), and a job
  with more than one chunk on a non-streaming call is **not probed** (the emulator still
  serves the first).
- **Streaming response.** 200 `text/event-stream`. On vLLM, events are `data: <JSON
  chunk>` ending with `data: [DONE]` (`openai_vllm: chat stream true`), so the worker's
  chunks are passed through as SSE text (**inferred**: the vLLM worker's yields were not
  recorded). A yield that is a JSON object rather than SSE text gives one event `data:
  {"error": {"message", "type"}}` (`openai_shaped_worker: chat stream true`); its message
  text was masked, so the emulator's wording is its own. A worker with no yields gives no
  events; the connection closed after 10.3 s (`openai_custom_worker: chat stream true`).
  When the headers are sent, whether a non-object, non-string yield also gives the error
  event, and whether the response ends after it are **not probed**.
- **Failed job.** A job that fails (vLLM with an unknown model or a request without
  `messages`) gives a 502 `text/html` page and counts as `failed` on `/health`
  (`openai_vllm: chat unknown model`, `chat missing messages`), not an OpenAI-style error.
- **Client disconnect.** Closing a streaming request after its first event does not cancel
  the job; it completes (`openai_vllm: observation chat disconnect health delta`).
- **Not probed:** how long the route waits for a queued job before giving up, and what it
  answers then; `/v1/...` paths other than the three above. Plan 4 decides these as
  **assumed** rules: no route-level wait limit, other paths a blocking 501
  (`jobs.openai.other`).
- **Assumed by Plan 4** where the probe was silent: a malformed, non-object or empty body
  gets the 422 `/run` gives, before any job; the job API's 10 MiB body limit applies; only
  `stream: true` streams (any other value, or none, is a non-streaming call); a streaming
  response sends its headers at once; any non-string yield on a streaming call gives the
  error event, after which the response ends; and a streaming response ends when the job is
  terminal and every chunk is written.

Known gap from the same probe, outside the job API:

- **A CUDA floor on GPU endpoints from a template.** The vLLM endpoint, created from a
  template with a `gpu` block of `pools` only, came back with a string
  `gpu.minCudaVersion` (value masked; `openai_vllm: create endpoint`, `create paused
  endpoint`), where the Endpoint table expects `null` when none is sent. The value and its
  source (image, template or a platform default) are unknown, so the emulator keeps `null`
  and the two steps are exempt from replay; a later probe can record the value.

#### Unverified items

Each row of the unverified-item map in `conformance/README.md`:

| Unverified item | Verdict |
|---|---|
| `/runsync` response when `wait` expires | **settled**: 200, current status (`IN_PROGRESS`), `{id, status, delayTime}`; the job continues (`runsync_wait_expiry: runsync sleep 10 wait 2000`) |
| completeness of status list | **settled** for the paths exercised: only documented statuses appeared (`IN_QUEUE`, `IN_PROGRESS`, `COMPLETED`, `FAILED`, `CANCELLED`); `TIMED_OUT` never appeared, not even on a timeout (**contradicts** the docs: a timeout ends `FAILED`); kept in the list per the docs, never produced |
| response after retention / ttl expiry | **settled** for runsync retention (404, `runsync_retention: status after 70 s`) and queued ttl expiry (404, `ttl_expiry_in_queue: status after ttl`); **inconclusive** for `/run` retention (`run_retention` skipped: Plan 2 uses the documented 30 min and 404) |
| does ttl remove a started job | **settled**: yes, status and cancel 404 after the ttl (`ttl_started_job: status at 30 s`, `cancel job`). The job started at once on a warm worker, so the ttl origin (submission or start) stays **inconclusive**; settling it would need a job queued ~15 s first (not done) |
| bare key vs `Bearer` on job API | **settled**: both accepted, none → 401 (`job_auth_forms`) |
| execution timeout enforced at all | **settled**: yes, 10 s limits on 60 s jobs, from the endpoint `timeout` alone and from `policy.executionTimeout` alone, 0.6–6.7 s late; the job ends `FAILED` (**contradicts** the docs' `TIMED_OUT`) (`execution_timeout_then_retry: endpoint 10000 no policy status 2 FAILED`, `policy 10000 endpoint 0 status 3 FAILED`) |
| endpoint timeout vs `policy.executionTimeout` | **settled**: the policy wins either way (`endpoint_timeout_precedence: endpoint 10000 policy 30000 status 2 COMPLETED`, `endpoint 30000 policy 10000 status 2 FAILED`) |
| deadlines on retry (origin, reset or not) | **settled**: retry → 200 `IN_QUEUE`, then `IN_PROGRESS` → `FAILED`; a fresh execution deadline per attempt, and `delayTime` counted from the original submission (`execution_timeout_then_retry: retry`, `retry attempt status 3 FAILED`; `observation retry after timeout`) |
| error bodies for invalid job requests | **settled**: all problem+json; no `input` accepted (200), 11 MB → 400, unknown id → 400, cancel of COMPLETED → 200 no-op, retry of COMPLETED → 400 (`run_without_input`, `run_oversized`, `missing_job_status`, `cancel_completed`, `retry_completed`) |
| run on a paused (`workers.max` 0) endpoint | **settled**: 409 `ENDPOINT_PAUSED` before validation (`health_shape: run on a paused endpoint`) |

### Scripting and test clock (control API)

A behavior describes one job:

```json
{"worker": "scripted", "queueDelayMs": 0, "executionMs": 0, "outcome": "COMPLETED", "output": {"text": "hi"}, "error": null,
 "stream": null, "returnAggregateStream": false}
```

`outcome` is `COMPLETED` or `FAILED`. Timeouts come from `executionMs` exceeding the
effective timeout, so the real policy path runs. `stream`, a list, makes the job a
generator: its chunks are yielded evenly over `executionMs`, the last as the attempt ends
(one interval before the end for a `FAILED` outcome), and its `output` is `[]`, or every
chunk with `returnAggregateStream`; `output` must then be unset. `/stream` reads the
chunks, and the OpenAI route relays them (an object chunk as the non-streaming answer,
string chunks as SSE text). The schema is extensible: later fields (worker-image
reference) are added, never repurposed.

`worker` defaults to `"scripted"`. Set it to `"external"` to let a developer-started
worker take the attempt after `queueDelayMs` elapses. The control API returns 422 if
an external behavior sets `executionMs`, `outcome`, `output`, `error`, `stream` or
`returnAggregateStream` to a non-default value.

- `PUT /_emulator/v1/endpoints/{id}/default-behavior`. Without one, jobs complete
  immediately with `output` equal to `input`.
- `POST /_emulator/v1/endpoints/{id}/behaviors`: append one-shot behaviors, bound in
  submission order. **Guaranteed only for jobs submitted sequentially.**
- `POST /_emulator/v1/jobs/{jobId}/retry-behavior`: the behavior a specific job's next
  retry uses.
- `GET /_emulator/v1/endpoints/{id}/jobs` lists each job with input, policy, status history
  and timestamps. `workerId` identifies the worker that took the current external attempt,
  including after it ends, and is `null` otherwise. Sensitive fields (`s3Config`
  credentials, auth headers) are redacted.
- `GET /_emulator/v1/endpoints/{id}/workers` lists the workers that have polled a
  queue-based endpoint for jobs (`job-take` or `job-take-batch`), each
  `{"workerId", "firstPollAt"}` (emulator clock ms), in first-poll order. A `job-stop`
  poll alone does not list a worker. It means a worker began polling, not that its handler
  is warm or that it is still alive. Reset and endpoint deletion clear it; an unknown
  endpoint is 404 and a load-balanced one 409. `deploy_endpoint` uses it for readiness.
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
- `.worker_env(endpoint_id, api_origin=None)` returns the environment that points an
  SDK worker at the worker routes (Plan 5);
- a control client: `set_default_behavior`, `queue_behaviors`, `set_retry_behavior`,
  `advance(ms)`, `jobs(endpoint_id)`, `reset`;
- readiness wait on `GET /_emulator/v1/health`;
- `.network` and `.internal_api_origin`: the emulator joins the caller's Docker network or
  one it creates (and removes on `stop()`), under the alias `serverless-emulator` unless
  the caller sets one, so containers on that network reach the API at
  `internal_api_origin`;
- `.deploy_endpoint(body, *, volumes=(), gpu=False, wait=True, ready_timeout=300.0) ->
  Deployment` (Plan 9): creates the endpoint through the management API, then starts
  `workers.max` worker containers on `.network` from the **created endpoint's** `image`,
  `env`, `entrypoint` and `cmd` (a template's included), with platform variables
  (`RUNPOD_POD_ID`, `RUNPOD_ENDPOINT_ID`, the `worker_env()` set on a queue-based endpoint,
  `PORT`/`PORT_HEALTH` defaulting to 80 on a load-balanced one) winning over the
  endpoint's `env`. A queue-based endpoint's default behavior becomes
  `{"worker": "external"}`; a load-balanced endpoint's workers are registered by their
  network alias before they start. Worker ids are `<endpoint id>-w<n>` and name the
  alias, `RUNPOD_POD_ID`, the registration and the container labels. Readiness is the
  worker roster (queue-based) or a `ready` health check (load-balanced); `wait=False`
  returns before it, so requests see the cold start. A failure at any step removes the
  containers and the endpoint, then re-raises. The fleet is fixed at deploy time; no
  autoscaling is emulated. `Deployment` has `id`, `type`, `endpoint`, `url`,
  `worker_ids`, `wait_ready()`, `logs(worker_id)` and an idempotent `delete()`;
  `.stop()` deletes live deployments first.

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
   It also runs, under the manual clock, `Job.output(timeout=...)` and `run_sync` across
   a clock advance (the SDK polls on wall-clock time), a scripted `FAILED` and a timeout
   surfacing as `JobError`, and an invalid management request surfacing as `QueryError`.
4. **SDK worker test (`tests/sdk/`).** Runs real workers from the pinned `runpod` 2.4.1
   SDK in subprocesses and exercises every worker route. This is a deliberate exception to
   goal 5. Fidelity means the pinned SDK worker runs correctly against the emulator.
   Worker routes follow the public SDK source and use **assumed** rules where live
   conformance observations are unavailable.
5. **Spec drift.** CI fetches the live spec; a digest change fails the job so the pin is
   bumped deliberately.
6. **Registry coverage.** Every `supported` registry row has a fixture.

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
- **Not allowed:** Runpod's internal repos, internal hostnames, internal service names,
  internal data-warehouse, chat, or issue-tracker content, real endpoint/template/user
  ids, API keys, or behavior known only from inside Runpod.

The builder works in an environment that can read internal repos; it must not consult
them for this project. Where public sources are silent, the emulator follows the
conformance observations or documents the gap.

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

Each maps to a seam: `/status-sync`, webhooks, `lowPriority` (registry rows +
scheduler); load-balanced endpoints (shipped: [design-load-balanced.md](design-load-balanced.md));
container-backed workers launched by the emulator from the developer's image (worker);
input-matched behaviors for concurrent tests (behavior selection); GraphQL/`runpodctl`
and other resources (surface modules); Testcontainers modules for other languages
(control API); scriptable rate limiting (429 with Retry-After and the RateLimit header format the SDK parses; see Constraints and facts) so users can test their backoff (control API + a middleware on each surface).

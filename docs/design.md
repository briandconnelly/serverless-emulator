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
  implemented or, when it needs Runpod's catalog or account state, marked `ignored` (a
  known gap, flagged with `X-Emulator-Warning`; see "Management prose rules").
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
| `cmd` | request+transform | always returned, deconstructed from `args`. JSON-object `args` → its `cmd` list; shell-string `args` → split into arguments with POSIX shell rules (spec: "treated as CMD and split into arguments"; splitting rules **assumed**; unsplittable string → 400, **assumed**); `""` → `[]`. An `args` string that parses as a JSON object of any other form (other keys, or values that are not lists of strings, e.g. `{"foo":1}`) is a 400 rather than a shell string (spec: "Two shapes are accepted"; reading **assumed**; rule `args-shape`). |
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

PATCH merges per the "PATCH merge table" below; the resulting template is checked against
the "Management prose rules". DELETE of a template bound to an endpoint is a 400 (rule
`template-delete-bound`; see "Bound template").

#### Request-to-resource mapping: Endpoint

How each property of `#/components/schemas/Endpoint` is produced from a
`CreateEndpointRequest` (and, for PATCH, from the stored endpoint merged with an
`UpdateEndpointRequest`). Same sources and **assumed** convention as the Template table.
The implementation (`to_endpoint_resource`) and its tests follow this table.

Order on create: validate the raw body; resolve the endpoint kind from `type`; apply the
operation defaults (conditional defaults below); resolve `templateId`; fold
`entrypoint`/`cmd` into `args`; check the "Management prose rules"; validate the resulting
resource against `Endpoint`. Order on PATCH: validate the raw body; resolve `templateId`
into body fields; merge per the "PATCH merge table"; fold `entrypoint`/`cmd`; re-evaluate
conditional defaults; check the prose rules; validate the resource.

| Property | Source | Value / rule |
|---|---|---|
| `id` | server | new emulator id, immutable |
| `name` | request | copied |
| `type` | request | copied (required on create, immutable). Only `QUEUE` has an endpoint kind; `LOAD_BALANCER` is a blocking unsupported feature (501, also with strict mode off) |
| `requestUrls` | server | built per request by the endpoint kind. `QUEUE`: `run`, `runSync`, `status`, `stream`, `cancel`, `retry`, `purgeQueue`, `health` under `<base>/v2/<id>/` with the spec's paths (`runsync`, `status/{job_id}`, `purge-queue`, ...; `{job_id}` is a literal placeholder, as in the spec's examples). `<base>` is `EMULATOR_PUBLIC_URL` (trailing `/` stripped) if set, else `<scheme>://<Host header>` of the request being answered |
| `image`, `registry` | request / template / default | body, else the template's (see Template resolution); `registry` otherwise `null` (**assumed**, the spec's examples return `null`) |
| `args`, `entrypoint`, `cmd` | request+transform | as in the Template table: `args` stored, `entrypoint`/`cmd` deconstructed and always returned (`BaseContainerConfig.args`: "Responses always return both representations"). Without body or template value, `args` is `""` (**assumed**) |
| `disk` | request / template / default | body, else the template's, else `20` (**assumed**: the spec's create examples omit `disk` and their responses show `20`) |
| `ports` | request / template / default | body, else the template's, else `[]` (**assumed**) |
| `env` | request+template | the template's env merged per key with the body's, body winning; otherwise body, else `{}` (**assumed**) |
| `gpu` | request | GPU endpoints only; omitted on CPU endpoints (spec's CPU example). `pools` copied; `excludedTypes` copied, omitted when not sent (**assumed**, per the spec's examples); `count` copied, default `1` (spec default); `allowedCudaVersions` copied, else seeded from the template (see below), else `[]` ("Empty means any version"); `minCudaVersion` copied, else `null` ("Null means no floor") |
| `cpu` | request+transform | CPU endpoints only; omitted on GPU endpoints ("omitted for GPU endpoints"). Each entry keeps `id` and `vcpuCount` in submitted order and gains `memory` = `vcpuCount` × the flavor's GB per vCPU (spec: "derived from the selected flavor's catalog RAM multiplier"). Multipliers from the public CPU types table at <https://docs.runpod.io/sdk/configuration/cpu-types>: `cpu3c` 2, `cpu5c` 2, `cpu3g` 4. Any other flavor (including `cpu5g`, used in the spec's examples) is accepted with an `X-Emulator-Warning` and uses 4 GB per vCPU (**assumed**). The spec's own CPU example (`cpu5c`, 4 vCPU, `memory: 16`) disagrees with the docs table; the docs table wins until the probe observes the real value |
| `workers.min` | request / default | copied; default `0` (spec default) |
| `workers.max` | request / default | copied; default `3` (spec default) |
| `workers.idleTimeout` | request / conditional default | copied; default `10` (spec default) except for a `QUEUE` endpoint scaling on `REQUEST_COUNT`, where sending it in the request (create or PATCH) is a 400 and the stored value is omitted from responses (`EndpointWorkers.idleTimeout`: "rejected on create/update and omitted from responses for that combination"). The value is always stored: the default `10` is stored even on a `REQUEST_COUNT` create, and a PATCH switching to `REQUEST_COUNT` keeps the stored value (default or explicit) and only hides it. A PATCH switching back to `QUEUE_DELAY` shows the stored value again (**assumed**, to be probed) |
| `workers.initTimeout` | request / default | copied; `null` when unset ("the endpoint setting, or null if none is set") |
| `scaling` | request | copied (required on create; replaced whole on PATCH) |
| `dataCenterIds` | request / default | copied; `[]` when omitted ("Omit or pass an empty array to let the scheduler choose"; the spec's CPU example returns `[]`) |
| `mounts` | request / default | always an object with all three lists `network`, `global`, `external`, each `[]` unless set (`EndpointMounts` requires all three). A list sent in `mounts` replaces that list; sending the deprecated `networkVolumes` without `mounts.network` sets `mounts.network` to `[{"volumeId": id}, ...]` |
| `networkVolumes` | derived | the `volumeId`s of `mounts.network`, in order (the spec's example shows the two agreeing) |
| `timeout` | request / default | copied; default `300000` (spec default) |
| `flashboot` | request / default | copied; default `"OFF"` (spec default) |
| `createdAt` | server | UTC time of creation, RFC 3339 with `Z`, second precision (precision **assumed**) |
| `costCenter`, `tags`, `userId`, `version` | none | omitted (each is documented as absent or omitted when unavailable or unknown) |

**Conditional defaults.** `workers.idleTimeout` (above) is the only schema default with a
prose rule restricting it in some configurations. The prose rejects only a value sent in
the request and hides a stored one, so no stored field ever becomes forbidden after a
merge, and records need not track which fields came from defaults.

**Template resolution** (`templateId` on `CreateEndpointRequest`). Unknown id → 404
`template not found`; a template with `serverless: false` → 422. The template's `image`,
`args`, `disk`, `ports`, `env` and `registry` (as its `Template` resource shows them) fill
body fields that are absent, except `env`, merged per key with body values winning. For a
create with a `gpu` block that omits both `gpu.allowedCudaVersions` and
`gpu.minCudaVersion`, the template's `allowedCudaVersions` seeds `gpu.allowedCudaVersions`.
`startSsh`/`startJupyter` and the template's other fields are ignored. The values are
copied, so later template edits do not affect the endpoint, and `templateId` is not
stored. On PATCH (`UpdateEndpointRequest.templateId`) the same container settings apply as
if sent in the PATCH body, `env` being the template's merged with the body's and replacing
the endpoint's; no CUDA seeding (the PATCH description names only container settings).

**Bound template** (**assumed**; Task 10's `template_delete_bound` and `endpoint_crud_queue`
scenarios settle it). `deleteEndpoint` "permanently deletes a serverless endpoint and its
bound template". The spec never names the bound template, but it rules out the template
named by `templateId`: that may be a public catalog template, its settings are "resolved at
create time", "later template edits do not affect the endpoint", and on PATCH "no link to
the template is retained". So the bound template is one created for the endpoint: on
create the emulator stores a serverless template named `<endpoint name> (endpoint <id>)`
(name **assumed**) holding the endpoint's resolved container settings, records its id as
`bound_template_id`, keeps its name and container settings in step on PATCH (so the name
follows an endpoint rename, **assumed**), and deletes it with the endpoint. It is an
ordinary template, so it appears in `GET /v2/templates` (**assumed**). A source template
referenced by `templateId` is never deleted with the endpoint. `deleteTemplate` is
"Rejected if the template is currently referenced by a pod ... or bound to a serverless
endpoint" (400, "Template is in use by a pod or serverless endpoint and cannot be
deleted"): since a source template is copied, not linked, only a bound template is ever
in use, so `DELETE /v2/templates/<bound id>` is a 400 while its endpoint exists and
deleting a source template succeeds (rule `template-delete-bound`).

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
  so the resource shows its unset value (`[]`, `null` or `""` per the mapping tables).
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
`UpdateTemplateRequest` and from the ten template/serverless operation descriptions. Each
has a registry row `management.rule.<slug>` and lives in `management/rules.py` (except
`template-delete-bound`, checked by the DELETE route). Supported rules answer 400 with
the detail shown; the slug, trigger and detail are stable (Task 9 conformance steps
exercise each). Ignored rules need Runpod's catalog or account state: the request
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
| `args-shape` | supported | template and endpoint create, PATCH | resulting `args` is an unsplittable shell string, or a JSON object not of the `entrypoint`/`cmd` form | `args is not a valid shell command string.` / `args must be a shell command string or a JSON object of the form {"entrypoint":[...],"cmd":[...]} holding lists of strings.` | `BaseContainerConfig.args`: "Two shapes are accepted." |
| `args-command-agree` | supported | template and endpoint create, PATCH | body has `args` and an `entrypoint` or `cmd` that differs from `args` deconstructed | `args and entrypoint/cmd must describe the same command when sent together.` | "Supplying `args` together with `entrypoint` or `cmd` is allowed only when they describe the same command" |
| `template-delete-bound` | supported | template DELETE | the template is an endpoint's bound template | `Template is in use by a pod or serverless endpoint and cannot be deleted` (the spec's 400 description, verbatim) | deleteTemplate: "Rejected if the template is currently referenced by a pod ... or bound to a serverless endpoint." |
| `gpu-excluded-types-catalog` | ignored | endpoint create, PATCH | body has `gpu.excludedTypes` | — | "Rejected with 400 if a value is not a GPU type in one of `pools`"; createEndpoint: "a selection that leaves none is rejected" |
| `cpu-vcpu-flavor` | ignored | endpoint create, PATCH | body has `cpu` | — | `vcpuCount`: "Must be valid for the selected CPU flavor" |
| `cpu-disk-limit` | ignored | endpoint create, PATCH | CPU endpoint, on create (also with `disk` omitted) or when the PATCH sends `disk`, `cpu` or `templateId` | — | `BaseContainerConfig.disk`: "On CPU, bounded by the selected vCPU count times `maxContainerDiskGbPerVcpu` ...; a larger value is a 400." |
| `network-volume-per-data-center` | ignored | endpoint create, PATCH | body sets more than one network volume | — | `EndpointMountsInput.network`: "at most one per data center" |
| `ecr-delegation` | ignored | endpoint create, PATCH | resulting image is in a private Amazon ECR registry with no `registry`, on create or when the PATCH sends `image`, `registry` or `templateId` | — | createEndpoint: "must be covered by one of your ECR delegations ...; otherwise the create returns 400"; updateEndpoint: "a patch that changes neither `image` nor `registry` is not" |
| `flashboot-tier-limit` | ignored | endpoint create, PATCH | the request turns FlashBoot on | — | createEndpoint/updateEndpoint 409: "the account is at a usage tier limit on endpoints with FlashBoot enabled" |

Not rules here: duplicate `cpu` entries ("Exact duplicate configurations are rejected"),
`excludedTypes` without `pools`, "At most one global volume" and "At most one external
volume" are enforced by the schema (`uniqueItems`, `dependentRequired`, `maxItems: 1`;
422). Template resolution's 404/422 is in "Template resolution".
Ownership (public catalog templates → 404 on PATCH/DELETE), pods and organization roles
(403) have no emulator counterpart.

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

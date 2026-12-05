# Serverless Emulator — Plan 1: Foundation, Conformance Probe, Management API

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A public repo containing the emulator's foundation (spec loading, feature registry, strict mode, problem+json errors, auth), a working management API for templates and queue-based endpoints, and a conformance harness that has probed real Runpod and committed the fixtures Plan 2 is written from.

**Architecture:** One Python package served as two FastAPI apps in one process: the API app (management + later jobs) and the control app. Requests are validated against Runpod's public OpenAPI 3.1 document, fetched at build time and pinned by SHA-256. A feature registry declares what is supported; strict mode rejects the rest with 501. A conformance harness runs the same scenarios against real Runpod and the emulator and compares normalized response shapes.

**Tech Stack:** Python ≥ 3.12, uv, FastAPI, uvicorn, jsonschema ≥ 4.23 + referencing, httpx, pytest, ruff, ty, Docker, GitHub Actions.

**Spec:** `docs/design.md` in the new repo (copied from agent-home `docs/superpowers/specs/2026-12-04-serverless-emulator-design.md`). Read it before any task.

**Out of scope (Plan 2, written after Task 10's probe results):** job API, scheduler, clock, control-API scripting, Testcontainers module, SDK smoke test.

## Global Constraints

- Repo: `serverless-emulator`, public on Brian's GitHub, MIT license; local path `~/runpod/serverless-emulator`. Package: `serverless_emulator` under `src/`.
- `requires-python = ">=3.12"`. uv only; no `requirements.txt`. ruff for lint/format, ty for types.
- **Public-information rule (spec § Public-information rule):** only public sources — docs.runpod.io, the public OpenAPI document, public repos `runpod/runpod-python` and `runpod/runpodctl`, and conformance observations. Never read other repos under `~/runpod`. No internal hostnames, service names, real ids, API keys, Slack/Linear/warehouse content in code, tests, fixtures, docs, or commit messages.
- The OpenAPI document is **never committed**. Pin: URL `https://api.runpod.io/v2/openapi.json`, SHA-256 `ee63b7d169e48cfdd7bc7caf28c0c595c07bea8e9507c73cea67cbee6aa8f180` (observed 2026-12-04). If the live digest differs when you start, stop and tell Brian before bumping.
- Errors: content type `application/problem+json`, body per the spec's `ErrorResponse`: required `title`, `status`, `detail`; optional `errors` (list of strings like `"$: additional properties 'bogus' not allowed"`), `code`.
- 400 = malformed or conflicts with request rules; 422 = syntactically valid but fails schema validation (spec's `BadRequestError`/`UnprocessableEntityError`). 401 = missing/malformed bearer token.
- Pagination: query `cursor` (opaque; malformed or foreign → 422) and `limit` (1–1000, default 1000); responses carry `pagination: {nextCursor: string|null, hasNextPage: bool}`.
- Ports: API 8000, control 8001 inside the container.
- Commits: conventional (`feat:`, `fix:`, `chore:`, `test:`, `docs:`). Stage explicit paths.

## Review Focus

1. **Non-object JSON body** (`[]`, `"x"`, `null`, empty body) on any POST/PATCH → 400 problem+json, never 500. Test in Task 4.
2. **requestUrls behind Docker port mapping**: with no `EMULATOR_PUBLIC_URL`, URLs use the request's `Host` header exactly (including port); with it set, they use it. Test in Task 7.
3. **Resource deleted between pages**: walking a list with `cursor` while deleting items returns no duplicates and no 500. Test in Task 5.
4. **Repeat operations on a deleted id**: GET/PATCH/DELETE after DELETE → 404 problem+json. Test in Tasks 6 and 7.
5. **Spec unavailable at startup** (offline, no cache, or digest mismatch) → process exits with one line naming the pin URL and the expected digest, not a traceback. Test in Task 2.

---

### Task 1: Repository scaffold, two-app server, Docker image

**Files:**
- Create: `pyproject.toml`, `LICENSE` (MIT, Brian Connelly, 2026), `README.md`, `AGENTS.md`, `docs/design.md`, `.gitignore`, `Dockerfile`, `.github/workflows/ci.yml`
- Create: `src/serverless_emulator/__init__.py`, `src/serverless_emulator/__main__.py`, `src/serverless_emulator/config.py`, `src/serverless_emulator/app.py`
- Test: `tests/test_app.py`

**Interfaces:**
- Produces:
  - `EmulatorConfig` (frozen dataclass, **every field defaulted**): `api_key: str | None = None`, `public_url: str | None = None`, `strict: bool = True`, `clock: Literal["real", "manual"] = "real"`, `control_token: str | None = None`, `spec_path: Path | None = None`; `EmulatorConfig.from_env() -> EmulatorConfig` reading `EMULATOR_API_KEY`, `EMULATOR_PUBLIC_URL`, `EMULATOR_STRICT` (`"0"`/`"false"` → False), `EMULATOR_CLOCK`, `EMULATOR_CONTROL_TOKEN`, `EMULATOR_SPEC_PATH`.
  - `create_api_app(config: EmulatorConfig, state: EmulatorState) -> FastAPI`, `create_control_app(config: EmulatorConfig, state: EmulatorState) -> FastAPI` in `app.py`. `EmulatorState` is a dataclass whose **every field has a default** (later tasks add `spec: Spec | None = None`, `store: Store = field(default_factory=Store)`), so `EmulatorState()` keeps working as fields land.
  - `tests/conftest.py` fixtures `config` (`EmulatorConfig()`), `state` (`EmulatorState()`; Task 2 makes it load the spec), `api_client`, `control_client` (TestClients). Later tasks extend these fixtures rather than constructing apps by hand.
  - `python -m serverless_emulator` runs both apps on `0.0.0.0:8000` and `0.0.0.0:8001` via two `uvicorn.Server` instances under `asyncio.gather`.
  - `uv.lock` is committed.

- [ ] **Step 1:** Create the repo locally (`git init`, branch `main`). Copy the design doc to `docs/design.md`. Write `AGENTS.md` containing the Public-information rule verbatim from the spec, plus "Read docs/design.md and docs/plans/ before working." Copy this plan into `docs/plans/`.
- [ ] **Step 2: Write the failing test** `tests/test_app.py::test_control_health`: `TestClient(create_control_app(EmulatorConfig(), EmulatorState())).get("/_emulator/v1/health")` → 200, JSON `{"status": "ok"}`. And `test_api_unknown_route_is_problem_json`: GET `/nope` on the API app → 404, content type `application/problem+json`, body has `title == "Not Found"`, `status == 404`.
- [ ] **Step 3:** Run `uv run pytest tests/test_app.py -v` → FAIL (import error).
- [ ] **Step 4:** Implement `pyproject.toml` (hatchling build, deps `fastapi`, `uvicorn[standard]`, `jsonschema>=4.23`, `referencing`, `httpx`; dev group `pytest`, `ruff`, `ty`; ruff line length 100), `config.py`, `app.py` (register a catch-all 404 handler emitting problem+json — Task 4 generalizes it), `__main__.py`.
- [ ] **Step 5:** Run `uv run pytest -v` → PASS. Run `uv run ruff check . && uv run ruff format --check . && uv run ty check` → clean.
- [ ] **Step 6:** `Dockerfile`: `python:3.12-slim`, install uv, `WORKDIR /app`, `uv sync --frozen --no-dev`, `ENV PATH="/app/.venv/bin:$PATH"`, `EXPOSE 8000 8001`, `CMD ["python", "-m", "serverless_emulator"]`. (Task 2 adds the spec fetch.) Verify: `docker build -t serverless-emulator:dev . && docker run --rm -d -p 18001:8001 --name se serverless-emulator:dev && curl -s localhost:18001/_emulator/v1/health; docker rm -f se` prints `{"status":"ok"}`.
- [ ] **Step 7:** `ci.yml`: on push/PR — `uv sync`, ruff check, ruff format --check, ty check, pytest, `docker build`.
- [ ] **Step 8: Commit** `chore: scaffold serverless-emulator with API and control apps`.

### Task 2: Pinned spec loading and schema validation

**Files:**
- Create: `spec-pin.json` (`{"url": "...", "sha256": "..."}` from Global Constraints), `src/serverless_emulator/spec.py`, `scripts/fetch_spec.py`
- Modify: `Dockerfile` (run `scripts/fetch_spec.py --dest /opt/spec/openapi.json` at build; set `ENV EMULATOR_SPEC_PATH=/opt/spec/openapi.json`), `.gitignore` (`.cache/`), `src/serverless_emulator/__main__.py`
- Test: `tests/test_spec.py`, `tests/conftest.py`

**Interfaces:**
- Produces (in `spec.py`):
  - `class SpecError(Exception)` — message is one line naming URL and expected digest.
  - `load_spec(pin: Path = Path("spec-pin.json"), path: Path | None = None, cache_dir: Path = Path(".cache")) -> Spec` — if `path` given, read it; else use `cache_dir/openapi-<sha256>.json`, downloading via httpx if missing. Verifies SHA-256 of the raw bytes; mismatch or download failure → `SpecError`.
  - `class Spec`: `.document: dict`; `validate(ref: str, instance: object) -> list[str]` where `ref` is like `"#/components/schemas/CreateEndpointRequest"`; returns error strings `"<json-path>: <message>"` with `$` as root (e.g. `"$: additional properties 'bogus' not allowed"`, `"$.name: ..."`), empty list if valid. `apply_defaults(ref: str, instance: dict) -> dict` returns a copy with `default` values filled for absent properties, recursing into object properties and `allOf` members.
  - `tests/conftest.py` fixture `spec` (session-scoped `load_spec()`).
- Approach: build a `referencing.Registry` with the whole document as one `DRAFT202012` resource at URI `urn:runpod:openapi`; validate against `{"$ref": "urn:runpod:openapi" + ref}` with `Draft202012Validator`. Paths: format `error.absolute_path` as `$.a.b[0]`.

- [ ] **Step 1: Write failing tests:**
  - `test_valid_template_body_has_no_errors`: a minimal `CreateTemplateRequest` (name + image + serverless true — read the schema for required fields) → `[]`.
  - `test_unknown_field_reported`: same body plus `"bogus": 1` → one error starting with `"$"` and containing `"bogus"`.
  - `test_digest_mismatch_raises`: pin file with sha `"0"*64` and a tmp spec file → `SpecError` whose message contains the URL and `"0"*64`.
  - `test_apply_defaults_fills_flashboot`: `apply_defaults("#/components/schemas/CreateEndpointRequest", {...minimal...})["flashboot"] == "OFF"`.
  - `test_main_exits_cleanly_without_spec` (Review Focus 5): run `python -m serverless_emulator` in a subprocess with `EMULATOR_SPEC_PATH=/nonexistent` and no network-dependent fallback → exit code 2, stderr is a single line containing `api.runpod.io/v2/openapi.json`.
- [ ] **Step 2:** `uv run pytest tests/test_spec.py -v` → FAIL.
- [ ] **Step 3:** Implement `spec.py`, `scripts/fetch_spec.py` (thin CLI over `load_spec`, copying the verified file to `--dest`), and load the spec in `__main__` (catch `SpecError` → print message to stderr, `sys.exit(2)`); set `EmulatorState.spec` (declared `spec: Spec | None = None`; routes needing it assert it is loaded).
- [ ] **Step 4:** `uv run pytest -v` → PASS; ruff/ty clean; `docker build` succeeds.
- [ ] **Step 5:** Add CI job `spec-drift`: fetch live URL, compute SHA-256, fail with a message naming old and new digests if it differs from `spec-pin.json`.
- [ ] **Step 6: Commit** `feat: load pinned Runpod OpenAPI document and validate against it`.

### Task 3: Feature registry, strict mode, compatibility matrix

**Files:**
- Create: `src/serverless_emulator/registry.py`, `scripts/render_matrix.py`
- Modify: `README.md` (add `## Compatibility` section between `<!-- matrix:start -->` and `<!-- matrix:end -->`)
- Test: `tests/test_registry.py`

**Interfaces:**
- Produces:
  - `class Status(StrEnum)`: `SUPPORTED = "supported"`, `UNSUPPORTED = "unsupported"`, `IGNORED = "ignored"`.
  - `@dataclass(frozen=True) class Feature`: `id: str`, `surface: Literal["management", "jobs"]`, `description: str`, `status: Status`, `fixture_steps: tuple[str, ...] = ()`, `blocking: bool = False` (rejected even with strict off).
  - `FEATURES: tuple[Feature, ...]`; `get_feature(feature_id: str) -> Feature` (KeyError on unknown).
  - In `src/serverless_emulator/errors.py` (created here): `class ProblemError(Exception)` with `__init__(self, status: int, title: str, detail: str, errors: list[str] | None = None, code: str | None = None)` storing each as an attribute. Task 4 adds the handlers that render it.
  - `check_feature(feature_id: str, strict: bool) -> str | None` — supported → None; unsupported and (strict or blocking) → raises `ProblemError(501, "Not Implemented", detail=f"The emulator does not support {description} yet. See the compatibility matrix in the README.", code="emulator_unsupported")`; otherwise returns warning text for the `X-Emulator-Warning` header.
  - `render_matrix() -> str` — markdown table `| Feature | Surface | Status |` sorted by surface then id.
- Initial rows (Plan 1 marks management rows supported as their tasks land; `fixture` filled in Task 11):
  - `management.templates.{create,get,list,update,delete}`, `management.endpoints.{create,get,list,update,delete}` — SUPPORTED.
  - `management.endpoints.type.LOAD_BALANCER` — UNSUPPORTED, blocking.
  - `jobs.{run,runsync,status,cancel,retry,purge-queue,health}` — UNSUPPORTED until Plan 2.
  - `jobs.{stream,status-sync}` — UNSUPPORTED, blocking. `jobs.field.{webhook,lowPriority,s3Config}` — UNSUPPORTED.
- Additional rows: `management.endpoints.list.filters` (the `filters` query parameter) — UNSUPPORTED; `management.endpoints.catalog-ids` (GPU/CPU-flavor/datacenter ids not enumerated by the spec) — IGNORED (accepted with a warning).
- **How rows are enforced** (Tasks 6–8 apply this): every route calls `check_feature` for its operation row; every request field or query parameter with a row calls it when present; for rules (Task 8), each rule's **trigger predicate** — which may depend on the operation, present fields, or omitted fields — decides whether it applies, and an applicable UNSUPPORTED or IGNORED rule adds its warning to `X-Emulator-Warning` (multiple warnings joined with `; `).
- `Feature.fixture` is replaced by `fixture_steps: tuple[str, ...] = ()` — references `"<scenario>:<step label>"` that exercise the feature (Task 11 checks them).

- [ ] **Step 1: Failing tests:** `test_supported_returns_none`; `test_unsupported_strict_raises_501` (status 501, code `emulator_unsupported`); `test_unsupported_non_strict_returns_warning`; `test_blocking_raises_even_non_strict`; `test_matrix_in_readme_is_current`: the README text between the markers equals `render_matrix()`.
- [ ] **Step 2:** Run → FAIL.
- [ ] **Step 3:** Implement; `scripts/render_matrix.py` rewrites the README section in place.
- [ ] **Step 4:** Run → PASS; ruff/ty clean.
- [ ] **Step 5: Commit** `feat: add feature registry, strict mode and compatibility matrix`.

### Task 4: Problem+json errors, request bodies, auth

**Files:**
- Create: `src/serverless_emulator/errors.py`, `src/serverless_emulator/auth.py`, `src/serverless_emulator/bodies.py`
- Modify: `src/serverless_emulator/app.py`
- Test: `tests/test_errors_auth.py`

**Interfaces:**
- Produces:
  - `ProblemError` (from Task 3). Exception handler on both apps renders `application/problem+json` omitting `errors`/`code` when None. Handlers also convert FastAPI/Starlette 404, 405 and `RequestValidationError` into problem+json (405 title `"Method Not Allowed"`; `RequestValidationError` → 422 `"Unprocessable Entity"`).
  - `async def json_object_body(request: Request) -> dict` — empty, unparseable, or non-object JSON → `ProblemError(400, "Bad Request", detail="Request body must be a JSON object.")`.
  - `require_bearer(config) -> Callable` FastAPI dependency: missing/malformed `Authorization` (not `Bearer <non-empty>`) → `ProblemError(401, "Unauthorized", "Missing or malformed bearer token.")`; if `config.api_key` set and token differs → same 401. Applied to every API-app route; not to the control app.
  - `require_control_token(config)` dependency for the control app: if `config.control_token` set, header `X-Emulator-Control-Token` must match → else 401.

- [ ] **Step 1: Failing tests** on a throwaway route mounted in the test: `test_no_auth_401`, `test_bearer_empty_401`, `test_api_key_mismatch_401`, `test_api_key_match_ok`, `test_non_object_body_400` parametrized over `b"[]"`, `b'"x"'`, `b"null"`, `b""`, `b"{"` (Review Focus 1), `test_405_problem_json`, `test_control_token_enforced`.
- [ ] **Step 2:** Run → FAIL. **Step 3:** Implement. **Step 4:** Run → PASS; ruff/ty clean.
- [ ] **Step 5: Commit** `feat: problem+json errors, JSON body parsing and bearer auth`.

### Task 5: Store, ids, pagination

**Files:**
- Create: `src/serverless_emulator/store.py`, `src/serverless_emulator/ids.py`, `src/serverless_emulator/pagination.py`
- Modify: `src/serverless_emulator/app.py` (`EmulatorState.store`)
- Test: `tests/test_store_pagination.py`

**Interfaces:**
- Produces:
  - `new_id() -> str` — 8 chars from `[a-z0-9]` (matches spec examples like `4m7x2k9q`).
  - `class Store`: `templates: dict[str, dict]`, `endpoints: dict[str, dict]`, `seq: dict[str, int]` (id → immutable creation sequence number from a store-wide counter), `lock: threading.RLock`, `reset() -> None`.
  - `paginate(items: list[dict], seq: Mapping[str, int], cursor: str | None, limit: int | None, op_key: str, params: Mapping[str, str]) -> tuple[list[dict], dict]` — orders items **newest first** (descending `seq`, as the spec states); returns the page and `{"nextCursor": str | None, "hasNextPage": bool}`. The cursor (urlsafe base64 JSON) encodes `op_key`, the effective `params` (including `limit`), and the `seq` of the last item returned; the next page is items with `seq` strictly lower, so deletions never skip or repeat items. Malformed cursor, different `op_key`, or different `params` → `ProblemError(422, "Unprocessable Entity", "Invalid pagination cursor.")`. `limit` outside 1–1000 → 422.

- [ ] **Step 1: Failing tests:** `test_ids_format`; `test_paginate_walks_all` (2500 items, limit 1000 → 3 pages, last `nextCursor is None`); `test_newest_first`; `test_foreign_cursor_422`; `test_cursor_with_changed_limit_422`; `test_malformed_cursor_422`; `test_limit_bounds_422` (0 and 1001); `test_delete_anchor_and_predecessor` (Review Focus 3: items created 1..10, limit 3 → page 1 is 10,9,8; delete 8 and 7; page 2 must be exactly 6,5,4, page 3 exactly 3,2,1).
- [ ] **Step 2:** FAIL. **Step 3:** Implement. **Step 4:** PASS; ruff/ty clean.
- [ ] **Step 5: Commit** `feat: in-memory store, Runpod-style ids and cursor pagination`.

### Task 6: Templates API

**Files:**
- Create: `src/serverless_emulator/management/__init__.py`, `src/serverless_emulator/management/templates.py`
- Modify: `src/serverless_emulator/app.py` (mount router)
- Test: `tests/management/test_templates.py`, `tests/management/conftest.py`

**Interfaces:**
- Consumes: `Spec.validate`, `Spec.apply_defaults`, `json_object_body`, `require_bearer`, `Store`, `paginate`, `new_id`, `check_feature`.
- Produces: router with `POST /v2/templates` (201), `GET /v2/templates` (200, `ListTemplatesResponse`), `GET /v2/templates/{id}` (200), `PATCH /v2/templates/{id}` (200), `DELETE /v2/templates/{id}` (204). `tests/management/conftest.py`: fixture `client` = `TestClient` on the API app with header `Authorization: Bearer test`.
- **Step 0 of this task: the mapping table.** Before code, add a section "Request-to-resource mapping: Template" to `docs/design.md`: one row per property of `#/components/schemas/Template` with its source — `request` (copied), `request+transform` (say how, e.g. command representations the schema prose says are both returned), `default` (value from the spec), `server` (id, timestamps), or `unsupported` (with reason). Every `default` and `server` row states its **concrete value**. Where a response field is required but the spec gives no value (e.g. a disk size with no request default), choose a plausible value and mark it `assumed`; Task 10 replaces assumed values with what the live probe returns. Derive the table only from the spec's schemas and descriptions. The implementation follows this table; it is the contract tests check.
- Pipeline for create and update — this order is the design's rule:
  1. `json_object_body` → 400.
  2. `spec.validate` against `CreateTemplateRequest` / `UpdateTemplateRequest` → 422 with `errors`.
  3. Create: `apply_defaults`; update: `merge_patch` (Task 8; use a shallow merge until then).
  4. Prose rules (Task 8) → 400.
  5. `to_template_resource(stored: dict) -> dict` applies the mapping table (projection).
  6. Validate the projected resource against `Template`; failure is an emulator bug → 500 with detail `"emulator produced an invalid Template"`. Tests must never see it; any valid request that reaches it is a mapping-table bug.
  7. Store the internal record; respond with the projection.
- Unknown id → 404 `"Not Found"`, detail `"template not found"`.

- [ ] **Step 1: Failing tests:** `test_minimal_template_roundtrip` (smallest valid create body → 201, response validates against `Template`, GET equal); `test_maximal_template_roundtrip` (every optional request field set); `test_command_roundtrip` (each command representation the spec allows comes back as the mapping table says); `test_nested_defaults_filled`; `test_create_unknown_field_422` (`errors` non-empty); `test_list_paginates` (5 templates, `limit=2`); `test_patch_changes_field`; `test_delete_then_404` (Review Focus 4: GET, PATCH, DELETE after DELETE → 404 problem+json); `test_requires_auth`.
- [ ] **Step 2:** FAIL. **Step 3:** Implement. **Step 4:** PASS; ruff/ty clean.
- [ ] **Step 5: Commit** `feat: templates management API`.

### Task 7: Endpoint kinds and endpoints API

**Files:**
- Create: `src/serverless_emulator/kinds.py`, `src/serverless_emulator/management/endpoints.py`
- Modify: `src/serverless_emulator/app.py`
- Test: `tests/management/test_endpoints.py`

**Interfaces:**
- Produces:
  - `class EndpointKind(Protocol)`: `type: str`; `feature_id: str`; `request_urls(self, base_url: str, endpoint_id: str) -> dict[str, str]`.
  - `class QueueKind` — `type = "QUEUE"`, `feature_id = "management.endpoints.create"`; `request_urls` returns exactly the keys `run, runSync, status, stream, cancel, retry, purgeQueue, health` with values `f"{base_url}/v2/{endpoint_id}/run"`, `.../runsync`, `.../status/{job_id}`, `.../stream/{job_id}`, `.../cancel/{job_id}`, `.../retry/{job_id}`, `.../purge-queue`, `.../health` (`{job_id}` is a literal placeholder, as in the spec example).
  - `KINDS: dict[str, EndpointKind] = {"QUEUE": QueueKind()}`. A `type` not in `KINDS` → `check_feature(f"management.endpoints.type.{type}", strict)` (LOAD_BALANCER is blocking → 501).
  - `base_url_for(request: Request, config: EmulatorConfig) -> str` — `config.public_url` (trailing `/` stripped) if set, else `f"{request.url.scheme}://{request.headers['host']}"`.
  - Router: `POST/GET /v2/serverless`, `GET/PATCH/DELETE /v2/serverless/{id}`, registered **before** any `/v2/{endpointId}` route.
  - Job-route stub: only the documented job paths and methods — `POST run`, `POST runsync`, `GET status/{job_id}`, `GET status-sync/{job_id}`, `GET stream/{job_id}`, `POST cancel/{job_id}`, `POST retry/{job_id}`, `POST purge-queue`, `GET health` under `/v2/{endpoint_id}/` — each responding 501 `emulator_unsupported` naming the operation (Plan 2 replaces them). No catch-all.
- **Step 0: the mapping table.** As in Task 6, add "Request-to-resource mapping: Endpoint" to `docs/design.md`, covering every `Endpoint` property including nested ones, and in particular: CPU `memory` (required on each `CpuConfig`; the spec derives it from the catalog RAM multiplier — use the multipliers in the public docs' CPU flavor table, cite the page in the table, and for flavors not in it accept with an `X-Emulator-Warning` and mark the multiplier as assumed), `mounts` (all three lists `network`, `global`, `external` always present), GPU defaults, and worker counts.
- **Template resolution** (per the `templateId` description in `CreateEndpointRequest`): unknown id → 404 `"template not found"`; non-serverless template → 422; container settings (image, args, disk, ports, env, registry) fill omitted body fields with body winning, **except `env`, merged per key with body values winning**; the template's `allowedCudaVersions` seeds `gpu.allowedCudaVersions` only for a GPU create whose body omits it and does not set `gpu.minCudaVersion`; `startSsh`/`startJupyter` ignored; later template edits do not affect the endpoint. Apply the same on PATCH if `UpdateEndpointRequest` accepts `templateId` (check the schema; follow its description).
- Catalog ids: GPU type, CPU flavor and datacenter ids not enumerated in the spec → `check_feature("management.endpoints.catalog-ids", ...)` warning.
- Pipeline: as Task 6 with `CreateEndpointRequest` / `UpdateEndpointRequest` / `Endpoint` and `to_endpoint_resource(stored: dict, base_url: str) -> dict`. **Bound template:** the spec's DELETE says it "permanently deletes a serverless endpoint and its bound template". The mapping table must define, from the spec's prose, which template is bound to an endpoint (e.g. one created for it, vs a reusable source template referenced by `templateId`); the endpoint record stores `bound_template_id`. The spec does not say which template is bound, so the table marks the binding `assumed`; the `template_delete_bound` and `endpoint_crud_queue` scenarios settle it in Task 10. DELETE removes the endpoint and cascades to its bound template only; never to a reusable source template unless the spec says it is bound. Job cancellation is Plan 2's.
- **Conditional defaults:** a schema default is not applied where a prose rule forbids that field in the resulting configuration (e.g. a `workers.idleTimeout` default where the scaler forbids it). The mapping table lists each conditional default.

- [ ] **Step 1: Failing tests:** `test_create_queue_endpoint_cpu` and `test_create_queue_endpoint_gpu` (201; body validates against `Endpoint`; `type == "QUEUE"`; CPU `memory` matches the table); `test_mounts_always_present`; `test_request_urls_use_host_header` (Review Focus 2: `Host: 127.0.0.1:49153` → `requestUrls.run == "http://127.0.0.1:49153/v2/<id>/run"`); `test_request_urls_use_public_url_when_set`; `test_request_url_reaches_emulator` (follow `requestUrls.health` → 501 `emulator_unsupported`, not 404); `test_management_405_preserved` (`PUT /v2/serverless/<id>` → 405 problem+json); `test_load_balancer_501` (also with strict off); `test_missing_template_404`; `test_non_serverless_template_422`; `test_template_env_merged_per_key`; `test_template_cuda_seeding` (GPU create seeds; CPU create doesn't; body `minCudaVersion` prevents seeding); `test_unlisted_gpu_id_warns`; `test_list_filters_501`; `test_list_and_get`; `test_delete_then_404` (Review Focus 4); `test_delete_cascades_bound_template`; `test_delete_keeps_source_template`; `test_conditional_default_not_applied` (omitting the field succeeds; explicitly sending the forbidden combination → 400).
- [ ] **Step 2:** FAIL. **Step 3:** Implement. **Step 4:** PASS; ruff/ty clean.
- [ ] **Step 5: Commit** `feat: endpoints management API with queue endpoint kind`.

### Task 8: PATCH semantics and prose rules

**Files:**
- Create: `src/serverless_emulator/management/merge.py`, `src/serverless_emulator/management/rules.py`
- Modify: `templates.py`, `endpoints.py`, `registry.py` (one row per rule)
- Test: `tests/management/test_merge.py`, `tests/management/test_rules.py`

**Interfaces:**
- Produces:
  - `merge_patch(current: dict, patch: dict, table: Mapping[str, MergeRule]) -> dict` — field-level, recursive: omitted fields (at any depth, e.g. GPU siblings, worker counts) unchanged; `MergeRule` per field path is one of `"replace"`, `"merge-object"` (recurse), `"merge-keys"` (per-key, e.g. `env` if the spec says so), `"clear-on:<sentinel>"` where the sentinel (`null`, `[]`, `0`, …) is what the spec's description says clears the field, or `"group-anchor:<anchor>"` for **coupled fields** the spec describes as one selection (e.g. GPU `pools` anchors `excludedTypes`): when the patch sets the anchor, omitted siblings are cleared; when it sets only a sibling, the sibling is merged and the anchor kept. Follow `BaseEndpointGpuConfig`'s prose for which field anchors.
  - **Forbidden-after-merge fields:** if a PATCH makes a previously stored field forbidden (e.g. switching to a scaler that forbids `workers.idleTimeout`): a field that was only ever set by a default (records keep `defaulted_fields: set[str]`) is dropped; a field the user set explicitly → 400 unless the same patch clears it. Unless the spec's prose says otherwise — then follow the prose.
  - **Step 0: the merge table.** Add "PATCH merge table" to `docs/design.md`: one row per field of `UpdateEndpointRequest` and `UpdateTemplateRequest` (nested included) with its `MergeRule` and the quoted spec sentence it comes from. Both CUDA fields' clear sentinels must appear.
  - `@dataclass(frozen=True) class Rule`: `feature_id: str`, `resource: Literal["template", "endpoint"]`, `check: Callable[[dict, dict | None, dict], str | None]` taking `(result, previous_or_None, request_body)` and returning a 400 detail message or None.
  - `RULES: tuple[Rule, ...]`; `run_rules(resource, result, previous, body) -> None` raising `ProblemError(400, "Bad Request", detail)` on the first failure.
- **Enumerating rules:** search every `description` under the schemas reachable from `CreateEndpointRequest`, `UpdateEndpointRequest`, `CreateTemplateRequest`, `UpdateTemplateRequest`, **and the operation-level `description`s of the ten template/serverless operations** (e.g. compute-family constraints), for constraints not expressed in JSON Schema (words like "mutually exclusive", "must", "requires", "cannot", "rejected", "400"). For each: add a registry row `management.rule.<slug>` with its description; implement it (SUPPORTED) or leave it UNSUPPORTED with a README note if it needs external systems (e.g. registry reachability). Record the list in `docs/design.md` under a new heading "Management prose rules".
- Known rule to pin: CUDA — a non-empty `allowedCudaVersions` and `minCudaVersion` are mutually exclusive; a PATCH that sets one on an endpoint already carrying the other, without clearing it in the same patch, → 400.

- UNSUPPORTED/IGNORED rules: each `Rule` also has `trigger: Callable[[dict, dict | None, dict], bool]` (same arguments as `check`; may look at the operation, present fields or omitted fields). When an UNSUPPORTED/IGNORED rule's trigger is true, attach its warning per Task 3's enforcement rule. Test: `test_unsupported_rule_triggered_by_omitted_field_warns`.
- Template deletion while an endpoint references it: the spec lists 400 for template DELETE; implement whatever the operation description states, and add a scenario for it in Task 9 (`template_delete_bound`).

- [ ] **Step 1: Failing tests:** `test_merge_omitted_unchanged`; `test_patch_omitted_gpu_siblings_kept`; `test_patch_pools_only_clears_excluded_types`; `test_patch_excluded_types_only_keeps_pools`; `test_patch_scaler_switch_drops_defaulted_idle_timeout`; `test_patch_scaler_switch_explicit_idle_timeout_400`; `test_patch_worker_counts_kept`; `test_merge_clear_sentinels` (parametrized over every `clear-on` row); `test_template_patch_merge`; `test_cuda_patch_without_clear_400`; `test_cuda_patch_with_clear_ok` (both sentinels); `test_cuda_create_both_400`; one test per further SUPPORTED rule, named `test_rule_<slug>`; `test_unsupported_rule_warns`; `test_every_rule_has_registry_row`; `test_merge_table_covers_update_schemas` (every property path of both Update schemas has a table row).
- [ ] **Step 2:** FAIL. **Step 3:** Implement; wire into both pipelines at step 3–4. **Step 4:** PASS; ruff/ty clean; `scripts/render_matrix.py` run and README updated.
- [ ] **Step 5: Commit** `feat: PATCH merge semantics and spec prose rules`.

### Task 9: Conformance harness

**Files:**
- Create: `conformance/__init__.py`, `conformance/targets.py`, `conformance/normalize.py`, `conformance/scenarios.py`, `conformance/run.py`, `conformance/handler/handler.py`, `conformance/handler/Dockerfile`, `conformance/README.md`
- Test: `tests/conformance/test_normalize.py`, `tests/conformance/test_harness_offline.py`

**Interfaces:**
- Produces:
  - `class Target(Protocol)`: `name: str`; `request(self, api: Literal["management", "jobs"], method: str, path: str, *, json: object | None = None, headers: dict[str, str] | None = None, raw_body: bytes | None = None) -> httpx.Response`. `RealTarget(api_key: str)` uses `https://api.runpod.io` and `https://api.runpod.ai`. `EmulatorTarget(client: httpx.Client | TestClient)` sends both APIs to one base.
  - `class Recorder`: `step(label: str, response: httpx.Response, method: str, path: str) -> dict` (returns parsed JSON body or `{}`); `.fixture(scenario: str) -> dict`. Each step also records `elapsedMs` since scenario start and, for job responses, the numeric `delayTime`/`executionTime` under a `timings` object that normalization keeps as numbers; `compare` ignores `timings` and `elapsedMs` (they are evidence for Task 10, not contract).
  - **Account-state independence:** recorded list steps use the default `limit` (1000), keep only items whose ids the scenario created (others dropped before normalization), and mask `pagination` values on **both** targets, so results don't depend on other resources in the account. Pagination mechanics are covered by Task 5's unit tests, not by fixtures.
  - Fixture JSON: `{"scenario": str, "observedOn": "YYYY-MM-DD", "source": "public Runpod API", "steps": [{"label", "method", "path", "status", "contentType", "body"}]}` with `path` and `body` normalized.
  - `normalize(value: object, allowed_keys: frozenset[str], literals: Mapping[str, frozenset[str]]) -> object` — **allowlist export**: dict keys not in `allowed_keys` are dropped and counted in `"_droppedKeys": n`; values become `"<str>"`, `"<int>"`, `"<float>"`, `"<bool>"`, `null`; lists keep every element (cardinality preserved); a key keeps its literal value only if the value is in that key's closed set in `literals` (e.g. `status` → the job statuses, `type` → `QUEUE`/`LOAD_BALANCER`, `title` → the HTTP titles, `code` → codes the spec declares), otherwise `"<str>"`. `allowed_keys` = every property name in the spec's `Endpoint`, `Template`, `ErrorResponse`, `Pagination`, list responses, plus the job API fields from the design's Constraints section. Ids the scenario created → `"<id>"`; URLs → `"<base>/v2/<id>/..."`. The id→placeholder map lives only in memory. `normalize_path(path, ids) -> str` same.
  - `redact_check(fixture: dict) -> None` — defense in depth after allowlisting: raises on API-key-like strings (`rpa_` prefix or ≥ 32 chars of `[A-Za-z0-9]`) or any hostname other than `<base>`.
    - Every scenario declares **checkpoints**: assertions on its own observations (e.g. "create step status is 201", "lifecycle includes IN_PROGRESS then COMPLETED"). A failed checkpoint fails the run, so an all-errors run can't produce a fixture. Polling is bounded: `ScenarioContext.poll(fn, until, timeout_s=120, interval_s=0.5)`.
  - `@dataclass class Scenario`: `name: str`, `surface: Literal["management", "jobs"]`, `run: Callable[[Target, Recorder, ScenarioContext], None]`, `live_cost: str` (one line, e.g. `"~10 s CPU"`). `SCENARIOS: dict[str, Scenario]`.
  - `ScenarioContext`: `handler_image: str`, `created: list[tuple[str, str]]` (kind, id) for cleanup, `wait(seconds: float)`.
  - CLI: `uv run python -m conformance.run --target {real,emulator} [--scenario NAME ...] [--include-slow] [--raw-dir DIR]` and `--promote NAME...`. `real` reads `RUNPOD_API_KEY` and `CONFORMANCE_HANDLER_IMAGE`; always deletes created endpoints then templates in `finally`; runs `redact_check` before writing.
- **Handler** (`conformance/handler/handler.py`): Runpod serverless handler using the public `runpod` SDK; input `{"mode": "echo" | "sleep" | "fail", "seconds": number, "value": any}` — echo returns `{"value": value}`, sleep sleeps then echoes, fail raises `RuntimeError("conformance failure")`. Dockerfile: `python:3.12-slim`, `runpod` pinned to the version current when built, `CMD ["python", "-u", "handler.py"]`.
- **Scenarios** (names are fixture filenames; synthetic inputs only, e.g. names `conformance-<scenario>`; management scenarios use `workers.max` 0 so nothing runs or bills; job scenarios use CPU with `workers.max` 1 unless stated):
  - Management: `template_crud`, `endpoint_crud_queue` (create from template, get, list, patch, delete, get-after-delete), `management_errors` (no auth, malformed JSON, unknown field, unknown id), `cuda_patch_conflict` (**GPU** endpoint, `workers.max` 0), `template_delete_bound` (list templates before and after creating an endpoint with and without `templateId`, and after deleting it, to discover which template is bound and whether DELETE removes it; then try deleting a template an endpoint references).
  - Jobs: `run_status_lifecycle` (sleep 5 so `IN_PROGRESS` is observable; poll status every 0.5 s recording each distinct status), `runsync_wait_expiry` (sleep 10, `?wait=2000`), `runsync_retention` (runsync echo, wait 70 s, status), `ttl_expiry_in_queue` (endpoint `workers.max` 0, `policy.ttl` 10000, wait 15 s, status), `execution_timeout_then_retry` (sleep 10, `policy.executionTimeout` 5000; then retry; then status), `endpoint_timeout_precedence` (patch the endpoint's `timeout` to `5000` (milliseconds); submit sleep 10 without policy; then with `policy.executionTimeout` 20000; then the reverse trial: endpoint `timeout` 20000, job `policy.executionTimeout` 5000, sleep 10 — the two trials together distinguish "job policy wins", "endpoint wins", "shorter wins" and "longer wins"), `cancel_in_progress`, `cancel_completed`, `retry_completed`, `job_auth_forms` (`/health` with bare key and with `Bearer`), `missing_job_status`, `run_without_input`, `run_oversized` (11 MB body), `purge_queue` (`workers.max` 0, 3 jobs, purge), `health_shape`, `fail_status` (mode fail), `run_retention` (optional, `live_cost` "31 min wall clock": `/run` echo, wait 31 min, status).
  - Slow scenarios (`run_retention`) run only with `--include-slow`; the default run excludes them. Task 10 asks Brian whether to include them; if not, their rows are reported inconclusive.
  - Raw output goes only to `--raw-dir` (default `~/.cache/serverless-emulator/conformance-raw/`, **outside the checkout**); `--promote NAME...` is the only code path that writes to `fixtures/`.
- **Unverified item → scenario map** (put this table in `conformance/README.md`; Task 10 reports each as settled or inconclusive):

  | Unverified item (design) | Scenario(s) |
  |---|---|
  | `/runsync` response when `wait` expires | `runsync_wait_expiry` |
  | completeness of status list | all job scenarios (union of observed statuses) |
  | response after retention / ttl expiry | `runsync_retention`, `run_retention`, `ttl_expiry_in_queue` |
  | bare key vs `Bearer` on job API | `job_auth_forms` |
  | endpoint timeout vs `policy.executionTimeout` | `endpoint_timeout_precedence` |
  | deadlines on retry (origin, reset or not) | `execution_timeout_then_retry` — record `delayTime`/`executionTime` and timestamps of each status change after retry |
  | error bodies for invalid job requests | `run_without_input`, `run_oversized`, `missing_job_status`, `cancel_completed`, `retry_completed` |

- [ ] **Step 1: Failing tests:** `test_normalize_keeps_closed_set_literal`; `test_normalize_masks_open_literal`; `test_normalize_drops_unlisted_keys`; `test_normalize_preserves_list_length`; `test_normalize_replaces_ids_and_hosts`; `test_redact_check_rejects_key_like_strings`; `test_management_scenarios_run_offline` — every `surface == "management"` scenario runs against `EmulatorTarget(TestClient(api_app))`, **all its checkpoints pass**, and its fixture passes `redact_check`.
- [ ] **Step 2:** FAIL. **Step 3:** Implement. **Step 4:** PASS; ruff/ty clean. `docker build conformance/handler` succeeds.
- [ ] **Step 5: Commit** `feat: conformance harness with scenarios and conformance handler`.

### Task 10: Live probe (Brian present; costs a little)

Requires Brian: a Runpod API key in `RUNPOD_API_KEY` (never written to disk or logs) and approval to publish the handler image publicly.

- [ ] **Step 1:** Ask Brian to approve publishing `ghcr.io/<owner>/serverless-emulator-conformance-handler:<runpod-version>` publicly; push it after approval.
- [ ] **Step 2:** Show Brian the scenario list with each `live_cost`; run `uv run python -m conformance.run --target real` (plus `--include-slow` if he chooses) after he confirms; output lands in the raw dir outside the checkout. Verify afterwards with the management API (list endpoints and templates) that nothing created by the run remains.
- [ ] **Step 3:** Review every raw fixture in the raw dir by eye, with Brian, for anything not public-safe; `redact_check` must pass; then `--promote` them.
- [ ] **Step 4:** Add a section **"Probed rules"** to `docs/design.md` answering each row of the unverified-item map as **settled** (with the rule and the fixture step) or **inconclusive** (with what was observed and what Plan 2 should do meanwhile). Where a result contradicts the design, say so explicitly — Plan 2 is written from this section. Also replace every `assumed` value in the two mapping tables with the probed value (or keep it marked `assumed` if the probe didn't cover it), fix the emulator to match, and re-run the tests.
- [ ] **Step 5: Commit** `test: add conformance fixtures from live probe` and `docs: record probed job API rules`.

### Task 11: Offline conformance and registry coverage in CI

**Files:**
- Create: `conformance/compare.py`, `tests/conformance/test_fixtures.py`
- Modify: `src/serverless_emulator/registry.py` (fill `fixture_steps` for management rows), `.github/workflows/ci.yml`

**Interfaces:**
- Produces: `compare(expected: dict, actual: dict) -> list[str]` — step count and order (by label), then per step: method, normalized path template, status, content type, and normalized body (including list lengths and `_droppedKeys`) must match; returns human-readable differences (`"step 'create': status 201 != 200"`).

- [ ] **Step 1: Failing tests:** `test_management_fixtures_match_emulator` (parametrized over `fixtures/*.json` whose scenario is management: run the scenario offline, `compare` → `[]`); `test_supported_features_have_fixture_steps` (every SUPPORTED management row has non-empty `fixture_steps`, and each `"<scenario>:<label>"` exists in a fixture that `test_management_fixtures_match_emulator` replays with no differences; jobs rows exempt until Plan 2); `test_compare_reports_status_mismatch`; `test_compare_reports_step_order_change`; `test_compare_reports_list_length_change`.
- [ ] **Step 2:** FAIL. **Step 3:** Implement; fix emulator differences the comparison finds (each fix its own `fix:` commit with the fixture named). **Step 4:** PASS; ruff/ty clean.
- [ ] **Step 5: Commit** `test: check emulator against conformance fixtures in CI`.
- [ ] **Step 6:** Ask Brian before creating the public GitHub repo and pushing (`gh repo create serverless-emulator --public --source . --push`). Confirm CI is green.

---

## After Plan 1

Write Plan 2 (job API, scheduler and clock, control API scripting, Testcontainers module, SDK smoke test, image publishing) from `docs/design.md` including its "Probed rules" section.

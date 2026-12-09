# Serverless emulator, Plan 6: probe load-balanced endpoints

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** One opt-in live run settles how load-balanced (LB) endpoints behave, so Plan 7
can implement them from fixtures instead of guesses. This plan builds the probe tooling,
tests it offline, and runs it once; it changes no emulator behavior.

**Architecture:** A dedicated HTTP/WebSocket handler (`conformance/lb_handler/`) runs as
the LB worker. The harness gains endpoint-scoped LB transports (HTTP, streamed HTTP,
WebSocket) on `Target`, an LB recording path on `Recorder` that exports only closed,
synthetic observations, and a new scenario module (`conformance/lb_scenarios.py`). An
offline fake platform (management in memory, LB traffic forwarded to the handler on
loopback) proves every scenario runs, cleans up and passes `redact_check` before anything
touches Runpod.

**Tech Stack:** Python 3.12, FastAPI + uvicorn (handler), httpx (HTTP), `websockets`
sync client (WebSocket), pytest.

**Spec:** `docs/design-load-balanced.md` ("Conformance", "Constraints and facts") and
`docs/design.md` ("Verification", "Probed rules" conventions). Read both, plus
`conformance/README.md`.

## Global Constraints

- Public-information rule (`AGENTS.md`): only public docs, the public spec, public repos
  and live observations; nothing from internal Runpod sources, in code, fixtures, docs or
  commit messages.
- `uv` only; dependencies in `pyproject.toml`. `uv run prek run --all-files` and
  `uv run pytest` green at every commit. Conventional commits; stage explicit paths.
- No new lint/type suppressions without a reason in a comment.
- Fixtures never contain API keys, real endpoint/template/worker ids, header values,
  query values, bodies or hashes (`redact_check` flags 32+ alphanumeric runs). Raw
  captures stay in memory.
- Live runs need Brian's explicit go-ahead, create and delete only their own resources,
  and never touch pre-existing ones.
- The real LB origin is `https://{id}.api.runpod.ai` (and `wss://`), only for an id the
  run created; redirects are never followed.
- LB endpoints: `type: "LOAD_BALANCER"`, `scaling: {"type": "REQUEST_COUNT",
  "requestCount": 1}`, CPU `cpu3c` 2 vCPU, `image` = `CONFORMANCE_LB_HANDLER_IMAGE`,
  `env` `{"PORT": "8000", "PORT_HEALTH": "8000"}` unless a trial says otherwise.

## Review Focus

1. **A platform header carries a real id or key** (e.g. `X-Runpod-Worker-Id` on every
   response, forwarded `Authorization`). Header *values* must never reach a fixture;
   only names, presence and scheme. Test in Task 4.
2. **The live LB host is unreachable or answers non-JSON** (DNS failure for a QB id,
   an HTML 502 page). Scenarios record a transport outcome or `<non-json>`, never crash.
   Test in Task 3 and Task 5.
3. **A scenario creates a resource and then fails mid-way** (checkpoint, timeout,
   Ctrl-C). Cleanup still deletes it, including endpoints created by a negative test
   that unexpectedly succeeded. Test in Task 5.
4. **A long trial exceeds the client budget** (6 min sleep, 2 min no-worker wait,
   strict-affinity wait). The capture is cut short and recorded, not raised. Test in
   Task 3.
5. **Platform buffering hides streaming.** An SSE response that arrives all at once must
   be distinguishable from one streamed event by event (per-line arrival times). Test in
   Task 6.

---

## Probe checklist

Every behavior `docs/design-load-balanced.md` promises, mapped to what settles it.
`local` = an emulator-only contract (no live evidence possible); `gap` = documented in the
README as unprobed. Task 8 fills the verdict column into the design's new "Probed rules:
load-balanced endpoints" section.

| Behavior | Settled by |
|---|---|
| LB create requires `REQUEST_COUNT` (422) | `lb_crud: create with QUEUE_DELAY` |
| `requestUrls` shape; `health` follows `HEALTH_CHECK_PATH`; PATCH env updates it | `lb_crud: create endpoint`, `create endpoint custom health path`, `patch env health path` |
| LB defaults (`idleTimeout` shown?, `timeout`, env added) | `lb_crud: observation lb defaults` |
| PATCH `scaling` to `QUEUE_DELAY` (rule `lb-scaling-request-count`) | `lb_crud: patch scaling to QUEUE_DELAY` |
| PATCH `type` (422) | `lb_crud: patch type` |
| Ingress auth forms; no auth | `lb_requests: echo bearer`, `echo bare key`, `echo no auth` |
| Methods, HEAD, raw path, repeated query/headers, status passthrough | `lb_requests` echo/status steps and `observation forwarding` |
| `Authorization` forwarded? headers added? | `lb_requests: observation forwarding` |
| Response headers: repeated `Set-Cookie`, gzip body intact, `X-Runpod-Worker-Id` | `lb_requests: cookies`, `gzip`, `observation response headers` |
| What `requestUrls.health` answers (platform or worker) | `lb_health_url` |
| QB routes on an LB endpoint; LB host of a QB endpoint | `lb_kind_mismatch` |
| Paused (`workers.max` 0) | `lb_paused` |
| Cold start: first request with `workers.min` 0, 204 → 200 | `lb_cold_start` |
| Ready worker regressing to non-200 | `lb_cold_start: after ping failure` |
| Bad gateway (health up, data port dead) | `lb_bad_gateway` |
| SSE streamed or buffered; long body after headers | `lb_stream` |
| Payload limit: request (known length, chunked), response | `lb_payload` |
| WebSocket echo, subprotocol, refusal, close codes, idle | `lb_websocket` |
| Affinity soft/strict/unknown; strict wait on a busy worker | `lb_affinity` |
| Strict affinity expiry (~5 min) | `lb_affinity_timeout` (slow) |
| No workers available: status, body, ~2 min | `lb_no_workers` (slow) |
| Processing timeout: endpoint `timeout` vs 5.5 min; after headers | `lb_processing_timeout` (slow) |
| Worker registration, health polling, selection policy, `maxConcurrency`, request log, `pendingLb` | local |
| Autoscaling lifecycle, `strict-resume` resume, overload drop | gap |

---

### Task 1: LB handler app

**Files:**
- Create: `conformance/lb_handler/__init__.py` (empty), `conformance/lb_handler/app.py`
- Test: `tests/conformance/test_lb_handler.py`

**Interfaces:**
- Produces: `create_app(*, health_path: str = "/ping", init_seconds: float = 0.0,
  clock: Callable[[], float] = time.monotonic) -> FastAPI`, and `WORKER_MARKER: str`
  (8 hex chars, random per process). Routes, all JSON unless stated:
  - `GET <health_path>`: 204 while `clock() - start < init_seconds`, then the current ping
    status (200 `{"status": "healthy"}` by default).
  - `POST /control/ping-status?code=N`: sets the ping status for later checks; 200.
  - `GET|POST|PUT|PATCH|DELETE|OPTIONS|HEAD /echo` and `/echo/{rest:path}`: 200
    `{"method", "rawPath", "queryNames", "headerNames", "authScheme", "probeHeaders",
    "bodyLength", "bodySha256", "worker"}`. `rawPath` from `request.scope["raw_path"]`
    plus `?` + raw query; `queryNames` in order with repeats; `headerNames` lowercased, in
    order, with repeats; `authScheme` `"bearer"`, `"bare"` or `null`; `probeHeaders` =
    the values of every `x-conformance-probe` header (the scenario's synthetic values);
    `worker` = `WORKER_MARKER`. HEAD answers headers only.
  - `GET /status/{code}`: that status, body `{"status": code}` (none for 204/304).
  - `GET /sleep?s=`: sleeps `s` seconds (asyncio), then 200 `{"slept": s}`.
  - `GET /slow-body?s=`: sends headers and `{"part": 1}\n` at once, the rest after `s`.
  - `GET /sse?n=&interval=`: `text/event-stream`, `n` events `data: {"i": k}` every
    `interval` s, then `data: [DONE]`.
  - `GET /big?mb=`: `mb` MiB of `b"a"`, `application/octet-stream`.
  - `POST /upload`: 200 `{"bodyLength", "bodySha256"}` read incrementally.
  - `GET /cookies`: 200 with two `Set-Cookie` headers (`a=1`, `b=2`).
  - `GET /gzip`: a gzip-compressed JSON body with `Content-Encoding: gzip`.
  - `GET /whoami`: `{"worker": WORKER_MARKER}`.
  - WebSocket `/ws`: selects subprotocol `conformance.v1` when offered; echoes text and
    binary messages; `?refuse=1` closes before accepting (code 1008); `?close=N` closes
    with code N after the first echo.

- [ ] **Step 1: Write the failing tests** (TestClient, `init_seconds` driven by a fake
  clock):
  - `test_ping_is_204_until_init_then_200`, `test_ping_status_switch`,
    `test_custom_health_path` (`health_path="/healthz"` serves there, `/ping` 404).
  - `test_echo_reports_raw_target_and_repeats`: `GET /echo/a%2Fb?x=1&x=2` with two
    `x-conformance-probe` headers → `rawPath == "/echo/a%2Fb?x=1&x=2"`,
    `queryNames == ["x", "x"]`, `probeHeaders == ["p1", "p2"]`.
  - `test_echo_auth_scheme` (bearer, bare, none), `test_echo_head_has_no_body`,
    `test_echo_body_hash` (`bodyLength` 3, `bodySha256` of `b"abc"`).
  - `test_status_passthrough` (418, 204 empty), `test_cookies_two_headers`,
    `test_gzip_decodes`, `test_big_size` (`mb=1` → 1048576 bytes),
    `test_websocket_echo_and_subprotocol`, `test_websocket_refuse`,
    `test_websocket_close_code` (`close=4001`).
- [ ] **Step 2: Run** `uv run pytest tests/conformance/test_lb_handler.py -v`; expect
  import failures.
- [ ] **Step 3: Implement `create_app` in `conformance/lb_handler/app.py`.** Only the
  standard library, FastAPI and Starlette; no imports from `serverless_emulator` or
  `conformance` (the image copies this package alone).
- [ ] **Step 4: Run** the tests; expect PASS. Run `uv run prek run --all-files`.
- [ ] **Step 5: Commit** `test: add the load-balanced conformance handler`.

### Task 2: handler entry point and image

**Files:**
- Create: `conformance/lb_handler/__main__.py`, `conformance/lb_handler/Dockerfile`
- Modify: `conformance/README.md` ("Handler image": an "LB handler image" subsection)
- Test: `tests/conformance/test_lb_handler.py`

**Interfaces:**
- Consumes: `create_app` (Task 1).
- Produces: `python -m conformance.lb_handler` reads `PORT` (default 80), `PORT_HEALTH`
  (default 80), `HEALTH_CHECK_PATH` (default `/ping`), `INIT_SECONDS` (default 0) and
  `DATA_PORT_DISABLED` (`1`: serve only the health listener). When `PORT_HEALTH` differs
  from `PORT`, a second uvicorn server on `PORT_HEALTH` serves only the health route.
  `serve(env: Mapping[str, str]) -> None` holds that logic; `main()` calls it with
  `os.environ`.

- [ ] **Step 1: Failing tests:** `test_main_serves_both_ports` (start `serve` in a thread
  with two free loopback ports and `PORT_HEALTH` ≠ `PORT`; `GET /ping` 200 on each,
  `/echo` 200 only on `PORT`); `test_data_port_disabled` (connection refused on `PORT`,
  `/ping` 200 on `PORT_HEALTH`).
- [ ] **Step 2: Run them; expect FAIL.**
- [ ] **Step 3: Implement `serve`** with `uvicorn.Server` instances run by one asyncio
  loop (`asyncio.gather`), host `0.0.0.0`.
- [ ] **Step 4: Dockerfile**: `python:3.12-slim`, `pip install --no-cache-dir
  fastapi==<current locked> uvicorn[standard]==<current locked>` (copy the versions from
  `uv.lock`), copy `conformance/lb_handler/` to `/app/lb_handler/`,
  `CMD ["python", "-u", "-m", "lb_handler"]`. Build context is the repo root.
- [ ] **Step 5: README**: what each route and env var does, the build command
  `docker build --platform linux/amd64 -t conformance-lb-handler:dev -f
  conformance/lb_handler/Dockerfile .`, that Runpod pulls the image so a live run needs
  it published and anonymously pullable, and `CONFORMANCE_LB_HANDLER_IMAGE`.
- [ ] **Step 6: Run** tests and `docker build` once locally; expect PASS and a built image.
- [ ] **Step 7: Commit** `build: package the load-balanced handler image`.

### Task 3: LB transports on the target

**Files:**
- Modify: `conformance/targets.py`, `pyproject.toml` (dev group: `websockets`)
- Test: `tests/conformance/test_lb_targets.py`

**Interfaces:**
- Produces, on `RealTarget` and `EmulatorTarget` (and the `Target` protocol):
  - `lb_request(endpoint_id: str, method: str, path: str, *, headers: dict[str, str] |
    None = None, content: bytes | Iterator[bytes] | None = None, timeout_s: float =
    TIMEOUT_S) -> httpx.Response | TransportFailure`
  - `lb_stream(endpoint_id, method, path, *, headers=None, max_s: float, max_bytes:
    int) -> Capture | TransportFailure` (reuses `_capture`)
  - `lb_websocket(endpoint_id: str, path: str, *, headers=None, subprotocols:
    Sequence[str] = (), send: Sequence[str | bytes] = (), idle_s: float = 0, max_s:
    float) -> WsCapture`
  - `@dataclass TransportFailure: kind: Literal["dns", "connect", "timeout", "protocol"]`
  - `@dataclass WsCapture: accepted: bool; handshake_status: int | None; subprotocol:
    str | None; received: list[tuple[int, Literal["text", "binary"], int]]` (ms, type,
    length) `; close_code: int | None; closed_by: Literal["server", "client", "none"];
    elapsed_ms: int`
  - `lb_base(endpoint_id: str) -> str`: real → `https://{id}.api.runpod.ai`; emulator →
    `<client base>/_lb/v1/{id}`. Real raises `ValueError` unless `endpoint_id` matches
    `^[a-z0-9]{6,32}$`.
- Same auth conventions as `request` (`API_KEY`, `OMIT`). Redirects are never followed;
  the real target ignores proxy environment variables (`trust_env=False`) and builds a
  fresh client per endpoint origin.

- [ ] **Step 1: Failing tests** against a loopback uvicorn running `create_app` (Task 1)
  and a stub target whose `lb_base` points at it:
  `test_lb_request_echo_round_trip`, `test_lb_request_chunked_upload` (iterator body →
  handler `bodyLength`), `test_lb_request_does_not_follow_redirects` (a 307 route in the
  test server returns 307), `test_lb_request_connect_failure_is_recorded` (closed port →
  `TransportFailure("connect")`), `test_lb_request_dns_failure` (`.invalid` host →
  `TransportFailure("dns")`), `test_lb_stream_cut_short_on_budget`
  (`/sleep?s=5`, `max_s=0.5` → `cut_short` True, no exception),
  `test_lb_websocket_echo_subprotocol_close`, `test_lb_websocket_refused`
  (`accepted` False, `handshake_status` recorded), `test_real_lb_base_rejects_bad_ids`,
  `test_real_target_repr_hides_key`.
- [ ] **Step 2: Run; expect FAIL.**
- [ ] **Step 3: Implement.** DNS vs connect: `httpx.ConnectError` whose cause is
  `socket.gaierror` → `dns`. WebSocket via `websockets.sync.client.connect(uri,
  additional_headers=..., subprotocols=..., open_timeout=..., close_timeout=...)`;
  `InvalidStatus` → `accepted=False` with its status.
- [ ] **Step 4: Run** tests and `uv run prek run --all-files`; expect PASS.
- [ ] **Step 5: Commit** `test: add load-balanced transports to the conformance targets`.

### Task 4: recording LB observations safely

**Files:**
- Modify: `conformance/scenarios.py` (`Recorder`), `conformance/normalize.py`
- Test: `tests/conformance/test_lb_recording.py`

**Interfaces:**
- Consumes: `TransportFailure`, `WsCapture`, `Capture` (Task 3).
- Produces on `Recorder`:
  - `lb_step(label: str, outcome: httpx.Response | TransportFailure, method: str, path:
    str, *, facts: Mapping[str, object] | None = None) -> dict` — records status (or
    `transport: kind`), content type, `headerNames` (response header names lowercased,
    sorted, de-duplicated, each kept only if it matches `^[a-z0-9-]{1,40}$`, else
    `"<str>"`), `headerCounts` for `set-cookie` and `x-runpod-worker-id`, and `body` =
    `facts` (already reduced by the scenario) or, without facts, the normal allowlisted
    body. Returns the raw JSON object body (in memory) or `{}`.
  - `lb_stream_step(label, capture: Capture | TransportFailure, method, path)` — as
    `stream_step`, plus `timings.lineMs`.
  - `ws_step(label: str, capture: WsCapture, path: str)` — body `{accepted,
    handshakeStatus, subprotocolSelected: bool, received: [[type, length]...],
    closeCode, closedBy}`, `timings` with message arrival ms.
  - The LB path is normalized by `normalize_path` with `ids` (so `/_lb/v1/<id>/echo` and
    the real `/echo` on `<id>.api.runpod.ai` both record `path` as the scenario's
    request path, which never contains the origin).
- `normalize.py`: `LB_FIELDS`, unioned into `spec_allowlist`'s keys beside
  `JOB_FIELDS | OPENAI_FIELDS`: the `lb_step`/`ws_step` keys above (`transport`,
  `headerNames`, `headerCounts`, `accepted`, `handshakeStatus`, `subprotocolSelected`,
  `received`, `closeCode`, `closedBy`), `reduce_echo`'s keys (Task 5: `method`,
  `pathPreserved`, `queryNamesPreserved`, `probeHeadersPreserved`, `authForwarded`,
  `authScheme`, `addedHeaderNames`, `bodyLengthMatches`, `bodyShaMatches`, `worker`), and
  the handler's own synthetic keys (`slept`, `part`, `i`, `reason`, `error`). New literal
  sets: `authScheme` {`bearer`, `bare`}, `closedBy` {`server`, `client`, `none`},
  `transport` {`dns`, `connect`, `timeout`, `protocol`}, `method` (HTTP methods), and
  `error`/`reason` {the documented strings: `no workers available`, `not allowed for QB
  API`, `affinity_worker_gone`, `worker_timeout`, `timed out waiting for worker`}.
  `addedHeaderNames` items are filtered by the same header-name rule before recording.

- [ ] **Step 1: Failing tests:**
  - `test_lb_step_keeps_header_names_not_values`: a response with
    `x-runpod-worker-id: abcdef123456`, `authorization: Bearer k`, two `set-cookie`
    headers → fixture step has `headerNames` containing `x-runpod-worker-id`,
    `headerCounts == {"set-cookie": 2, "x-runpod-worker-id": 1}`, and no step string
    contains `abcdef123456` or `Bearer k`.
  - `test_lb_step_masks_odd_header_names` (`X_Weird.Name` → `"<str>"`).
  - `test_lb_step_records_transport_failure` (`TransportFailure("dns")` →
    `{"transport": "dns"}`, status `null`).
  - `test_lb_step_documented_error_literal_survives` (`{"error": "no workers
    available"}` body keeps the string; `{"error": "something else"}` → `"<str>"`).
  - `test_ws_step_shape` and `test_lb_fixture_passes_redact_check` (a fixture built from
    every step kind passes `redact_check`; one with a 40-hex `bodySha256` in `facts`
    fails it, proving scenarios must reduce hashes to booleans).
- [ ] **Step 2: Run; expect FAIL.**
- [ ] **Step 3: Implement** `lb_step`, `lb_stream_step`, `ws_step` on `Recorder` and the
  `LB_FIELDS` allowlist and literals.
- [ ] **Step 4: Run** tests and prek; expect PASS.
- [ ] **Step 5: Commit** `test: record load-balanced observations without values`.

### Task 5: LB scenario helpers, fast scenarios and the offline fake platform

**Files:**
- Create: `conformance/lb_scenarios.py`, `tests/conformance/fake_lb.py`,
  `tests/conformance/test_lb_scenarios_fake.py`
- Modify: `conformance/scenarios.py` (`Scenario.surface` admits `"lb"`;
  `ScenarioContext.lb_handler_image: str = DEFAULT_LB_HANDLER_IMAGE`)

**Interfaces:**
- Consumes: Tasks 3–4; `_Run`, `Scenario`, `ScenarioContext` from `scenarios.py`.
- Produces in `conformance/lb_scenarios.py`:
  - `DEFAULT_LB_HANDLER_IMAGE = "conformance-lb-handler:dev"`
  - `class _LbRun(_Run)` with `lb_body(suffix="", *, workers: dict, env: dict | None =
    None, **extra) -> dict` (the Global Constraints body), `lb_endpoint(label, body) ->
    dict`, `wait_ready(endpoint_id, *, timeout_s=900) -> None` (polls
    `GET /whoami` through `lb_request` every 5 s until a 200; unrecorded),
    `lb(label, endpoint_id, method, path, *, reduce: Callable[[dict], dict] | None =
    None, **kwargs) -> tuple[int | None, dict]` (calls `lb_request`, then `rec.lb_step`
    with `facts=reduce(body)` when given), `worker_ordinal(marker: str) -> int`
    (1, 2, ... in order of first sight; markers never recorded).
  - `reduce_echo(sent: EchoSent) -> Callable[[dict], dict]` turning a handler echo into
    `{"method", "pathPreserved": bool, "queryNamesPreserved": bool, "probeHeadersPreserved":
    bool, "authForwarded": bool, "authScheme", "addedHeaderNames": [...],
    "bodyLengthMatches": bool, "bodyShaMatches": bool, "worker": ordinal}`, where
    `addedHeaderNames` are header names the worker saw that the client did not send
    (filtered as in Task 4). `@dataclass EchoSent: method, path, query_names,
    header_names, probe_values, body: bytes`.
  - `LB_SCENARIOS: dict[str, Scenario]` (surface `"lb"`), first the fast ones below.
- `tests/conformance/fake_lb.py`: `FakeLbPlatform` implementing `Target`: management
  calls for `type: LOAD_BALANCER` and `QUEUE` endpoints stored in memory (201 with
  `requestUrls`, schema-validated create via the pinned `Spec`, 422 on QUEUE_DELAY
  LB create, 404 after delete); `lb_*` calls forwarded to a loopback uvicorn running
  `create_app` (one per worker, `workers.max` workers), adding `X-Runpod-Worker-Id`;
  minimal platform answers: paused → 400 `{"error": "no workers available"}` at once,
  wrong kind → 400 `{"error": "not allowed for QB API"}`. It is a harness check, not
  evidence (module docstring says so, as `test_job_scenarios_fake.py` does).

Fast scenarios (`workers.max` 1 unless stated; each `wait_ready`s first, except
`lb_crud` and `lb_paused`):

| Scenario | Steps (labels) and observations |
|---|---|
| `lb_crud` (`workers.max` 0) | `create with QUEUE_DELAY` (checkpoint 4xx); `create endpoint` (observation `lb defaults`: `requestUrls` keys, `healthIsBasePlusPing`, `idleTimeoutShown`, `timeout`, env keys added); `create endpoint custom health path` (`HEALTH_CHECK_PATH=/healthz`; observation `healthFollowsEnv`); `get endpoint`, `list endpoints`; `patch env health path` (observation `healthFollowsPatch`); `patch scaling to QUEUE_DELAY` (recorded); `patch type` (checkpoint 4xx); `delete endpoint`, `get endpoint after delete` (404) |
| `lb_requests` | `echo bearer`, `echo bare key`, `echo no auth` (`Authorization` OMIT); `echo post body`, `echo put`, `echo patch`, `echo delete`, `echo options`, `echo head`; `echo escaped path` (`/echo/a%2Fb`), `echo repeated query and headers`; `status 418`, `status 204`, `status 500`; `cookies`, `gzip` (facts: decoded body equals the handler's JSON); observations `forwarding` (from the bearer echo) and `response headers` |
| `lb_health_url` (three endpoints: `PORT_HEALTH=8001` with `HEALTH_CHECK_PATH=/healthz`; `PORT_HEALTH=8001` alone; `HEALTH_CHECK_PATH=/healthz` alone) | per trial, observation `health <trial>`: `ready` (a worker answered within 600 s; never ready is a result, not a failure) and, when ready, `get health url <trial>` (GET `requestUrls.health` path) with `status` and `healthAnsweredByWorker` |
| `lb_kind_mismatch` | LB endpoint: `run on lb endpoint` (`POST /v2/{id}/run` on the jobs API), `runsync on lb endpoint`, `health on lb endpoint`, `openai models on lb endpoint`; QB endpoint (`workers.max` 0, run-owned): `lb host of queue endpoint` (`lb_request` to `/ping`; transport failure recorded) |
| `lb_paused` (`workers.max` 0) | `echo on paused endpoint` (budget 30 s; cut short recorded) |

- [ ] **Step 1: Failing tests** in `test_lb_scenarios_fake.py`, parametrized over
  `LB_SCENARIOS` fast entries: each runs via `run_scenario` against `FakeLbPlatform`,
  produces a fixture, passes `redact_check`, and leaves no endpoint behind;
  `test_lb_cleanup_after_checkpoint_failure` (fake makes `patch type` succeed → the
  scenario fails its checkpoint and still deletes both endpoints);
  `test_unexpected_create_success_is_cleaned_up` (fake accepts the QUEUE_DELAY create →
  that endpoint is deleted too); `test_reduce_echo` unit cases (preserved, rewritten
  path, added header names, auth forwarded or stripped); `test_lb_fixture_has_no_markers`
  (no `WORKER_MARKER` string in the fixture).
- [ ] **Step 2: Run; expect FAIL.**
- [ ] **Step 3: Implement** `_LbRun`, `reduce_echo`, the five scenarios and
  `FakeLbPlatform`. Each scenario's module docstring line states what it settles.
- [ ] **Step 4: Run** tests and prek; expect PASS.
- [ ] **Step 5: Commit** `test: add fast load-balanced probe scenarios`.

### Task 6: worker-time scenarios

**Files:**
- Modify: `conformance/lb_scenarios.py`, `tests/conformance/fake_lb.py`,
  `tests/conformance/test_lb_scenarios_fake.py`

**Interfaces:**
- Consumes: Task 5's `_LbRun`, `FakeLbPlatform`.
- Produces: six more `LB_SCENARIOS` entries; `FakeLbPlatform` gains `INIT_SECONDS`
  (via endpoint env), `DATA_PORT_DISABLED`, a 30 MiB request/response cap answering
  400 `{"error": "<str>"}`, strict affinity 404 for an unknown worker.

| Scenario | Setup | Steps and observations |
|---|---|---|
| `lb_cold_start` | `workers.min` 0, `INIT_SECONDS=20`, no warm-up | `first request` (`/whoami`, budget 900 s; timings), `second request`; `set ping 503` (`POST /control/ping-status?code=503`), then `after ping failure` every 5 s for 60 s (records each status change), observation `cold start` (`firstRequestStatus`, `firstRequestMs`, `servedAfterPingFailure`) |
| `lb_bad_gateway` | `PORT_HEALTH=8001`, `DATA_PORT_DISABLED=1`, `workers.min` 1 | `echo with dead data port` (budget 150 s), repeated 3× 10 s apart |
| `lb_stream` | warm | `sse` (`n=5`, `interval=2`, budget 60 s; observation `sse streamed` = first line arrives ≥ 4 s before the last), `slow body` (`s=20`; observation `headersBeforeBody`) |
| `lb_payload` | warm | `upload 29 MiB known length`, `upload 31 MiB known length`, `upload 31 MiB chunked` (facts: `bodyLengthMatches`, `workerSawBytes`); `download 29 MiB`, `download 31 MiB` (observation: bytes received, `cut_short`, status) |
| `lb_websocket` | warm | `ws echo` (text + binary), `ws subprotocol`, `ws refused`, `ws server close 4001`, `ws client close`, `ws idle 90 s` (observation `idleSurvived`) |
| `lb_affinity` | `workers.min` 2, `workers.max` 2 | `whoami` ×6 (observation `workersSeen`, `responseHeaderPresent`); `soft to worker 1` ×3 (uses the response header value from a prior response, in memory), `soft to unknown`, `strict to worker 2`, `strict to unknown` (checkpoint 4xx), `strict to busy worker` (worker 1 holds `/sleep?s=20`; budget 60 s; observation `strictWaitedMs`), `strict-resume to worker 2` |

- [ ] **Step 1: Failing fake-platform tests** for the six scenarios (as in Task 5), plus
  `test_affinity_header_value_never_recorded` and `test_sse_streamed_observation`
  (fake streams → `True`; a fake that buffers → `False`).
- [ ] **Step 2: Run; expect FAIL.** **Step 3: Implement.** **Step 4: Run tests and
  prek; expect PASS.**
- [ ] **Step 5: Commit** `test: add load-balanced worker-time probe scenarios`.

### Task 7: slow scenarios and CLI wiring

**Files:**
- Modify: `conformance/lb_scenarios.py`, `conformance/run.py`, `conformance/README.md`
- Test: `tests/conformance/test_lb_scenarios_fake.py`, `tests/conformance/test_harness_offline.py`

**Interfaces:**
- Produces: `ALL_SCENARIOS = {**SCENARIOS, **LB_SCENARIOS}` in `run.py`, used by
  `--scenario` choices, `_select`, `promote`; env `CONFORMANCE_LB_HANDLER_IMAGE`
  (required for `--target real` when an LB scenario is selected); `--target emulator`
  with an LB scenario exits 2 with `load-balanced scenarios replay from Plan 7`.

| Scenario (slow) | Steps |
|---|---|
| `lb_no_workers` | `workers.min` 0, `INIT_SECONDS=100000` (never ready): `request with no ready worker` (budget 200 s; status, body, `requestMs`) |
| `lb_processing_timeout` | warm, endpoint `timeout` 30000: `sleep 60 with endpoint timeout 30 s` (budget 120 s); PATCH `timeout` 0: `sleep 400 default timeout` (budget 420 s); `slow body 400` (headers first; budget 420 s; observation `endedAfterHeadersMs`) |
| `lb_affinity_timeout` | `workers.min` 1, `workers.max` 1: worker held by `/sleep?s=400`, `strict to busy worker` (budget 420 s) |

- [ ] **Step 1: Failing tests:** the three run against the fake with a fake clock;
  `test_lb_scenarios_need_include_slow`; `test_real_target_needs_lb_image`;
  `test_emulator_target_refuses_lb_scenarios`; `test_default_selection_excludes_lb_slow`.
- [ ] **Step 2: Run; expect FAIL.** **Step 3: Implement.** **Step 4: README**: the LB
  scenario table with live costs (`live_cost` strings), budgets and what each settles;
  how to run them. **Step 5: Run tests and prek; expect PASS.**
- [ ] **Step 6: Commit** `test: wire load-balanced scenarios into the conformance CLI`.

### Task 8: live run and probed rules (needs Brian)

Not delegable: Brian publishes the image and approves the run.

- [ ] **Step 1:** Brian builds and pushes the LB handler image (`linux/amd64`, new tag)
  from his own terminal. Check anonymous pull (token for `repository:<image>:pull`, HEAD
  the manifest, expect 200).
- [ ] **Step 2:** With Brian's go-ahead: `RUNPOD_API_KEY=... CONFORMANCE_LB_HANDLER_IMAGE=...
  uv run python -m conformance.run --target real --scenario <fast and worker-time LB
  scenarios>`; then, if approved, the slow ones with `--include-slow`. Expect no
  `CLEANUP FAILED`.
- [ ] **Step 3:** Review each raw fixture by eye for values that should not be there;
  promote with `--promote`.
- [ ] **Step 4:** Add "Probed rules: load-balanced endpoints" to
  `docs/design-load-balanced.md`: one verdict per checklist row (**probed** with
  `scenario: step`, **inferred**, **assumed**, **contradicts**, **inconclusive**), and
  update the design's decisions the verdicts change.
- [ ] **Step 5:** `uv run prek run --all-files`, `uv run pytest`; commit
  `docs: record the load-balanced probe results` with the fixtures.

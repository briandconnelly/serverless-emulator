# Serverless emulator, Plan 7: load-balanced endpoints, management and HTTP

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development
> (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps
> use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A test suite can create a load-balanced (LB) endpoint on the emulator, register
its own HTTP server as a worker, and send it real traffic under `requestUrls.base`, with
the platform's probed answers for auth, rejected methods, kind mismatch, pause, cold
start, no worker, processing timeout and bad gateway.

**Architecture:** A new `serverless_emulator.lb` package: a worker registry with health
checks, a dispatcher that assigns waiting requests to workers or scripted behaviors under
`Store.lock`, and a raw ASGI ingress mounted at `/_lb/v1` that buffers the request,
relays it to the worker with httpx and streams the response back byte for byte. LB
deadlines are callback timers on the job scheduler's heap, so one clock drives both
surfaces. LB fixtures replay against a real loopback emulator with the conformance LB
handler registered as the worker, at a uniform time scale.

**Tech Stack:** Python 3.12, FastAPI/Starlette (raw ASGI for ingress), uvicorn, httpx
(already a runtime dependency), pytest.

**Spec:** `docs/design-load-balanced.md` ("Design", and "Probed rules: load-balanced
endpoints", which wins where the two disagree). Evidence: `fixtures/lb_*.json`.

## Global Constraints

- Public-information rule (`AGENTS.md`): public docs, the pinned spec, public repos and
  conformance observations only.
- `uv` for everything; no new runtime dependency (`websockets` stays dev-only until
  Plan 8).
- `uv run prek run --all-files` and `uv run pytest` green at every commit; conventional
  commits; stage explicit paths.
- No lint/type suppressions without a reason in a comment.
- A rule the probe did not settle is marked **assumed** in code comments, the registry
  (`assumed=True`) and the README.
- WebSockets and worker affinity are Plan 8: a WebSocket upgrade is refused and
  `X-Runpod-Worker-Id` on a request is ignored, both visible as unsupported registry rows.
- Constants, verbatim from the probe: processing timeout `330_000` ms before response
  headers, none after; no payload limit; no no-worker deadline; methods `PATCH`,
  `OPTIONS`, `HEAD` → 403; health polled at `/ping`.

## Review Focus

1. A client that disconnects while its request waits for a worker: the request leaves
   `pendingLb` at once and no worker's in-flight count changes (Task 4).
2. A worker re-registered under the same id while a request is in flight: the request
   finishes on the old generation and in-flight counts are released exactly once
   (Task 4).
3. A chunked upload with no `Content-Length`: buffered completely and forwarded with a
   `Content-Length` (Task 5).
4. `/_lb/v1/{id}`, `/_lb/v1/{id}/` and `/_lb/v1/{id}?x=1`: all reach the worker's `/`
   (the last with its query) (Task 5).
5. A worker that closes the connection after sending headers and part of the body: the
   client sees a truncated body (connection closed), never a 502 after a 200 (Task 5).

## File map

| File | Responsibility |
|---|---|
| `src/serverless_emulator/kinds.py` | `LoadBalancerKind`; `request_urls` takes the record |
| `src/serverless_emulator/registry.py` | `lb` surface and rows |
| `src/serverless_emulator/management/rules.py` | rule `lb-scaling-request-count` |
| `src/serverless_emulator/jobs/routes.py`, `jobs/openai.py`, `worker/routes.py`, `control/routes.py` | kind mismatch on QB routes |
| `src/serverless_emulator/jobs/scheduler.py` | callback timers |
| `src/serverless_emulator/auth.py` | `job_key_ok`, shared by job routes and LB ingress |
| `src/serverless_emulator/lb/workers.py` | worker records, URL validation, health state |
| `src/serverless_emulator/lb/health.py` | health checks and the real-clock poller thread |
| `src/serverless_emulator/lb/behaviors.py` | `LbBehavior`, one-shot queue and default |
| `src/serverless_emulator/lb/dispatch.py` | `LbPlatform`: waiting requests, selection, endings, `pending` |
| `src/serverless_emulator/lb/ingress.py` | the raw ASGI app at `/_lb/v1` |
| `src/serverless_emulator/lb/relay.py` | upstream httpx client, header rules, response streaming |
| `src/serverless_emulator/lb/log.py` | the request log |
| `src/serverless_emulator/lb/control.py` | control routes under `/_emulator/v1/endpoints/{id}/lb/` |
| `src/serverless_emulator/app.py`, `__main__.py` | wiring, startup and shutdown |
| `conformance/lb_handler/` | `TIME_SCALE` |
| `conformance/lb_replay.py` | loopback emulator, handler launcher, scaled context |
| `conformance/compare.py` | `compare_lb` |

---

### Task 1: LB endpoint kind and management

**Files:**
- Modify: `src/serverless_emulator/kinds.py`, `src/serverless_emulator/management/endpoints.py:83-120`, `src/serverless_emulator/management/rules.py`, `src/serverless_emulator/registry.py`, `src/serverless_emulator/jobs/routes.py:60-77`, `src/serverless_emulator/jobs/openai.py`, `src/serverless_emulator/worker/routes.py`, `src/serverless_emulator/control/routes.py`
- Test: `tests/test_kinds.py`, `tests/management/test_endpoints.py`, `tests/management/test_rules.py`, `tests/jobs/test_routes.py`, `tests/worker/test_worker_routes.py`, `tests/control/test_control.py`, `tests/test_registry.py`

**Interfaces:**
- Produces: `EndpointKind.request_urls(self, base_url: str, record: dict) -> dict[str, str]`
  (was `endpoint_id: str`); `LoadBalancerKind` in `KINDS["LOAD_BALANCER"]` with
  `feature_id = "management.endpoints.type.LOAD_BALANCER"`, `job_operations =
  frozenset({"health"})`; `LB_PREFIX = "/_lb/v1"` and
  `lb_health_path(record: dict) -> str` in `kinds.py`; `Feature.surface:
  Literal["management", "jobs", "lb"]`.

- [ ] **Step 1: Write the failing tests**

```python
def test_lb_request_urls_follow_health_check_path():
    record = {"id": "e1", "type": "LOAD_BALANCER", "env": {"HEALTH_CHECK_PATH": "healthz"}}
    assert KINDS["LOAD_BALANCER"].request_urls("http://h:8000", record) == {
        "base": "http://h:8000/_lb/v1/e1",
        "health": "http://h:8000/_lb/v1/e1/healthz",  # a missing leading "/" is added
    }
    assert lb_health_path({"env": {}}) == "/ping"

# tests/management/test_endpoints.py
def test_create_lb_endpoint(client):          # LB body: REQUEST_COUNT scaling, cpu, image
    r = client.post("/v2/serverless", json=LB_BODY)
    assert r.status_code == 201
    assert set(r.json()["requestUrls"]) == {"base", "health"}
    assert r.json()["timeout"] == 0 and "idleTimeout" in r.json()["workers"]
    assert "X-Emulator-Warning" not in r.headers

def test_lb_create_with_queue_delay_is_422(client): ...   # schema if/then
def test_lb_patch_to_queue_delay_is_400(client): ...      # rule lb-scaling-request-count
def test_patch_env_moves_health_url(client): ...          # PATCH env HEALTH_CHECK_PATH

# tests/jobs/test_routes.py
@pytest.mark.parametrize("path", ["/run", "/runsync", "/status/x", "/stream/x",
    "/cancel/x", "/retry/x", "/purge-queue", "/openai/v1/models"])
def test_queue_routes_on_lb_endpoint_are_400(client, lb_endpoint, path):
    r = client.request("GET" if "models" in path or "status" in path or "stream" in path
                       else "POST", f"/v2/{lb_endpoint}{path}")
    assert r.status_code == 400
    assert r.headers["content-type"] == "application/problem+json"
    assert r.json()["detail"] == "not allowed for QB API"

def test_health_on_lb_endpoint_is_200(client, lb_endpoint):
    assert set(client.get(f"/v2/{lb_endpoint}/health").json()) == {"jobs", "workers"}
```

Also: a worker take on an LB endpoint answers 204 (as for an unknown endpoint); QB control
setters (`default-behavior`, `behaviors`) on an LB endpoint answer 409.

- [ ] **Step 2: Run them; they fail** (`uv run pytest tests/test_kinds.py tests/management tests/jobs/test_routes.py -q`: LB create is 501).

- [ ] **Step 3: Implement.** `to_endpoint_resource` passes the record. The kind check in
  `_endpoint_workers_max` becomes: operation not in the kind's `job_operations` → 400
  `"not allowed for QB API"` when the endpoint is LB (probed: `lb_kind_mismatch`; the
  routes other than `/run`, `/runsync`, `/openai` are **assumed**), else the existing 501.
  The OpenAI router and `status-sync` go through the same check. `idle_timeout_not_applicable`
  is unchanged (it already names `QUEUE`). Rule `lb-scaling-request-count` (update only):
  `type == "LOAD_BALANCER"` and `scaling.type != "REQUEST_COUNT"` → 400; registry row
  `management.rule.lb-scaling-request-count` supported, steps
  `lb_crud:patch scaling to QUEUE_DELAY`. `management.endpoints.type.LOAD_BALANCER` becomes
  supported, non-blocking, steps `lb_crud:create endpoint`. Fix the test that asserted the
  old 501.

- [ ] **Step 4: Run the full suite; it passes.**

- [ ] **Step 5: Commit** `feat: create and manage load-balanced endpoints`.

### Task 2: callback timers on the scheduler

**Files:**
- Modify: `src/serverless_emulator/jobs/scheduler.py`
- Test: `tests/jobs/test_scheduler.py`

**Interfaces:**
- Produces: `Scheduler.call_at(self, due_ms: int, callback: Callable[[int], None]) -> int`
  (returns a timer id; the callback runs under the lock with the due time, during
  `advance`, the real-clock driver or any operation's settle) and
  `Scheduler.cancel_call(self, timer_id: int) -> None` (idempotent). `Scheduler.lock ->
  threading.Condition` exposes `_cond` for the LB package.

- [ ] **Step 1: Write the failing tests**

```python
def test_call_at_fires_on_advance(manual_scheduler):
    fired = []
    manual_scheduler.call_at(1_000, fired.append)
    manual_scheduler.advance(999); assert fired == []
    manual_scheduler.advance(1); assert fired == [1_000]

def test_cancelled_call_never_fires(manual_scheduler): ...
def test_call_at_counts_for_next_due_ms(manual_scheduler): ...   # next_due_ms == 1_000
def test_reset_drops_calls(manual_scheduler): ...
```

- [ ] **Step 2: Run; they fail.**
- [ ] **Step 3: Implement** with `_Kind.CALL = 8` (last at an instant), the timer id in
  `waiter_id`, and `self._calls: dict[int, Callable[[int], None]]` (live while present;
  cleared by `_clear`). Ids come from a counter that, like waiter ids, never restarts.
- [ ] **Step 4: Run the suite; it passes.**
- [ ] **Step 5: Commit** `feat: add callback timers to the scheduler`.

### Task 3: worker registration and health

**Files:**
- Create: `src/serverless_emulator/lb/__init__.py` (empty), `lb/workers.py`, `lb/health.py`, `lb/control.py` (worker routes only here)
- Modify: `src/serverless_emulator/app.py`, `src/serverless_emulator/__main__.py`
- Test: `tests/lb/test_workers.py`, `tests/lb/test_health.py`

**Interfaces:**
- Produces:
  - `Health = Literal["ready", "initializing", "unhealthy"]`.
  - `@dataclass LbWorker: endpoint_id, worker_id, url, health_url, max_concurrency: int | None,
    generation: int, order: int, health: Health, ever_ready: bool, in_flight: int`.
  - `validate_origin(url: str) -> str` and `validate_health_url(url: str) -> str` (raise
    `ProblemError(422)`); `default_health_url(url: str) -> str` = `url + "/ping"`.
  - `check_health(client: httpx.Client, worker: LbWorker, timeout_s: float) -> Health`:
    200 → ready; 204 → initializing; other status → unhealthy unless `ever_ready`
    (then ready: probed, `lb_cold_start: after ping failure`); connection error or
    timeout → unhealthy.
  - `LbTimings` (frozen dataclass): `processing_timeout_ms=330_000`,
    `health_interval_s=1.0`, `health_timeout_s=5.0`.
  - `HealthPoller(platform, timings)`: a daemon thread, started by `Emulator.serve` with
    the scheduler on the real clock only, stopped at shutdown; checks every registered
    worker each interval, at most one check in flight per worker generation, and applies
    results through `LbPlatform.apply_health` (Task 4), which discards a result whose
    generation is stale.

Control routes (on the control app), all requiring `EMULATOR_CONTROL_TOKEN` to be set:
without one, 403 problem+json naming `EMULATOR_CONTROL_TOKEN`.

```
PUT    /_emulator/v1/endpoints/{id}/lb/workers/{workerId}  {"url", "healthUrl"?, "maxConcurrency"?}
DELETE /_emulator/v1/endpoints/{id}/lb/workers/{workerId}  → 204
POST   /_emulator/v1/endpoints/{id}/lb/workers/{workerId}/check
GET    /_emulator/v1/endpoints/{id}/lb/workers  → {"workers": [...]}
```

Each answers the worker as `{"workerId", "url", "healthUrl", "health", "inFlight",
"maxConcurrency"}`. `workerId` matches `^[A-Za-z0-9._-]{1,64}$` else 422; unknown endpoint
404; QB endpoint 409; `url` an `http(s)` origin with no userinfo, path (other than `/`),
query or fragment; hosts equal to or under `runpod.ai`, `runpod.io`, `runpod.net` → 422.
PUT and check run one health check before answering (`asyncio.to_thread`), on either
clock.

- [ ] **Step 1: Write the failing tests**: URL validation table (good origin; path;
  userinfo; `https://x.runpod.ai`; `ftp://`), `check_health` table against
  `httpx.MockTransport` (200, 204, 503 before and after ready, connect error), the 403
  without a control token, PUT then GET listing, re-PUT bumping `generation`, and the
  poller marking a worker ready on its next interval (real clock, interval 0.05 s).
- [ ] **Step 2: Run; they fail.**
- [ ] **Step 3: Implement.** The registry lives in `LbPlatform` (Task 4 owns the class;
  create it here with `workers` and `apply_health` only, under `scheduler.lock`).
- [ ] **Step 4: Run the suite; it passes.**
- [ ] **Step 5: Commit** `feat: register load-balanced workers and check their health`.

### Task 4: dispatch and scripted behaviors

**Files:**
- Create: `lb/dispatch.py` (complete `LbPlatform`), `lb/behaviors.py`
- Modify: `lb/control.py`, `src/serverless_emulator/app.py` (`EmulatorState.lb`,
  `lb_timings`), `management/endpoints.py` (update and delete hooks),
  `control/routes.py` (`reset`, `/clock` `pendingLb`)
- Test: `tests/lb/test_dispatch.py`, `tests/lb/test_behaviors.py`

**Interfaces:**
- Consumes: `Scheduler.call_at`, `cancel_call`, `lock` (Task 2); `LbWorker` (Task 3).
- Produces:
  - `LbBehavior` (pydantic, `extra="forbid"`, frozen): `worker: Literal["scripted",
    "external"] = "scripted"`, `delayMs: StrictNonNegativeInt = 0`, `status: int = 200`
    (100–599), `headers: dict[str, str] = {}`, `body: JsonValue = None`, `workerId: str =
    "scripted"`. With `worker="external"` every other field keeps its default, else 422.
  - `Lease` (the outcome of a wait): either `Lease(worker: LbWorker, generation: int)` or
    `Lease(behavior: LbBehavior)`; `Ending(status: int, title: str, detail: str, code:
    str | None)` for requests ended by the platform.
  - `LbPlatform.acquire(self, endpoint_id: str, loop) -> asyncio.Future[Lease | Ending]`;
    `LbPlatform.release(self, lease: Lease) -> None` (exactly once per worker lease;
    a stale generation releases nothing on the new one); `pending(self) -> int` (requests
    waiting for a worker or a scripted delay); `endpoint_changed(endpoint_id)`,
    `forget_endpoint(endpoint_id)`, `reset()`, `shutdown()`.
- Control routes: `PUT`/`DELETE .../lb/default-behavior`, `POST .../lb/behaviors` (a
  non-empty list; `{"queued": n}`), as for QB.

Rules:
- Per request, after the ingress checks: the next one-shot behavior (consumed now), else
  the default, else external. A scripted behavior answers after `delayMs` on the scheduler
  clock (counted in `pending`; a `delayMs` greater than the processing timeout answers the
  timeout instead, at the timeout).
- External: active workers are the `ready` ones in registration order, at most
  `workers.max`; pick the active worker with `in_flight < max_concurrency` (or no limit)
  and the fewest in flight, ties by registration order (**assumed**). With none, the
  request waits, FIFO, with no deadline (probed: `lb_no_workers`); it is re-dispatched on
  every health change, registration, release and `endpoint_changed`.
- Endings for waiting requests: endpoint paused by PATCH → 409 `ENDPOINT_PAUSED`; endpoint
  deleted → 404 `endpoint not found`; reset and shutdown → 503 `The emulator is shutting
  down.` (reset: `The emulator was reset.`). A cancelled future (client gone) is removed
  from the queue by its done-callback.
- Re-registering or removing a worker leaves in-flight leases on the old generation; their
  release decrements nothing on the new worker.

- [ ] **Step 1: Write the failing tests**, on a manual-clock scheduler with workers marked
  ready through `apply_health`:

```python
async def test_waits_then_gets_worker_when_ready(platform, endpoint): ...
async def test_fewest_in_flight_wins_ties_by_order(platform, endpoint): ...
async def test_workers_max_limits_active_workers(platform, endpoint): ...
async def test_max_concurrency_makes_worker_busy(platform, endpoint): ...
async def test_cancelled_waiter_leaves_pending(platform, endpoint):   # Review Focus 1
    future = platform.acquire(endpoint, asyncio.get_running_loop())
    assert platform.pending() == 1
    future.cancel(); await asyncio.sleep(0)
    assert platform.pending() == 0
async def test_reregistered_worker_releases_once(platform, endpoint):  # Review Focus 2
    ...  # lease on gen 1, re-PUT (gen 2), release lease: gen-2 in_flight stays 0
async def test_pause_ends_waiters_with_409(platform, endpoint): ...
async def test_delete_ends_waiters_with_404(platform, endpoint): ...
async def test_one_shot_before_default_before_external(platform, endpoint): ...
async def test_scripted_delay_fires_on_advance(platform, endpoint): ...
def test_external_behavior_rejects_scripted_fields(): ...
```

- [ ] **Step 2: Run; they fail.**
- [ ] **Step 3: Implement.** Futures are resolved with `loop.call_soon_threadsafe`, as the
  scheduler's `_release` does. `/clock` gains `"pendingLb": state.lb.pending()`.
- [ ] **Step 4: Run the suite; it passes.**
- [ ] **Step 5: Commit** `feat: dispatch load-balanced requests to workers and scripts`.

### Task 5: ingress and relay

**Files:**
- Create: `lb/ingress.py`, `lb/relay.py`
- Modify: `src/serverless_emulator/auth.py`, `src/serverless_emulator/app.py`
  (`app.mount(LB_PREFIX, ...)` before the job routers), `__main__.py` (close the relay's
  client at shutdown)
- Test: `tests/lb/test_ingress.py` (a real loopback emulator and a real upstream server,
  both uvicorn on free ports in threads; a fixture in `tests/lb/conftest.py`)

**Interfaces:**
- Consumes: `LbPlatform.acquire`/`release` (Task 4); `job_key_ok(value: str, config:
  EmulatorConfig) -> bool` (this task, extracted from `require_job_auth`, which keeps its
  behavior).
- Produces: `create_lb_ingress(config: EmulatorConfig, state: EmulatorState) -> ASGIApp`;
  `Relay` with `async def forward(...)` and `async def aclose()`.

Order per request (HTTP scopes): auth (Bearer or bare key; 401 problem+json `Missing or
malformed API key.`) → method `PATCH`/`OPTIONS`/`HEAD` → 403 problem+json (HEAD without a
body) → unknown endpoint → 404 problem+json `endpoint not found` (**assumed**: live is a
DNS failure) → QB endpoint → 400 `not allowed for QB API` → `workers.max` 0 → 409
`ENDPOINT_PAUSED` → read the whole body → `acquire`. WebSocket scopes are refused (close
before accept, so the client sees 403) until Plan 8.

Relay rules:
- Target: `scope["raw_path"]` minus `/_lb/v1/{id}` (empty → `/`), plus `?` and the raw
  query string when present.
- Request headers in order, repeats kept, minus hop-by-hop (`connection`, `keep-alive`,
  `proxy-authenticate`, `proxy-authorization`, `te`, `trailer`, `transfer-encoding`,
  `upgrade`, and names listed in `Connection`), `authorization`, `host` and
  `content-length`; plus `x-forwarded-for` (client address), `x-forwarded-host` (the
  request's host) and `x-forwarded-proto` (scheme). The upstream client adds no headers of
  its own (clear `client.headers`), follows no redirects, ignores proxy environment
  variables and keeps no cookies.
- Response: status and header pairs as received (repeats kept) minus hop-by-hop, plus
  `x-runpod-worker-id: <workerId>`; body from `aiter_raw()`, sent as each chunk arrives.
- Processing timeout: `call_at(now + processing_timeout_ms)` when the request is
  dispatched, cancelled when headers arrive. Firing before headers cancels the upstream
  request and answers 504 `text/html`. After headers there is no deadline.
- Before headers, a connect error, a reset or a protocol error → 502 `text/html`, no
  `x-runpod-worker-id`. After headers, an upstream failure ends the client's response
  without completing it (no 502).
- Client disconnect (an `http.disconnect` from `receive`) cancels the wait or the
  upstream request; the lease is released.
- Scripted responses: JSON `body` as `application/json` unless `headers` sets a content
  type; a string as is (`text/plain; charset=utf-8` by default); `None` empty.

- [ ] **Step 1: Write the failing tests**, through the loopback fixture with the upstream
  a small Starlette app (not the conformance handler):

```python
def test_echo_preserves_path_query_headers_body(lb): ...   # escapes, repeated query/headers
def test_authorization_is_not_forwarded(lb): ...
def test_forwarded_headers_added_and_no_client_defaults(lb): ...  # no user-agent added
@pytest.mark.parametrize("method", ["PATCH", "OPTIONS", "HEAD"])
def test_rejected_methods_are_403(lb, method): ...
def test_bare_key_and_bearer_accepted_no_auth_401(lb): ...
def test_paused_endpoint_is_409(lb): ...
def test_qb_endpoint_on_lb_ingress_is_400(lb): ...
def test_repeated_set_cookie_and_gzip_relayed_raw(lb): ...
def test_sse_arrives_event_by_event(lb): ...
def test_worker_id_header_on_worker_responses_only(lb): ...
def test_dead_data_port_is_502_text_html(lb): ...
def test_processing_timeout_is_504_before_headers_only(lb_fast_timeout): ...
def test_chunked_upload_is_forwarded_with_content_length(lb): ...   # Review Focus 3
@pytest.mark.parametrize("suffix", ["", "/", "?x=1"])
def test_endpoint_root_forms_reach_worker_root(lb, suffix): ...       # Review Focus 4
def test_upstream_failure_after_headers_truncates(lb): ...           # Review Focus 5
def test_client_disconnect_while_waiting_frees_nothing(lb): ...
def test_scripted_response_and_delay(lb_manual): ...
def test_websocket_upgrade_refused(lb): ...
def test_client_follows_request_urls_base(lb): ...   # httpx.Client(base_url=requestUrls.base)
```

- [ ] **Step 2: Run; they fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the suite; it passes.**
- [ ] **Step 5: Commit** `feat: relay load-balanced traffic to registered workers`.

### Task 6: request log

**Files:**
- Create: `lb/log.py`
- Modify: `lb/ingress.py`, `lb/control.py`, `lb/dispatch.py` (cleared by reset and delete)
- Test: `tests/lb/test_log.py`

**Interfaces:**
- Produces: `GET /_emulator/v1/endpoints/{id}/lb/requests` → `{"requests": [...]}`, oldest
  first, at most 1000 per endpoint. Entry fields: `at` (ms, scheduler clock), `method`,
  `path` (raw, without query), `queryNames`, `headerNames`, `authScheme` (`"bearer"`,
  `"bare"`, `null`), `bodyLength`, `behavior` (`"scripted"`, `"external"`, `null`),
  `workerId`, `status`, `responseLength`, `outcome` (`completed`, `no_workers`,
  `timeout`, `bad_gateway`, `rejected`, `client_disconnect`), `durationMs`.

- [ ] **Step 1: Write the failing tests**: one entry per outcome; no query value, header
  value or body ever appears (assert a secret marker sent in each is absent from the
  JSON); the 1001st entry drops the oldest; reset and delete clear it.
- [ ] **Step 2: Run; they fail.**
- [ ] **Step 3: Implement.** A rejected request (401, 403, 404, 400, 409) is logged with
  `outcome: "rejected"` only when its endpoint exists. A `logging.Filter` on
  `uvicorn.access`, installed by `Emulator`, drops the query string from `/_lb/v1/` paths
  (test: a record for `/_lb/v1/e/x?secret=1` is rendered without `secret`).
- [ ] **Step 4: Run the suite; it passes.**
- [ ] **Step 5: Commit** `feat: log load-balanced requests`.

### Task 7: replay the LB fixtures

**Files:**
- Create: `conformance/lb_replay.py`
- Modify: `conformance/lb_handler/__main__.py`, `conformance/lb_handler/app.py`
  (`TIME_SCALE`), `conformance/compare.py`, `conformance/run.py` (the emulator-target
  message), `tests/conformance/test_fixtures.py`
- Test: `tests/conformance/test_lb_handler.py`, `tests/conformance/test_fixtures.py`,
  `tests/conformance/test_compare_lb.py`

**Interfaces:**
- Produces:
  - Handler env `TIME_SCALE` (default `1`): every handler sleep and `INIT_SECONDS` is
    multiplied by it. Live behavior is unchanged.
  - `LB_REPLAY_TIME_SCALE = 0.01`; `LB_REPLAY_MIN_CLIENT_TIMEOUT_S = 2.0`.
  - `replay_lb(name: str, spec: Spec) -> ScenarioResult`: starts a loopback emulator
    (both apps on free ports, real clock, `LbTimings` scaled, scheduler and poller
    started), runs the scenario with `run_scenario(..., sleep=scaled_sleep,
    clock=scaled_clock)` through an `LbReplayTarget`, and stops everything.
  - `LbReplayTarget(EmulatorTarget)`: after a successful create of a `LOAD_BALANCER`
    endpoint with `workers.max` ≥ 1, launches `workers.max` handler servers (threads,
    uvicorn) with the endpoint's `env` (`PORT` and `PORT_HEALTH` mapped to free ports,
    the same port when equal, `TIME_SCALE` set) and registers each through the control
    API (`url` the data port; `healthUrl` the health port + `/ping`); stops them when the
    endpoint is deleted. LB client timeouts are scaled, floored at
    `LB_REPLAY_MIN_CLIENT_TIMEOUT_S`.
  - `compare_lb(expected: dict, actual: dict) -> list[str]`: `compare_jobs`, plus each
    step's `transport`, `headerCounts` and `cutShort`; `body.addedHeaderNames` is removed
    from both sides first (the live platform adds CDN headers the emulator does not; the
    `x-forwarded-*` subset is checked by Task 5's tests).
- Replayed: `lb_crud`, `lb_paused`, `lb_requests`, `lb_health_url`, `lb_kind_mismatch`,
  `lb_cold_start`, `lb_bad_gateway`, `lb_stream`, `lb_payload`, `lb_no_workers`,
  `lb_processing_timeout`. Not replayed until Plan 8: `lb_websocket`, `lb_affinity`,
  `lb_affinity_timeout` (listed in `LB_PLAN_8`, asserted to be exactly the remaining LB
  fixtures).

- [ ] **Step 1: Write the failing tests**: `compare_lb` unit tests (a `transport` or
  `headerCounts` difference is reported; `addedHeaderNames` is not); a handler test that
  `TIME_SCALE=0.01` makes `/sleep?s=1` answer in under 0.5 s; and in `test_fixtures.py`
  `test_lb_fixtures_match_emulator` parametrized over the replayed set, asserting
  `compare_lb(fixture, replay_lb(name).fixture) == []`.
- [ ] **Step 2: Run; they fail.**
- [ ] **Step 3: Implement.** Differences that remain are emulator bugs: fix them in the
  owning module, not by exemption. An exemption, if one is unavoidable, goes in an
  `LB_STEP_EXEMPT` set with the reason and a design-doc gap, as `JOB_STEP_EXEMPT` does.
  `run.py --target emulator` with an LB scenario still exits 2, now saying LB scenarios
  replay offline (`tests/conformance/test_fixtures.py`).
- [ ] **Step 4: Run the suite; it passes, and the LB replay adds under 60 s.**
- [ ] **Step 5: Commit** `test: replay load-balanced fixtures against the emulator`.

### Task 8: registry rows and docs

**Files:**
- Modify: `src/serverless_emulator/registry.py`, `tests/conformance/test_fixtures.py`
  (`test_supported_features_have_fixture_steps` covers the `lb` surface and fixtures),
  `README.md` (feature list, LB section, matrix), `docs/design.md` (LB endpoints, pointing
  to `design-load-balanced.md`), `docs/design-load-balanced.md` (status line: Plan 7
  shipped), `conformance/README.md` (LB replay)

**Interfaces:**
- Rows, surface `lb`, each supported with fixture steps from the replayed set unless
  stated: `lb.http` (`lb_requests:echo bearer`, `echo escaped path`, `echo repeated query
  and headers`, `status 418`), `lb.auth` (`lb_requests:echo bare key`, `echo no auth`),
  `lb.methods` (`lb_requests:echo patch`, `echo options`, `echo head`),
  `lb.kind-mismatch` (`lb_kind_mismatch:run on lb endpoint`, `lb host of queue endpoint`),
  `lb.paused` (`lb_paused:echo on paused endpoint`), `lb.health-url`
  (`lb_health_url:get health url split port default path`), `lb.cold-start`
  (`lb_cold_start:first request`, `after ping failure`), `lb.stream` (`lb_stream:sse`,
  `slow body`), `lb.payload` (`lb_payload:upload 31 MiB chunked`, `download 31 MiB`),
  `lb.bad-gateway` (`lb_bad_gateway:echo with dead data port`), `lb.no-workers`
  (`lb_no_workers:request with no ready worker`; `assumed=True`: what happens after
  200 s is unprobed), `lb.processing-timeout` (`lb_processing_timeout:sleep 400 default
  timeout`, `slow body 400`); unsupported: `lb.websocket` (blocking), `lb.affinity`.

- [ ] **Step 1: Update the fixture-steps test to include `lb`; run it; it fails** (no rows).
- [ ] **Step 2: Add the rows; regenerate the README matrix** (`render_matrix`).
- [ ] **Step 3: Write the docs.** README: an LB section (create, register a worker with
  the control token, URL construction `requestUrls.base` + path, shared-origin limits,
  `Authorization` not forwarded, no payload limit, no-worker requests wait until the
  client gives up, the request log), and the **assumed** list. Remove "Load-balanced
  endpoints … always return 501".
- [ ] **Step 4: `uv run prek run --all-files` and `uv run pytest`; both pass.**
- [ ] **Step 5: Commit** `docs: document load-balanced endpoints`.

## Out of scope (Plan 8)

WebSocket relay, worker affinity, Testcontainers helpers (`register_lb_worker` and the
rest) and the example suite's LB test.

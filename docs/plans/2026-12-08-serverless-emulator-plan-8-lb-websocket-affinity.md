# Serverless emulator, Plan 8: load-balanced WebSockets, worker affinity and the client

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development
> (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps
> use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A test suite can open WebSockets to its own worker through an LB endpoint, steer
requests with `X-Runpod-Worker-Id` (soft, strict, `strict-resume`), and do all of it from
the Testcontainers module, with the `lb_websocket`, `lb_affinity` and
`lb_affinity_timeout` fixtures replayed.

**Architecture:** Affinity extends `LbPlatform`'s dispatcher: a waiter carries an optional
`Affinity`; strict waiters queue per worker and expire on a scheduler timer, so the
manual clock drives the strict wait like every other LB deadline. WebSockets reuse the
ingress checks and `acquire`, then a new `lb/websocket.py` opens the upstream handshake
(under the same processing deadline as HTTP response headers), accepts the client with
the worker's subprotocol and pumps messages both ways; rejections before accept use the
ASGI `websocket.http.response` extension. The Testcontainers client gains LB helpers and
the example suite an LB test against a sibling worker container.

**Tech Stack:** Python 3.12, Starlette raw ASGI, uvicorn 0.55 (its default WebSocket
backend is `websockets_sansio_impl`), `websockets` 17.4 (asyncio client; becomes a
runtime dependency), httpx, pytest, Testcontainers.

**Spec:** `docs/design-load-balanced.md` ("Relay" → WebSockets, "Worker affinity",
"Testcontainers (Python)", and "Probed rules: load-balanced endpoints", which wins where
they disagree). Evidence: `fixtures/lb_websocket.json`, `fixtures/lb_affinity.json`,
`fixtures/lb_affinity_timeout.json`. Plan 7 (`docs/plans/…-plan-7-lb-http.md`) built
everything this plan extends. Revised after a Codex review of the first draft.

## Global Constraints

- Public-information rule (`AGENTS.md`): public docs, the pinned spec, public repos and
  conformance observations only.
- `uv` for everything, including Dockerfiles; `websockets>=17.4` moves from the `dev`
  group to `dependencies` (already in `uv.lock` through `uvicorn[standard]`); no other
  new runtime dependency.
- `uv run prek run --all-files` and `uv run pytest` green at every commit; conventional
  commits; stage explicit paths.
- No lint/type suppressions without a reason in a comment.
- A rule the probe did not settle is marked **assumed** in code comments, the registry
  (`assumed=True`) and the README, and has its own test.
- Constants, from the probe: strict-affinity wait `300_000` ms (live: 400 after
  301 062 ms); strict to an unregistered worker → 404 problem+json; strict timeout → 400
  problem+json; neither carries `X-Runpod-Worker-Id`; a refused WebSocket handshake →
  403; a worker's close code (4001) reaches the client; a 90 s idle session survived.
- Problem `detail` wording (builder's choice, citing the docs' reasons):
  `affinity_worker_gone: the requested worker is not registered on this endpoint.` and
  `worker_timeout: timed out waiting for worker.`
- Upstream connections never follow redirects and ignore proxy settings (design
  "Workers"); LB query values never reach a log (design "Inspection").

## Review Focus

1. The affinity replays depend on ordering at a 0.01 time scale: run
   `uv run pytest tests/conformance/test_fixtures.py -k "lb_affinity" -q` 20 times in a
   loop (Task 3, Step 4); one failure is a bug.
2. A strict request waiting on a busy worker must not block unpinned requests queued
   behind it while another worker is free (Task 1:
   `test_strict_waiter_does_not_block_others`).
3. A WebSocket client that leaves while waiting for a worker, or during the upstream
   handshake, takes no lease and leaves `pendingLb` (Task 2:
   `test_ws_client_leaves_while_waiting`, `test_ws_client_leaves_during_handshake`).
4. A worker that drops the TCP connection, or sends an empty close frame: the client gets
   1011 or 1000, never a reserved code or a hang (Task 2:
   `test_ws_upstream_abort_is_1011`, `test_ws_upstream_empty_close_is_1000`).
5. A synthetic query value on a WebSocket URL never appears in emitted logs, accepted or
   denied (Task 2: `test_ws_query_values_not_logged`).

## File map

| File | Responsibility |
|---|---|
| `src/serverless_emulator/lb/affinity.py` (new) | `Affinity`, `parse_affinity`, `WORKER_ID_HEADER` |
| `src/serverless_emulator/lb/dispatch.py` | affinity-aware waiters, strict queues and timers, new endings |
| `src/serverless_emulator/lb/health.py` | `LbTimings.affinity_timeout_ms` |
| `src/serverless_emulator/lb/log.py` | `ending_outcome` reads `Ending.outcome`; WebSocket log filter; `install_lb_log_filters` |
| `src/serverless_emulator/lb/relay.py` | shared header constant; `RequestOutcome` return type; public `html_error` |
| `src/serverless_emulator/lb/ingress.py` | shared checks for HTTP and WebSocket scopes; affinity header; WebSocket branch |
| `src/serverless_emulator/lb/websocket.py` (new) | upstream handshake, accept/deny, message pumps, close mapping |
| `src/serverless_emulator/__main__.py` | install the log filters through `install_lb_log_filters` |
| `conformance/lb_handler/{app,__main__}.py` | per-worker marker |
| `conformance/targets.py`, `conformance/lb_scenarios.py`, `conformance/lb_replay.py`, `conformance/compare.py` | hold barrier hook, WebSocket time scaling, scoped `maxConcurrency`, numeric facts |
| `tests/conformance/test_fixtures.py` | Plan 8 fixtures replayed; ordinal-presence exemption |
| `src/serverless_emulator/registry.py`, `README.md`, `docs/design.md`, `docs/design-load-balanced.md`, `conformance/README.md` | rows and docs |
| `clients/python/…/{container,control}.py`, `clients/python/README.md` | LB helpers |
| `examples/sample_app/lb_worker/` (new), `examples/sample_app/test_lb_sample.py` (new) | LB example |

---

### Task 1: worker affinity

**Files:**
- Create: `src/serverless_emulator/lb/affinity.py`
- Modify: `src/serverless_emulator/lb/dispatch.py`, `lb/health.py` (`LbTimings`),
  `lb/log.py` (`ending_outcome`), `lb/relay.py` (use `WORKER_ID_HEADER`; `forward`
  returns `RequestOutcome`), `lb/ingress.py` (read the header, pass it to `acquire`)
- Test: `tests/lb/test_affinity.py` (new; import `make_rig`, `register`, `in_flight`,
  `settle` from `tests/lb/test_dispatch.py`), `tests/lb/test_ingress.py`,
  `tests/lb/conftest.py` (`_running_lb` gains `workers_max: int = 1`; fixture
  `lb_two_workers`: `workers_max=2`, a second upstream server registered as `worker-2`)

**Interfaces:**
- Produces:
  - `Affinity(mode: Literal["soft", "strict"], worker_id: str)` (frozen dataclass),
    `parse_affinity(value: str | None) -> Affinity | None` and
    `WORKER_ID_HEADER = "x-runpod-worker-id"` in `lb/affinity.py`.
  - `LbPlatform.acquire(endpoint_id, loop, affinity: Affinity | None = None)`.
  - `Ending` gains `outcome: RequestOutcome = field(default="no_workers", compare=False)`
    (metadata: existing equality assertions in `tests/lb/test_dispatch.py` keep passing);
    `PAUSED` sets `"rejected"`, `PROCESSING_TIMEOUT` `"timeout"`; `ending_outcome(ending)
    -> RequestOutcome` returns `ending.outcome`. A test pins each constant's outcome.
  - `AFFINITY_WORKER_GONE = Ending(404, "Not Found", <detail>, outcome="rejected")`,
    `AFFINITY_TIMEOUT = Ending(400, "Bad Request", <detail>, outcome="timeout")` (`code`
    None: the fixture bodies carry only `detail`, `status`, `title`).
  - `LbTimings.affinity_timeout_ms: int = 300_000`.

Rules (**probed** unless marked):
- `parse_affinity`: `None`, empty or whitespace → `None`. Split on the first run of
  whitespace; a first token `strict` or `strict-resume` (case-insensitive, **assumed**)
  with a non-empty rest → strict on the stripped rest; anything else → soft on the
  stripped whole value. `strict-resume` is strict (registered workers never scale down;
  **partial**). Only the first `X-Runpod-Worker-Id` header counts (**assumed**). The
  header is still forwarded to the worker (**assumed**, unchanged from Plan 7).
- Affinity steers only the external path: a one-shot or default scripted behavior is
  selected first and ignores the header.
- Soft: the named worker serves if active and not busy; otherwise normal selection.
  Never fails.
- Strict: a worker id not registered on the endpoint at `acquire` →
  `AFFINITY_WORKER_GONE` at once. Otherwise the request waits while the worker is busy,
  initializing, unhealthy or not active (`workers.max`), for at most
  `affinity_timeout_ms` from `acquire`, then `AFFINITY_TIMEOUT`. Removing the worker
  ends its strict waiters with `AFFINITY_WORKER_GONE` at once (**assumed**);
  re-registering the id keeps them waiting, with their original deadline, for the new
  generation. Pause ends them with `PAUSED`; delete, reset and shutdown as any waiter.
- Deadline precedence: every change that can make a worker available (release, health,
  registration, `workers.max`) dispatches synchronously under the scheduler lock, so the
  strict timer, which runs under the same lock, finds its waiter only when it is still
  unservable; a waiter already detached (served, cancelled) makes the timer a no-op.

Dispatch structure: keep `_external_waiters[endpoint]` (unpinned and soft, FIFO) and add
`_strict_waiters[(endpoint, worker_id)]: deque[int]`; `_Waiter` gains `affinity`.
`_detach` removes a waiter from whichever queue holds it and cancels its timer (the strict
deadline uses `_Waiter.timer_id`). `endpoint_changed` (pause) and `remove` handle the
strict queues. `_dispatch(endpoint)` loops: compute the available workers (active, not
busy); among the plain queue's head and the strict-queue heads of available workers
(skipping stale or done waiters as today), serve the waiter with the lowest id; a plain
waiter gets its soft target if available, else the fewest-in-flight rule. Stop when
nothing is servable. The plain queue's head pop stays O(1).

- [ ] **Step 1: Write the failing tests** in `tests/lb/test_affinity.py` (two ready
  workers, `workers_max=3`, unless stated):
  - `test_parse_affinity` (parametrized): `None`/`""`/`"  "` → `None`; `"w1"` → soft
    `w1`; `"strict w1"`, `"STRICT  w1 "`, `"strict-resume w1"` → strict `w1`;
    `"strict"` → soft `strict`.
  - `test_ending_outcomes`: `PAUSED` → `rejected`, `PROCESSING_TIMEOUT` → `timeout`,
    `ENDPOINT_GONE` → `no_workers`, `AFFINITY_WORKER_GONE` → `rejected`,
    `AFFINITY_TIMEOUT` → `timeout`.
  - `test_soft_prefers_named_worker`: soft `worker-2` → leased to `worker-2`.
  - `test_soft_falls_back_when_named_busy_or_unknown`: `worker-2` registered with
    `max_concurrency=1`; acquire a strict `worker-2` lease and assert it is `worker-2`;
    then soft `worker-2` → `worker-1`; soft `nobody` → `worker-1`.
  - `test_strict_unknown_is_404`: strict `nobody` → `AFFINITY_WORKER_GONE`,
    `pending() == 0`.
  - `test_strict_waits_for_busy_worker_then_served`: `worker-1` `max_concurrency=1`
    leased; strict `worker-1` pending although `worker-2` is free; release at 299 999 ms →
    served by `worker-1`.
  - `test_strict_times_out_at_300_s`: busy `worker-1`; advance `299_999` → pending;
    advance `1` → `AFFINITY_TIMEOUT`; `pending() == 0`.
  - `test_strict_waiter_does_not_block_others`: `worker-1` busy, strict `worker-1`
    queued first, then an unpinned request → unpinned gets `worker-2` at once.
  - `test_strict_waits_for_unready_worker`: `worker-1` registered not ready; strict waits;
    `apply_health(…, 200)` → served.
  - `test_strict_waits_for_inactive_worker`: `workers_max=1`, `worker-2` registered second
    and ready but not active; strict `worker-2` waits; PATCH `workers.max` 2 → served.
  - `test_strict_waiter_ends_when_worker_removed` → `AFFINITY_WORKER_GONE` at once.
  - `test_strict_waiter_survives_reregistration`: re-register `worker-1` at 100 000 ms,
    mark the new generation ready → served by the new generation; a second such waiter
    on a still-unready new generation times out at 300 000 ms from its acquire.
  - `test_cancelled_strict_waiter_timer_is_harmless`: cancel the future, `settle()`,
    advance 300 000 → nothing resolves, `pending() == 0`.
  - `test_stale_release_after_reregistration`: lease on generation 1, re-register,
    release the old lease → new generation's `in_flight` stays 0.
  - `test_pause_ends_strict_waiters_with_409`.
  - `test_scripted_behavior_ignores_affinity`: a queued scripted behavior answers strict
    `nobody` with the script.
  - In `tests/lb/test_ingress.py`, `test_affinity_header_routes_http` (`lb_two_workers`;
    the two upstreams answer distinguishable `/whoami` bodies): `strict worker-2` → 200
    from upstream 2 with `x-runpod-worker-id: worker-2`; `strict nobody` → 404
    `application/problem+json` without `x-runpod-worker-id`, logged with outcome
    `rejected`.
- [ ] **Step 2: Run** `uv run pytest tests/lb -q`; the new tests fail.
- [ ] **Step 3: Implement** per Interfaces and Rules.
- [ ] **Step 4: Run** `uv run pytest tests/lb -q`; all pass, including
  `test_large_backlog_drains_without_queue_scans` unchanged.
- [ ] **Step 5: Commit** `feat: route load-balanced requests by X-Runpod-Worker-Id`.

### Task 2: WebSocket relay

**Files:**
- Create: `src/serverless_emulator/lb/websocket.py`
- Modify: `lb/ingress.py`, `lb/relay.py` (rename `_html_error` → `html_error`),
  `lb/log.py`, `src/serverless_emulator/__main__.py`, `pyproject.toml`, `uv.lock`
  (`uv lock`)
- Test: `tests/lb/test_websocket.py` (new); `tests/lb/test_ingress.py` (replace
  `test_websocket_upgrade_refused`, which asserts every upgrade gets 403, with
  `test_raw_upgrade_without_auth_is_401`); `tests/lb/conftest.py`: a `ws_upstream`
  fixture serving `websockets.asyncio.server.serve` on a loopback thread (not Starlette:
  tests need the transport) with paths `/ws` (echo; select `conformance.v1` when
  offered), `/refuse` (reject 403), `/deny-teapot` (418 with body `no` and two
  `x-a` headers), `/redirect` (302 to a second listener whose connection count must stay
  0), `/close?code=N` (close N after one echo), `/empty-close` (send an empty close frame
  after one echo; in websockets 17 `close(code=1005)` serializes as an empty frame —
  verify), `/abort` (`transport.abort()` after one echo), `/gate` (accept only after a
  test-held `threading.Event`), and `closed` events per connection; an `lb_ws` fixture
  (manual clock, `workers_max=2`, `ws_upstream` registered as `worker-1` with
  `maxConcurrency=1`); `_running_lb` calls `install_lb_log_filters()`.

**Interfaces:**
- Consumes: `LbPlatform.acquire(…, affinity)`, `release`, `track`/`untrack`,
  `arm_deadline`/`disarm_deadline`; `render_ending`, `html_error`, `_without_hop_by_hop`,
  `worker_path` from `lb/relay.py`; `_scripted_response` from ingress.
- Produces:
  - `async def deny(scope: Scope, send: Send, response: Response) -> tuple[int, int]`:
    the status and body length actually sent. With `"websocket.http.response" in
    scope.get("extensions", {})`: `websocket.http.response.start` (status; lowercase
    byte header pairs, repeats kept) and `websocket.http.response.body`. Otherwise
    `websocket.close` code 1008, reported as `(403, 0)`.
  - `async def relay_websocket(scope, receive, send, lease: Lease, disconnect:
    asyncio.Task[Message], platform: LbPlatform, scheduler: Scheduler, timings:
    LbTimings) -> tuple[int, int, RequestOutcome]` (status sent, body length, outcome).
  - `WS_MAX_MESSAGE_BYTES = 16 * 1024 * 1024` (uvicorn's `ws_max_size` default, applied
    to the upstream leg; uvicorn applies its own to the client leg) and
    `WS_MAX_QUEUE = 16` (the upstream client's frame high-water mark): the builder's
    limits from "Left to the builder".
  - `LbWebSocketLogFilter` and `install_lb_log_filters() -> None` in `lb/log.py`: adds
    `LbAccessFilter` to `uvicorn.access` and `LbWebSocketLogFilter` to `uvicorn.error`
    (each once). The new filter rewrites records whose `msg` starts with
    `'%s - "WebSocket %s"'` and whose path argument starts with `/_lb/v1/`, dropping the
    query (uvicorn 0.55 logs `get_path_with_query_string` there on accept and deny).
    `__main__.py` calls `install_lb_log_filters()` instead of adding the access filter.

Ingress: one function runs the platform checks for both scope types: auth → method (HTTP
only) → unknown endpoint → QB kind → paused. A `websocket` scope first awaits
`websocket.connect`, runs the checks, `deny`s a rejection, then calls `acquire` with the
parsed affinity and creates one disconnect watcher task (the only `receive()` caller
until the session's client pump takes over by first consuming the watcher's result). Exit
paths mirror HTTP: disconnect first → nothing sent; ending → `deny(render_ending(…))`;
scripted → `deny(_scripted_response(…))` (a script refuses the upgrade); external →
`relay_websocket`. The `finally` cancels the future, releases any delivered lease (as
HTTP does), stops the watcher, and logs one entry: method `GET`, the status sent, the
denial body length (0 for 101), the outcome.

`relay_websocket` rules:
- Before connecting: `track` the session; an `Ending` returned → `deny` it. Arm the
  processing deadline (`timings.processing_timeout_ms`, from dispatch, as for HTTP
  headers); a `handshake_done` flag makes a stale timeout a no-op, as `headers_arrived`
  does for HTTP.
- Upstream URI: the worker URL with `http`→`ws`, `https`→`wss`, plus the raw worker path
  and query. Headers: the client's handshake headers minus hop-by-hop, `authorization`,
  `host` and every `sec-websocket-*`, plus the three `x-forwarded-*`; offer
  `scope["subprotocols"]`. `connect(..., proxy=None, open_timeout=None,
  ping_interval=None, max_size=WS_MAX_MESSAGE_BYTES, max_queue=WS_MAX_QUEUE,
  user_agent_header=None)`, and set `process_redirect = lambda exc: exc` on the
  `connect` object before awaiting it, so a 3xx surfaces as `InvalidStatus`. No upstream
  keepalive (**assumed**); uvicorn still pings the client.
- The handshake runs as a task awaited against the disconnect watcher and the tracked
  ending: client left → cancel the handshake, close any opened upstream, send nothing,
  outcome `client_disconnect`; deadline → `deny` 504 HTML (outcome `timeout`);
  delete/reset → `deny` the ending.
- Upstream accepts → disarm; `websocket.accept` with the upstream `subprotocol` and
  header `x-runpod-worker-id` (**assumed**: the probe recorded no 101 headers).
  `InvalidStatus` (caught before `InvalidHandshake`) → `deny` with the worker's status,
  body and headers (`exc.response.headers.raw_items()`, minus hop-by-hop) plus
  `x-runpod-worker-id`, outcome `completed` (**probed** for 403; redirects and other
  statuses **assumed**). Connection failure or another `InvalidHandshake` → `deny` 502
  HTML, outcome `bad_gateway` (**assumed** for WebSockets).
- Pumps, the first to end cancels the other. Client→upstream relays text and bytes; a
  client `websocket.disconnect` closes upstream with its code (1005/1006 → 1000).
  Upstream→client loops on `recv()` and catches `ConnectionClosed`: `exc.rcvd` None →
  `websocket.close` 1011; `rcvd.code` 1005 → 1000; otherwise its code and reason
  (**probed** for 4001). A failed ASGI send counts as a client disconnect. After 101 no
  deadline applies (**probed**: 90 s idle survived; no emulator idle limit, **local**).
- Lifecycle: endpoint delete and `reset` close the client with 1001 and close upstream.
  Process shutdown leaves open sessions to uvicorn, which closes them with its own code
  (1012); documented, not tested. Every exit cancels and joins children, closes upstream
  (close timeout 1 s), disarms, untracks; ingress releases the lease.
- The session holds its lease until it ends, so it counts toward `maxConcurrency`
  (**assumed**).

- [ ] **Step 1: Write the failing tests** in `tests/lb/test_websocket.py` (clients with
  `websockets.sync.client.connect(url, additional_headers=AUTH, proxy=None)`; URL =
  `lb.url(path)` with `http`→`ws`):
  - `test_ws_echo_text_and_binary`; `test_ws_subprotocol_carried` (offered →
    `conformance.v1`; none → `None`).
  - `test_ws_refused_is_403`; `test_ws_refusal_relays_status_body_headers` (`/deny-teapot`
    → `InvalidStatus` 418, body `no`, both `x-a` values, `x-runpod-worker-id`);
    `test_ws_redirect_not_followed` (`/redirect` → 302 to the client; the second
    listener saw 0 connections).
  - `test_ws_server_close_code_reaches_client` (4001); `test_ws_server_normal_close`
    (1000); `test_ws_upstream_empty_close_is_1000`; `test_ws_upstream_abort_is_1011`;
    `test_ws_client_close_code_reaches_upstream` (client closes 4002 → upstream sees
    4002).
  - `test_ws_session_holds_worker_slot` (`lb_ws`): open a session; a plain HTTP request
    to the endpoint stays pending (`pendingLb` 1); close the session → the HTTP request
    is served; `in_flight` returns to 0; log entry status 101, outcome `completed`.
  - `test_ws_no_deadline_after_accept` (`lb_ws`): open a session, advance the clock
    400 000 ms, echo still works.
  - `test_ws_handshake_deadline_is_504` (`lb_ws`, `/gate` held): once the handshake is in
    flight, advance 330 000 ms → `InvalidStatus` 504 `text/html`; release the gate.
  - `test_ws_rejections_before_upgrade` (parametrized): no auth → 401; unknown endpoint →
    404; QB endpoint → 400; paused → 409; each with no upstream connection, and the 401
    case leaves a queued one-shot behavior unconsumed.
  - `test_ws_denial_without_extension_is_403`: call `deny` directly with a scope lacking
    the extension and a recording `send` → one `websocket.close` 1008, returns
    `(403, 0)`.
  - `test_ws_scripted_behavior_refuses_upgrade`: queued scripted `{"status": 418}` → 418.
  - `test_ws_dead_data_port_is_502`.
  - `test_ws_client_leaves_while_waiting` (`lb_ws`, worker removed): open with a 1 s
    open timeout on a thread; once `pendingLb` is 1, let it time out; `pendingLb` back to
    0; re-register a ready worker → its `in_flight` stays 0.
  - `test_ws_client_leaves_during_handshake` (`/gate` held): drop the client socket
    while the upstream handshake waits; release the gate → upstream connection closed,
    `in_flight` 0, log outcome `client_disconnect`.
  - `test_ws_session_ends_on_endpoint_delete` and `…_on_reset`: client closed with 1001,
    upstream `closed` set, `in_flight` 0 (bounded waits on the events).
  - `test_ws_strict_affinity` (`lb_two_workers` with the WebSocket upstreams): `strict
    worker-2` → 101 with `x-runpod-worker-id: worker-2`, served by upstream 2.
  - `test_ws_query_values_not_logged` (`caplog` on `uvicorn.error`): an accepted and a
    denied upgrade with `?token=SYNTHETIC-SECRET` → the string appears in no record;
    the path does.
- [ ] **Step 2: Run** `uv run pytest tests/lb -q`; the new tests fail.
- [ ] **Step 3: Implement** per Interfaces and rules; `uv lock` after moving the
  dependency.
- [ ] **Step 4: Run** `uv run pytest tests/lb -q` and `uv run prek run --all-files`; all
  pass.
- [ ] **Step 5: Commit** `feat: relay WebSockets on load-balanced endpoints`.

### Task 3: replay the WebSocket and affinity fixtures

**Files:**
- Modify: `conformance/lb_handler/app.py`, `conformance/lb_handler/__main__.py`,
  `conformance/targets.py`, `conformance/lb_scenarios.py`, `conformance/lb_replay.py`,
  `conformance/compare.py`, `tests/conformance/fake_lb.py`,
  `tests/conformance/test_fixtures.py`, `tests/conformance/test_lb_replay.py`,
  `tests/conformance/test_lb_handler.py`, `tests/conformance/test_compare_lb.py`

**Interfaces:**
- Worker marker: `create_app(..., marker: str | None = None)` uses the given marker or a
  fresh `secrets.token_hex(4)` per call (the module-level `WORKER_MARKER` goes: two
  in-process workers shared it, so replay discovery saw one worker); `build_servers`
  creates one marker per call and passes it to every app it builds.
- Hold barrier: `Target.lb_hold_started(endpoint_id: str, worker_id: str) -> None`, a
  no-op in `_LbTransports`, `QueueOnlyTarget` and the fake target. `_strict_to_busy_worker`
  and `_discover_workers` call it after `run.ctx.wait(HOLD_HEAD_START_S)` with the held
  worker's platform id; live behavior is unchanged. `LbReplayTarget` polls the control
  API's worker list until that worker's `inFlight` ≥ 1 (bounded at 2 s wall; raise on
  timeout).
- `LB_REPLAY_SINGLE_SLOT = frozenset({"lb_affinity", "lb_affinity_timeout"})` in
  `lb_replay.py`: their workers register with `"maxConcurrency": 1` (live CPU workers
  served one request at a time in the affinity probe, `strictEndedBeforeHold: false`;
  **inferred**); other scenarios keep unlimited.
- `LbReplayTarget.lb_websocket(...)` overrides the base: `idle_s` × scale (not floored),
  `max_s` through `_scaled_timeout`, and the returned `WsCapture`'s `elapsed_ms` and
  `received` times through `_unscaled_ms`.
- `replay_timings() -> LbTimings` (extracted from `replay_lb`) scales every field.
- `compare_lb(expected, actual, *, numeric_facts: frozenset[str] = frozenset())` also
  compares the listed `observation:fact` numbers exactly. `test_fixtures.py` passes
  `LB_NUMERIC_FACTS = {"lb_affinity": {"affinity:workersSeen",
  "affinity:workersDiscovered"}}`.
- Ordinal exemption `LB_WORKER_ORDINAL_EXEMPT` (`scenario:step` refs): `_lb_comparable`
  replaces an integer `body.worker` with `"<ordinal>"` on both sides, so a missing or
  non-integer ordinal still differs. Members: `lb_affinity:whoami`, `whoami 2` …
  `whoami 6`, `lb_affinity:soft to unknown`. Reason (in the comment): which ready worker
  unpinned traffic reaches is **assumed** (fewest in flight, then registration order);
  live sent it to the worker the scenario discovered second, which ordinals assigned at
  first sight cannot reproduce under any registration order. `test_exemptions_are_live`
  and `test_supported_features_have_fixture_steps` (no cited step may be exempt) cover
  it; `LB_PLAN_8` and its references go.

- [ ] **Step 1: Write the failing tests**:
  - `test_lb_handler.py`: `test_apps_have_distinct_markers` (two `create_app()` calls →
    different `/whoami` workers) and `test_build_servers_share_one_marker`.
  - `test_lb_replay.py`: `test_ws_capture_times_are_unscaled` (monkeypatch the base
    `lb_websocket` to record its arguments and return a fixed `WsCapture`: `idle_s` 90 →
    0.9, `max_s` 120 → 2.0, times divided by the scale);
    `test_replay_timings_scale_every_field` (all four `LbTimings` fields);
    `test_hold_barrier_waits_for_in_flight` (a stub control client reporting `inFlight` 0
    then 1).
  - `test_compare_lb.py`: a listed numeric fact that differs is reported; an unlisted one
    is not.
  - `test_fixtures.py`: `test_lb_replay_covers_every_fixture`, the ordinal-presence
    comparison (a step missing `worker` still differs), and
    `test_lb_fixtures_match_emulator` over all LB fixtures.
- [ ] **Step 2: Run** `uv run pytest tests/conformance -q -k "lb"`; the new cases fail.
- [ ] **Step 3: Implement.** Remaining differences are emulator bugs: fix them in the
  owning module, not by exemption.
- [ ] **Step 4: Run** `uv run pytest tests/conformance -q`; all pass, and the three new
  replays add under 15 s together. Then
  `for i in $(seq 20); do uv run pytest tests/conformance/test_fixtures.py -q -k "lb_affinity or lb_websocket" || break; done`
  passes all 20 times.
- [ ] **Step 5: Commit** `test: replay the WebSocket and affinity fixtures`.

### Task 4: registry rows and emulator docs

**Files:**
- Modify: `src/serverless_emulator/registry.py`, `README.md`, `docs/design.md`,
  `docs/design-load-balanced.md`, `conformance/README.md`

**Interfaces:**
- `lb.websocket`: supported, not blocking, `assumed=True`, fixture steps
  `lb_websocket:ws echo`, `ws subprotocol`, `ws refused`, `ws server close 4001`,
  `ws client close`, `ws idle 90 s`.
- `lb.affinity`: supported, `assumed=True`, fixture steps `lb_affinity:soft to worker 1`,
  `strict to worker 2`, `strict to unknown`, `strict to busy worker`,
  `strict-resume to worker 2`, `lb_affinity_timeout:strict to busy worker`.

- [ ] **Step 1: Change the two rows; run** `uv run pytest
  tests/conformance/test_fixtures.py::test_supported_features_have_fixture_steps`; passes.
- [ ] **Step 2: Regenerate the README matrix** (`render_matrix`); its test passes.
- [ ] **Step 3: Write the docs.**
  - `README.md`: the introduction (lines 9–10) and the LB opening (244–246) mention
    WebSockets; qualify the waiting, size and log passages (277–303) for WebSockets and
    strict affinity (unpinned requests wait indefinitely, strict ones 300 s on the
    emulator clock, the WebSocket handshake under the processing deadline); a WebSocket
    subsection (URL = `requestUrls.base` with `http`→`ws` plus the path; `Authorization`
    required, so browser clients cannot connect; messages, subprotocol and close codes
    relayed; 16 MiB messages; no idle limit; a session holds a worker slot; shutdown
    closes with 1012); an affinity subsection (header forms, 404, 400, `pendingLb`
    counts strict waiters, `strict-resume` partial); remove the "refused … ignored"
    lines (363–364); add every **assumed** rule from Tasks 1–2 to the assumed list.
  - `docs/design-load-balanced.md`: status line (Plans 7 and 8 shipped); drop
    "(Plan 8)" from "Relay" and "Worker affinity"; build order (132–135), registry
    (351–359) and Testcontainers (416–427) passages in the past tense; the routing rows
    (466–471) note that replay ordinals for unpinned steps are not compared; a gap row
    "Which ready worker unpinned traffic reaches" citing `LB_WORKER_ORDINAL_EXEMPT`; the
    WebSocket rules chosen in Task 2 under "Design".
  - `docs/design.md`: the LB endpoints section lists WebSockets and affinity.
  - `conformance/README.md`: every fixture scenario replays (361–367); the
    ordinal-presence exemption, `LB_NUMERIC_FACTS`, the replay hold barrier and the
    single-slot affinity replays.
- [ ] **Step 4: Run** `uv run prek run --all-files` and `uv run pytest`; both pass.
- [ ] **Step 5: Commit** `docs: document load-balanced WebSockets and worker affinity`.

### Task 5: Testcontainers LB helpers

**Files:**
- Modify: `clients/python/src/testcontainers_runpod_serverless/container.py`,
  `.../control.py`, `clients/python/README.md`, `clients/python/tests/test_container.py`

**Interfaces** (design "Testcontainers (Python)"; the control token is already generated
by default). Routes under `/_emulator/v1/endpoints/{id}/lb/`:
- `RunpodServerlessEmulator.lb_url(endpoint_id: str) -> str` =
  `f"{management_url}/_lb/v1/{endpoint_id}"`.
- `EmulatorControl` (`_call` gains an optional `timeout: float | None`):
  - `register_lb_worker(endpoint_id, url, worker_id: str | None = None, health_url: str |
    None = None, max_concurrency: int | None = None) -> str` (`PUT workers/{id}`;
    generates `f"worker-{uuid4().hex[:8]}"` when `worker_id` is None; returns the id).
  - `remove_lb_worker(endpoint_id, worker_id) -> None` (`DELETE workers/{id}`),
    `check_lb_worker(endpoint_id, worker_id, timeout: float = 10.0) -> dict` (`POST
    workers/{id}/check`, the worker body), `lb_workers(endpoint_id) -> list[dict]`
    (`GET workers`, unwraps `"workers"`).
  - `wait_lb_worker_ready(endpoint_id, worker_id, timeout: float = 30.0) -> dict`: until
    a monotonic deadline, calls `check_lb_worker` with the remaining budget as its
    request timeout and pauses `min(0.2, remaining)` between checks; returns the body
    once `health == "ready"`; else `TimeoutError` naming the last health.
  - `set_lb_default_behavior`, `clear_lb_default_behavior`, `queue_lb_behaviors`,
    `lb_requests(endpoint_id) -> list[dict]` (unwraps `"requests"`), `pending_lb() ->
    int` (`GET /clock`'s `pendingLb`). `lb_workers` and `pending_lb` expose existing
    routes.

- [ ] **Step 1: Write the failing tests** in `test_container.py` (Docker-gated):
  `test_lb_url_reaches_scripted_behavior` (create an LB endpoint, queue `{"status": 200,
  "body": {"ok": True}}`, GET `lb_url(id) + "/x"` → `{"ok": true}`; `lb_requests` has one
  entry with that path), `test_lb_worker_round_trip` (register at an unreachable URL →
  `check_lb_worker` health `unhealthy`; listed by `lb_workers`; removed),
  `test_wait_lb_worker_ready_times_out` (timeout 0.5 → `TimeoutError` within 2 s wall).
- [ ] **Step 2: Run** `docker build -t serverless-emulator:dev .` then
  `SERVERLESS_EMULATOR_IMAGE=serverless-emulator:dev uv run pytest clients/python/tests -q`;
  the new tests fail. Without Docker, report that they skipped and proved nothing.
- [ ] **Step 3: Implement.** README: an LB section (`lb_url`; registering a worker by
  Docker network alias or `host.docker.internal`; the control token; URL construction and
  shared-origin limits; WebSocket URL; that the LB routes need an image built from this
  repository until a release includes them, with the `image=`/`SERVERLESS_EMULATOR_IMAGE`
  override).
- [ ] **Step 4: Run** the Step 2 command; all pass.
- [ ] **Step 5: Commit** `feat: add load-balanced helpers to the Testcontainers module`.

### Task 6: LB example

**Files:**
- Create: `examples/sample_app/lb_worker/app.py` (Starlette: `/ping` 200, `/hello` JSON,
  `/sse?n=` events, `/ws` echo), `examples/sample_app/lb_worker/Dockerfile`
  (`python:3.12-slim`; uv copied from its official image at a pinned tag; `uv pip install
  --system` starlette and `uvicorn[standard]` at the versions in `uv.lock`; `CMD uvicorn
  app:app --host 0.0.0.0 --port 8000`), `examples/sample_app/test_lb_sample.py`
- Modify: `examples/sample_app/README.md`

**Interfaces:** only the public client (`RunpodServerlessEmulator`, `lb_url`,
`control.*`), httpx and `websockets.sync.client`. A session fixture starts the emulator
(manual clock) and the worker container built with `testcontainers.core.image.DockerImage`
from `lb_worker/`, both on one `testcontainers.core.network.Network`, the worker with
alias `lb-worker`, registered as `http://lb-worker:8000`.

- [ ] **Step 1: Write the tests** (same skip guards as `test_sample_app.py`):
  `test_lb_request_reaches_worker` (create an LB endpoint over REST, register,
  `wait_lb_worker_ready`, GET `requestUrls.base + "/hello"` → 200 and
  `x-runpod-worker-id`), `test_lb_no_worker_waits_on_manual_clock` (an endpoint with no
  worker: a request on a thread with a 3 s client timeout; `pending_lb()` becomes 1;
  `advance(600_000)` does not answer it; the client times out; `pending_lb()` returns
  to 0), `test_lb_sse_passes_through` (`/sse?n=3` → `text/event-stream`, three `data:`
  events; incremental delivery is covered by the loopback tests),
  `test_lb_websocket_echo` (base URL with `ws` scheme + `/ws`, `Authorization` header,
  echo round trip).
- [ ] **Step 2: Run** `SERVERLESS_EMULATOR_IMAGE=serverless-emulator:dev uv run pytest
  examples -q` (image built from this branch); all pass. If Docker is unavailable, report
  that the run was skipped.
- [ ] **Step 3: README**: how to run the LB example (including `uv run prek install
  --hook-type pre-commit --hook-type pre-push` for a fresh clone) and what each test
  shows.
- [ ] **Step 4: Run** `uv run prek run --all-files`; passes.
- [ ] **Step 5: Commit** `docs: add a load-balanced example with a worker container`.

## Out of scope

Host-name routing, a virtual worker lifecycle (full `strict-resume`), scripted streamed
responses and WebSocket messages, launching worker images from the emulator, a 1001
drain on process shutdown, and live probes of the assumed rules above (design "Later").

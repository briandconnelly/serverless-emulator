# Runpod Serverless emulator: load-balanced endpoints

Date: 2026-12-08. Status: Plans 7 and 8 shipped (management, HTTP ingress and relay, the request log, the
WebSocket relay, worker affinity, the Testcontainers helpers and the LB example). Extends `docs/design.md`; where the two disagree about load-balanced (LB)
endpoints, this document wins until its content is folded into `design.md` (Plan 7 and
Plan 8 do that for what each ships).

## Intent

The emulator should cover every way developers use Runpod Serverless. Today it covers
queue-based (QB) endpoints and rejects `type: LOAD_BALANCER` with a 501. LB endpoints are
the other half of Serverless: the client calls worker-defined HTTP paths directly (REST
APIs, OpenAI-compatible servers, SSE, WebSockets) and the platform routes each request to
a ready worker. A developer's test suite should be able to create an LB endpoint, send it
real traffic that reaches their own HTTP server, and exercise the platform's failure modes
(no workers, cold start, timeouts, payload limits) without a Runpod account.

## Goals

1. Management: create, get, list, update and delete LB endpoints with the same fidelity as
   QB endpoints, including LB-specific rules and `requestUrls`.
2. Traffic: HTTP requests sent under an LB endpoint's `base` reach a developer-started
   HTTP server with path, query, headers and body preserved, and the response comes back
   with status, headers and bytes preserved, including streamed responses (SSE) and
   WebSockets.
3. Failure modes: no workers available, cold start, processing timeout, payload limit and
   bad gateway arise through the same code paths a real request takes, under the manual
   clock; tests can also script fixed worker responses.
4. Inspection: tests can see which requests their code sent and how each was answered.
5. Evidence: every LB behavior the emulator promises is backed by a live conformance
   observation (design goal 5), or is marked **assumed** and listed in the README.

## Non-goals

- Launching the developer's worker image. As for QB, developers start their own worker;
  the emulator forwards to it. (The container-backed worker stays in design.md "Later".)
- Modeling autoscaling: `workers.min`, `idleTimeout`, `initTimeout`, scale-down and
  scale-up timing. Registered workers are always "running"; only their health matters.
  `strict-resume` affinity is therefore partial (see "Worker affinity").
- Host-name routing (`<id>.something:port`), TLS, and browser WebSocket clients that cannot
  send an `Authorization` header (unless the probe finds another auth form).
- `CONNECT` and protocol upgrades other than WebSocket.
- The other Serverless management resources the spec lists (`/workers`, `/releases`,
  `/builds`, `/metrics/*`, worker logs), `/status-sync`, webhooks, `lowPriority`. They are
  a separate track toward full Serverless coverage.

## Anti-goals

The design's anti-goals apply unchanged. In particular:

- No silent divergence: an LB behavior the probe has not settled is **assumed** and listed;
  the emulator never invents a worker response the test did not ask for.
- No production calls: the emulator never connects to a Runpod production host, and LB
  URLs it hands out point at the emulator.
- No new secret retention: the request log keeps metadata, not bodies or query values.

## Constraints and facts (public sources, 2026-12-08)

Spec (pinned `openapi.json`, digest per `spec-pin.json`):

- `EndpointType.LOAD_BALANCER`: "send requests directly to worker-defined HTTP paths.
  Configure via `env`: `PORT` (server port, default 80), `PORT_HEALTH` (health-check port,
  default 80), and `HEALTH_CHECK_PATH` (... default `/ping`)."
- `LoadBalancingRequestUrls` `{base, health}`, both required, no other keys. Examples:
  `https://4m7x2k9q.api.runpod.ai` and `https://4m7x2k9q.api.runpod.ai/ping`. `health`
  is "Configurable by setting the `HEALTH_CHECK_PATH` environment variable".
- `CreateEndpointRequest` requires `RequestCountScaling` when `type` is `LOAD_BALANCER`
  (schema `if`/`then`, so a 422 from schema validation). `QueueDelayScaling` is
  "queue-based endpoints only". `UpdateEndpointRequest` has no `type` (immutable; sending
  it is a 422) and accepts either scaling variant, so the LB/`QUEUE_DELAY` combination is
  reachable only by PATCH. `RequestCountScaling.requestCount` is an autoscaling signal,
  not a per-worker concurrency cap.
- `EndpointWorkers.idleTimeout`'s REQUEST_COUNT exclusion applies only to QB endpoints.
- `updateEndpoint`: env changes roll out as workers cycle.

Docs (`serverless/load-balancing/overview`, `build-a-worker`, `vllm-worker`,
`worker-affinity`). These are the docs' claims; the live probe's answers, including where
they contradict the claims below, are in "Probed rules: load-balanced endpoints":

- Clients call `https://ENDPOINT_ID.api.runpod.ai/<path>` and
  `wss://ENDPOINT_ID.api.runpod.ai/<path>` with `Authorization: Bearer <key>` (every
  example; no prose rule). A worker can also check its own credential, e.g. a query
  parameter (build-a-worker, advanced endpoint definitions).
- Health: the platform polls `HEALTH_CHECK_PATH` on `PORT_HEALTH`; 200 healthy, 204
  initializing, other unhealthy (removed from routing). `PORT` and `PORT_HEALTH` default to
  80 independently.
- Limits: 2 min request timeout when no worker is available; 5.5 min processing timeout
  per request; 30 MB request and response payload.
- No worker ready: body `{"error":"no workers available"}`; status code not documented.
  Misconfigured ports: workers stay up 8 min "returning 502 errors". "Drops requests when
  overloaded"; no queuing; no built-in retry.
- Wrong endpoint type: `{"error":"not allowed for QB API"}` (troubleshooting; direction and
  status not stated).
- Worker affinity: request header `X-Runpod-Worker-Id`: empty (normal), `<id>` (soft:
  prefer, never fail), `strict <id>` (only that worker; waits up to ~5 min at capacity;
  400 on timeout, reason `worker_timeout` or "timed out waiting for worker" — the page
  gives both; 404 `affinity_worker_gone` if not in the active set), `strict-resume <id>`
  (as strict, and resumes a scaled-down worker). "The load balancer always sets
  `X-Runpod-Worker-Id` on the response." Error body shape not documented.
- SSE (vLLM example) and WebSockets (build-a-worker) are shown; whether the platform
  buffers either is not stated.

## Approaches considered

1. **Probe first, then full coverage — chosen by Brian.** A live probe settles the
   undocumented behavior, then two implementation plans build management, the HTTP proxy,
   failure modes, streaming, WebSockets and affinity. Slowest, but keeps design goal 5.
2. Build from the docs now, probe later. Faster, but ships behavior marked assumed that
   later probes may contradict: the silent-divergence anti-goal.
3. Proxy only (LB kind plus forwarding, no failure modes). Smallest, but tests cannot
   exercise no-workers or timeouts, which is what developers need an emulator for.

Codex (via amicus) and the author drafted plans independently; both recommended
approach 1, a path-prefix base URL, and external plus scripted workers. Codex then
reviewed this document; its findings are folded in.

## Design

### Build order

1. **Plan 6, probe.** Written in full now. A dedicated LB conformance handler image, LB
   scenarios, harness support for LB targets, offline tests of all of it, then one opt-in
   live run, fixture promotion and a "Probed rules: load-balanced endpoints" section here.
   Before the run, a checklist maps every behavior this document promises to a probe step,
   a local contract (emulator-only, like the control API) or a documented gap. No emulator
   behavior changes.
2. **Plan 7, management and HTTP.** Written after Plan 6's fixtures exist (as Plan 4
   followed Plan 3). The LB endpoint kind, management rules, kind isolation, worker
   registration and health, the HTTP proxy (buffered uploads, streamed responses incl.
   SSE), scripted responses, the request log, no-worker/timeout/payload/bad-gateway paths
   on the clock, registry rows, replay, and the `design.md`/README updates for what it
   ships. WebSocket and affinity rows stayed visibly unsupported.
3. **Plan 8, WebSockets, affinity, client.** The WebSocket relay, worker affinity,
   replay of their fixtures, their registry rows and docs, the Testcontainers additions
   and an LB example shipped.

Each plan's rules cite fixtures (**probed**) or are marked **assumed**/**inferred**, as in
plans 2–5.

### Seams

| Seam | LB implementation |
|---|---|
| Endpoint kind (`kinds.py`) | `LoadBalancerKind`: `requestUrls` `{base, health}` from the resolved endpoint record (the seam now takes the record, not just the id); serves no job operations |
| Surface module | new `lb` package: ingress routes, relay, dispatcher |
| Worker | a registered HTTP worker (external) or a scripted response; not the job `Worker` |
| Behavior selection | per-endpoint FIFO of one-shot LB behaviors plus an optional default |
| Clock | platform deadlines (no-worker wait, processing timeout, affinity wait, scripted delays) on the scheduler's timer heap; socket I/O and real-mode health polls on wall time |
| Feature registry | new surface `lb` (`Feature.surface`, `Scenario.surface`, the fixture gate) |

LB traffic is not modeled as jobs.

### Addressing

- Ingress lives on the API port at `/_lb/v1/{endpointId}/{path...}`, every method except
  `CONNECT`, plus WebSocket upgrades on the same pattern. The upstream request target is
  taken from the ASGI scope's raw path and query string with the prefix removed, so
  escaped characters and repeated query keys reach the worker unchanged.
  `/_lb/v1/{endpointId}` and `/_lb/v1/{endpointId}/` both reach the worker's `/`.
- `requestUrls.base` = `<base>/_lb/v1/<id>`, where `<base>` comes from
  `EMULATOR_PUBLIC_URL` or the Host header (`kinds.base_url_for`), as for QB.
  `requestUrls.health` = `base` + the endpoint's effective `HEALTH_CHECK_PATH` (resolved
  env, else `/ping`; a value not starting with `/` is prefixed with one), recomputed on
  every response. What a client gets when it calls that URL (answered by the platform or
  passed to the worker) is a probe question; the emulator answers as the probe shows.
- Clients use `base` as their base URL (an OpenAI client's `base_url = base + "/v1"`, an
  `httpx.Client(base_url=base)`, a WebSocket URL with the scheme swapped). The emulator
  does not rewrite response bodies, headers or redirects. Documented limits of a shared
  origin: root-relative links and redirects leave the prefix, cookies with `Path=/` are
  shared by all endpoints, and URL resolvers that replace the base path break. One smoke
  test follows a returned `requestUrls.base` with the documented construction.

### Ingress auth, precedence and kind isolation

- LB ingress takes Bearer or a bare key (**probed**; `EMULATOR_API_KEY` honored, 401
  problem+json). The
  check is written against the connection scope so HTTP and WebSocket routes share it.
- Order of checks on an LB request: auth → method (`PATCH`, `OPTIONS`, `HEAD` → 403) →
  unknown endpoint → wrong kind → paused (`workers.max` 0) → behavior selection.
  Rejections earlier in the order consume no one-shot behavior and reach no worker.
- An LB endpoint id on a QB route (`/v2/{id}/run`, `/status-sync`, OpenAI routes) and a
  QB endpoint id on `/_lb/v1/` answer what the probe shows for each direction, under
  either strict setting, with no state change. SDK worker routes (`/_worker/v1/`) and QB
  control setters on an LB endpoint follow a local contract (the platform never exposes
  them): worker polls answer `204` as for an unknown endpoint, control setters 409 (both
  **assumed**). Today's 501 for a kind lacking an operation remains only for capabilities
  the emulator still lacks.

### Management

- `LoadBalancerKind` in `KINDS`; `management.endpoints.type.LOAD_BALANCER` flips to
  supported, non-blocking.
- New prose rule `lb-scaling-request-count` (PATCH): the resulting LB endpoint scales on
  `REQUEST_COUNT`, else 400 (detail from the probe). Create needs no rule: the schema's
  `if`/`then` already rejects it (422).
- Defaults and projections (whether an LB endpoint shows `idleTimeout`, any `env` the
  platform adds, the `timeout` default and what it means for LB requests) come from the
  probe's CRUD observations. The current forced `timeout` 0 is a QB observation and is not
  assumed for LB.
- A PATCH of `env` changes `requestUrls.health` at once. Worker health checks stay at
  `/ping`: the default `healthUrl` (`url` + `/ping`) is unaffected.

### Workers

**Registration (control API).** Registration is the only way the emulator learns where to
connect; a public LB request can never choose an upstream.

```
PUT    /_emulator/v1/endpoints/{id}/lb/workers/{workerId}
       {"url": "http://alias:8000", "healthUrl": null, "maxConcurrency": null}
DELETE /_emulator/v1/endpoints/{id}/lb/workers/{workerId}
POST   /_emulator/v1/endpoints/{id}/lb/workers/{workerId}/check
GET    /_emulator/v1/endpoints/{id}/lb/workers
       -> [{workerId, url, healthUrl, health, inFlight, maxConcurrency}]
```

- Trust: LB registration and checks require `EMULATOR_CONTROL_TOKEN` to be set (and sent);
  without one they answer 403 naming the variable. Other control routes are unchanged. The
  Testcontainers module generates a token by default.
- `url` must be an `http` or `https` origin (scheme, host, optional port; no userinfo,
  path, query or fragment), reachable from the emulator: a Docker network alias,
  `host.docker.internal:<port>`, or `127.0.0.1:<port>` for a local process. `healthUrl`
  (same rules, plus a path) defaults to `url` + `/ping`, which the platform polls whatever
  `HEALTH_CHECK_PATH` says (**probed**); set it when `PORT_HEALTH` differs from `PORT`.
  Hosts under `runpod.ai`, `runpod.io` and `runpod.net` are rejected (422). The endpoint's
  `PORT`/`PORT_HEALTH` values are not used for addressing, since port mapping makes them
  meaningless outside the worker.
- `workerId` is the developer's choice; it is what `X-Runpod-Worker-Id` reports.
  Re-registering an id replaces it with a new generation; requests in flight finish on
  the old one, and results of the old generation's health checks are discarded.
- `maxConcurrency` (emulator-only, default unlimited, **assumed**): requests a worker
  serves at once; a worker at its limit counts as busy. Needed to test strict affinity and
  busy workers deterministically.
- Upstream connections never follow redirects and ignore proxy environment variables. The
  request relay's one client refuses every `Set-Cookie`. Health probes use httpx's
  defaults otherwise, including its cookie jar: the poller keeps one client for the
  emulator, and each `POST .../check` makes a new one.

**Health.**

- Real clock: each worker's `healthUrl` is polled on wall time (every 1 s, **assumed**;
  at most one check in flight per worker generation; a check times out after 5 s).
- Manual clock: no background polling. Health changes only by a check, run at
  registration and by `POST .../check`; the check publishes the new state and wakes
  dispatch before the control call returns, so tests are deterministic.
- Before a worker was first ready: 200 → ready; 204 → initializing; anything else →
  unhealthy. Once it has been ready: any HTTP answer keeps it ready; a connection error →
  unhealthy. Only ready workers receive traffic.

**Eligibility and selection.**

- At most `workers.max` workers are active: the ready workers, in registration order,
  up to `workers.max`. Lowering `workers.max` lets in-flight requests finish; new requests
  go only to active workers. `workers.max` 0 pauses the endpoint (response per probe).
- Selection: the active, non-busy worker with the fewest in-flight requests; ties by
  registration order (**assumed**).
- With no active non-busy worker, the request waits on the emulator clock for one, up to
  until the client disconnects (no 2 min answer: the probe saw none within 200 s). This is
  the cold-start path and also what an endpoint with no registered worker does.

**Scripted responses.** Control API, mirroring QB:

```
PUT    /_emulator/v1/endpoints/{id}/lb/default-behavior
DELETE /_emulator/v1/endpoints/{id}/lb/default-behavior
POST   /_emulator/v1/endpoints/{id}/lb/behaviors          (append one-shot behaviors)
```

```json
{"worker": "scripted", "delayMs": 0, "status": 200,
 "headers": {"content-type": "application/json"}, "body": {"ok": true}, "workerId": "scripted"}
```

- `status` is a final status, 200–599 (a 1xx cannot be the only response); a `204`,
  `205` or `304` sends no body, whatever `body` says.
- `body` is JSON (sent as JSON) or a string (sent as is); `workerId` is what the response's
  `X-Runpod-Worker-Id` reports. `{"worker": "external"}` routes to registered workers.
  Validation is the QB behaviors' (422 for unknown fields or conflicts).
- Selection per request, after the checks above: the next one-shot behavior (consumed at
  selection); else the default behavior; else external. There is no implicit echo or
  canned success: an endpoint with no worker and no behavior behaves as live with no
  worker.
- A scripted `delayMs` past the processing timeout ends in the timeout response, through
  the same deadline path as a slow worker. Streamed scripted responses are not offered:
  streaming tests use a real worker.
- A WebSocket upgrade selects a behavior like any request: a scripted behavior answers the
  upgrade with its HTTP response, which refuses it.
- Ordering is guaranteed only for requests sent sequentially (as for QB).

### Relay

- **Requests.** The body is read and buffered before any worker is contacted (no size
  limit: the probe saw none at 31 MiB). Then forwarded with the raw target, header pairs
  in order (repeated headers kept), hop-by-hop and `Connection`-named headers removed,
  `Authorization` removed (**probed**), `Host` regenerated, and `x-forwarded-for`,
  `x-forwarded-host` and `x-forwarded-proto` added (the probed platform also adds CDN
  headers, not emulated).
- **Responses.** Status and header pairs relayed as received (repeated `Set-Cookie` kept,
  hop-by-hop removed); body bytes streamed as the worker writes them, never decoded or
  re-encoded, so SSE arrives event by event and compressed bodies stay intact. `HEAD` and
  no-body statuses relayed without a body; no response size limit. `X-Runpod-Worker-Id` is set on every response that reached a worker or script.
- **Errors.** Connection refused or reset before response headers → the probed bad
  gateway response (the "misconfigured ports" 502). Processing timeout before headers →
  the probed timeout response; after headers, no deadline applies (**probed**). Client disconnect cancels the upstream request.
- **WebSockets.** Auth, kind, pause and selection happen before the upgrade, and a
  rejection is answered as the HTTP request would be (a scripted behavior answers with
  its HTTP response, which refuses the upgrade). The emulator opens the upstream
  connection first, carries the subprotocol the worker selects, then accepts the client.
  The processing deadline covers the handshake (a `504` if no answer in 330 s) and ends
  at the `101` (**probed**: a 90 s idle session survived); the emulator sets no idle
  limit (**local**). Rules chosen:
  - Messages (text and binary) are relayed with a bounded queue (16) and a 16 MiB
    per-message limit, uvicorn's default.
  - A worker's refusal reaches the client with its status, headers and body (**probed**
    for `403`); other statuses, redirects included, are relayed the same way and never
    followed (**assumed**). An unreachable worker or a failed handshake gets the `502`
    HTML page (**assumed**).
  - Close codes pass both ways. A client close with no code (1005 or 1006) goes upstream
    as 1000; an upstream close with no code reaches the client as 1000, and a lost
    upstream connection as 1011 (all three **assumed**). Whichever side ends first
    closes the other.
  - A session holds a worker slot (`maxConcurrency`) until it closes (**assumed**).
  - Deleting or resetting the endpoint closes both sides with 1001. Pausing does not end
    open sessions, and process shutdown leaves them to uvicorn, which closes them with
    1012; the relay ignores the platform's shutdown once the session is open.
  - `x-forwarded-proto` on the upstream request is `http` or `https`; no keepalive pings
    go upstream; the `101` carries `X-Runpod-Worker-Id` (all **assumed**). The worker's
    other `101` headers (`Set-Cookie`, for example) are not relayed: the client's `101`
    has only the subprotocol and `X-Runpod-Worker-Id` (**assumed**).
  - The request log records a `GET`, status `101` once accepted, and `null` when the
    client left before anything was sent. The `websockets` package is a runtime
    dependency; its `websockets.client` logger at DEBUG would show upstream request
    lines with query values, so the emulator never enables it.

### Lifecycle and the clock

- LB deadlines (no-worker wait, processing timeout, strict-affinity wait, scripted delays)
  are timers on the scheduler's heap, so `clock/advance` and the real-clock driver settle
  QB and LB together. Timer callbacks resolve futures on the owning event loop; network
  work is cancelled and closed outside the scheduler lock.
- Same-instant precedence: a worker becoming available or a response completing beats a
  deadline at the same instant (as QB's completion beats timeout).
- Every in-flight LB request is a record with a generation; each transition (dispatched,
  headers sent, done, failed) happens once, and in-flight counts are released exactly
  once. Defined endings: client disconnect (cancel upstream, release), worker removal or
  replacement (in-flight requests finish; waiting ones re-select, except strict waiters
  for a removed worker, which end with the 404 `affinity_worker_gone`), endpoint pause
  (waiting requests get the paused response), endpoint deletion, `reset` and shutdown
  (waiting and in-flight requests end, including those still uploading their body,
  sockets closed, health checks cancelled).
- The control API's clock response gains `pendingLb`, the number of LB requests waiting
  for a worker or a scripted delay, plus relayed requests whose processing deadline is
  armed and have no response headers yet, beside `pendingRunsync`, so a test can wait for its
  request to arrive before advancing.

### Worker affinity

`X-Runpod-Worker-Id` per the docs and probe: soft prefers the named worker and falls back;
strict routes only to it, waiting (emulator clock) up to the probed deadline while it is
busy, initializing, unhealthy or not active, then the probed 400; a name not registered
→ the probed 404. `strict-resume` behaves like strict (registered workers never scale
down; **partial**, documented). Error bodies from the probe. The wait is 300 s on the
emulator clock (`LbTimings.affinity_timeout_ms`); strict waiters count in `pendingLb`.
Assumed rules: only the first `X-Runpod-Worker-Id` header counts; `strict` and
`strict-resume` are case-insensitive, and a bare `strict` is a soft id; a strict waiter
whose worker is removed ends with the 404, and one whose worker re-registers keeps its
original deadline; scripted behaviors ignore the header; the 404 and 400 detail texts
are the emulator's own wording. Pause ends strict waiters with the paused response.

### Inspection

`GET /_emulator/v1/endpoints/{id}/lb/requests` lists recent requests, metadata only:
time, method, path (raw, without query), query parameter names, request header names,
`Authorization` scheme (never its value), body length, behavior kind, serving worker id,
status, response body length, outcome (`completed`, `no_workers`, `timeout`,
`bad_gateway`, `payload_limit`, `rejected`, `client_disconnect`) and timings. At most 1000
entries per endpoint (oldest dropped). No bodies, query values, header values or WebSocket
messages. Cleared by `reset` and endpoint deletion. The emulator's own access log does not
print query strings for LB routes.

### Registry

New surface `lb`. Rows, each supported only with fixture steps (or `assumed=True` where
partly evidenced): `management.endpoints.type.LOAD_BALANCER`,
`management.rule.lb-scaling-request-count`, `lb.http` (methods, paths, query, headers,
status passthrough), `lb.auth`, `lb.kind-mismatch`, `lb.health-url`, `lb.stream` (SSE),
`lb.no-workers`, `lb.cold-start`, `lb.processing-timeout`, `lb.payload`,
`lb.bad-gateway`, `lb.websocket` and `lb.affinity` (the last two supported and
**assumed**: the probe settled the refusal, close code and idle rules and the routing
and expiry answers, not the rest). Control routes have no rows
(Plan 5's reasoning). The fixture gate, the generated matrix and the old 501 tests change
with the surface.

### Conformance

- **Handler image** `conformance/lb_handler/` (FastAPI + uvicorn; public GHCR image under a
  new tag, `linux/amd64`, anonymous pull checked before a run): `/ping` (204 for
  `INIT_SECONDS` after start, then 200; a switch to make it fail), an optional separate
  health listener on `PORT_HEALTH`, `/echo` (method, raw path, query names, header names,
  synthetic header equality checks, body length and SHA-256), `/status/{code}`,
  `/sleep?s=`, `/sse?n=&interval=` (streaming vs buffering is read from per-line
  arrival times), `/big?mb=`, `/slow-body?s=` (headers and a first line, then the rest
  later), `/upload`, `/cookies`, `/gzip`, `/ws` (echo, text and binary, subprotocol
  selection, refusal, server close, idle), `/whoami` (a random per-process marker the
  harness turns into a worker ordinal). For local replay it also runs on the test
  runner's own architecture.
- **Harness.** The `Target` gains LB HTTP and WebSocket methods. Real: the exact
  `https://{id}.api.runpod.ai` / `wss://` host for a run-owned id, checked against the
  endpoint's `requestUrls.base` where present before the key is attached, redirects off.
  Emulator: `/_lb/v1/{id}` on a real loopback emulator, with a control URL to register the
  locally running handler. A separate LB image option and per-trial client time budgets.
- **Fixtures** export closed, synthetic observations only: status, content type, named
  header presence and synthetic-value equality, `Authorization` presence and scheme,
  byte counts and body-hash matches, worker ordinal equality, relative event milestones
  (first event before release), close codes. Origins and the LB prefix normalize to
  `<lb>` on both sides. Raw captures stay in memory; leakage tests cover auth, real ids,
  dynamic header names and exception text before promotion.
- **Scenarios** (CPU endpoints, `workers.max` 1–2; warm or deliberately cold start stated
  per trial):
  - `lb_crud`: create (incl. QUEUE_DELAY → 422), `requestUrls` with default and custom
    `HEALTH_CHECK_PATH`, defaults, PATCH scaling to `QUEUE_DELAY`, PATCH `type`, PATCH env.
  - `lb_requests`: methods incl. HEAD, escaped paths, repeated query and header fields,
    repeated `Set-Cookie`, compressed response, status passthrough, header forwarding
    (`Authorization`, added headers), auth forms, no auth, `X-Runpod-Worker-Id`.
  - `lb_health_url`: calling `requestUrls.health` with a separate health listener.
  - `lb_kind_mismatch`: QB routes on an LB endpoint; the LB host of a run-owned QB
    endpoint (transport failure recorded apart from HTTP rejection).
  - `lb_cold_start`: `workers.min` 0 with `INIT_SECONDS` (204 → 200), and a ready worker
    regressing to non-200.
  - `lb_paused`: `workers.max` 0.
  - `lb_bad_gateway`: healthy health port, dead data port.
  - `lb_stream`: SSE first-event milestone; a long body after headers.
  - `lb_payload`: just under and over 30 MB, known-length and chunked uploads (did the
    worker see bytes?), large responses (bytes received, termination).
  - `lb_websocket`: echo, subprotocol, refusal, both close directions, idle session.
  - `lb_affinity`: soft, strict to a busy worker (released), unknown id.
  - `lb_affinity_timeout` (slow): strict to a busy worker, expired.
  - Slow, behind `--include-slow`: `lb_no_workers` (health never 200: the 2 min wait),
    `lb_processing_timeout` (a short explicit endpoint `timeout` vs default, and a 6 min
    `/sleep` with a client budget above it).
- **Replay** runs against a real loopback emulator with the handler registered as an
  external worker, so streaming, disconnects and WebSockets go through real sockets. No-
  worker and processing-timeout replay use real dispatch (no ready worker; a blocked
  upstream) on a scaled real clock, not scripted stand-ins. Timings are compared as
  milestones and bounded tolerances, not values.
- Live runs need Brian's go-ahead, create and delete only their own resources, and clean up
  as the existing harness does.

### Testcontainers (Python)

- Container: `lb_url(endpoint_id)` (from the mapped API port), a generated control token
  by default.
- `.control`: `register_lb_worker(endpoint_id, url, worker_id=None, health_url=None,
  max_concurrency=None) -> worker_id`, `remove_lb_worker`, `check_lb_worker`,
  `wait_lb_worker_ready(endpoint_id, worker_id, timeout)`, `set_lb_default_behavior`,
  `clear_lb_default_behavior`, `queue_lb_behaviors`, `lb_requests(endpoint_id)`.
- The example suite gained an LB test: a sibling worker container on a shared Docker
  network (registered by alias), a no-worker case under the manual clock, an SSE case and
  a WebSocket case. The client README documents the URL construction, shared-origin
  limits and the token.
- `deploy_endpoint` (Plan 9, see `design.md` "Testcontainers module (Python)") starts a
  load-balanced fleet from the endpoint's image and registers each worker by its network
  alias, at `http://<worker id>:<PORT>`, with a health URL of `/ping` on `PORT_HEALTH`
  when that port differs from `PORT`. Under the manual
  clock there is no background health polling, so with `wait=False` a request sent during
  the cold start waits until `Deployment.wait_ready()`, whose checks make the worker
  ready. The LB example now deploys its worker this way.

## Probed rules: load-balanced endpoints

Live run against Runpod, 2026-12-08, CPU endpoints, handler image
`ghcr.io/briandconnelly/conformance-lb-handler:v1`; fixtures `fixtures/lb_*.json`.
Verdicts: **probed** (a fixture step shows it), **inferred** (follows from probed steps),
**contradicts** (the probe disagrees with the public docs; the probe wins),
**inconclusive** (the run could not settle it), **local** (emulator-only contract),
**gap** (unprobed, documented in the README).

| Behavior | Verdict | Rule | Evidence (`scenario: step`) |
|---|---|---|---|
| LB create with `QUEUE_DELAY` | probed | 422 problem+json | `lb_crud: create with QUEUE_DELAY` |
| `requestUrls` | probed | `{base, health}`; `base` is the endpoint host; `health` = `base` + `HEALTH_CHECK_PATH` (default `/ping`), and follows a PATCH of `env` at once | `lb_crud: create endpoint`, `create endpoint custom health path`, `patch env health path` |
| LB defaults | probed | `idleTimeout` shown; `timeout` 0; no `env` keys added; with no `ports` sent, `ports` has one entry per distinct `PORT`/`PORT_HEALTH` (values masked: the emulator's `<port>/http` is **assumed**) | `lb_crud: observation lb defaults`, `create endpoint`; `lb_bad_gateway: create endpoint` |
| PATCH `scaling` to `QUEUE_DELAY` | probed | 400 problem+json (rule `lb-scaling-request-count`) | `lb_crud: patch scaling to QUEUE_DELAY` |
| PATCH `type` | probed | 422 problem+json | `lb_crud: patch type` |
| Ingress auth | probed | `Bearer <key>` and a bare key both accepted; none → 401 problem+json, no worker reached | `lb_requests: echo bearer`, `echo bare key`, `echo no auth` |
| Methods | probed | `GET`, `POST`, `PUT`, `DELETE` reach the worker; `PATCH`, `OPTIONS`, `HEAD` → 403 problem+json from the platform, no worker reached | `lb_requests: echo *` |
| Path, query, headers, body | probed | raw path (escapes kept), repeated query keys, repeated request headers and body bytes reach the worker unchanged | `lb_requests: echo escaped path`, `echo repeated query and headers`, `echo post body` |
| `Authorization` forwarded | probed | no: the worker never sees it | `lb_requests: observation forwarding` |
| Headers added | probed | `cdn-loop`, `cf-connecting-ip`, `cf-ipcountry`, `cf-ray`, `cf-visitor`, `x-forwarded-for`, `x-forwarded-host`, `x-forwarded-proto` | `lb_requests: echo bearer` |
| Status passthrough | probed | 418, 204, 500 relayed as the worker sent them | `lb_requests: status 418`, `status 204`, `status 500` |
| Response headers | probed | repeated `Set-Cookie` kept (2 of 2); a worker's gzip body arrives intact | `lb_requests: cookies`, `gzip` |
| `X-Runpod-Worker-Id` on responses | contradicts | on every response a worker produced, absent on the platform's own (401, 403, 502, 504); the docs say it is always set | `lb_requests: observation response headers`, `echo no auth`, `echo patch`; `lb_bad_gateway`; `lb_processing_timeout: sleep 400 default timeout` |
| Response compression | probed | the platform may compress an uncompressed worker response (`content-encoding` on `/echo`); not emulated | `lb_requests: echo bearer` |
| Health path | contradicts | the platform polls `/ping` whatever `HEALTH_CHECK_PATH` says: a worker serving health only at `/healthz` never became ready in 600 s, with or without a separate health port | `lb_health_url: observation health same port custom path`, `health split port custom path` |
| Health port | inferred | `PORT_HEALTH` is polled: with the data port dead and `/ping` only on `PORT_HEALTH`, requests got 502 (worker ready) rather than the no-worker hang | `lb_bad_gateway: echo with dead data port`, `lb_no_workers` |
| What `requestUrls.health` answers | probed | the worker (its `/ping` body, 200) | `lb_health_url: get health url split port default path` |
| QB routes on an LB endpoint | probed | `/run`, `/runsync`, `/openai/v1/models` → 400 problem+json; `/health` → 200 with the QB health shape | `lb_kind_mismatch: run on lb endpoint`, `runsync on lb endpoint`, `openai models on lb endpoint`, `health on lb endpoint` |
| LB host of a QB endpoint | probed | 400 problem+json | `lb_kind_mismatch: lb host of queue endpoint` |
| Paused (`workers.max` 0) | probed | 409 problem+json, `code` `ENDPOINT_PAUSED` | `lb_paused: echo on paused endpoint` |
| Cold start | probed | the first request is held through the worker's start and `INIT_SECONDS` (204) phase, then served (200 after about 32 s) | `lb_cold_start: first request` |
| Ready worker regressing to non-200 | contradicts | still served for 60 s after `/ping` turned 503 (the docs say it leaves routing) | `lb_cold_start: after ping failure` |
| Bad gateway | probed | 502 `text/html`, no `X-Runpod-Worker-Id`, on each of 3 requests | `lb_bad_gateway: echo with dead data port` 1–3 |
| SSE | probed | streamed: events arrive at the worker's 2 s spacing | `lb_stream: sse` |
| Body after headers | probed | streamed: headers at about 1 s, the rest when the worker sends it | `lb_stream: slow body` |
| Payload limit | contradicts | 31 MiB (32.5 MB) uploads, known-length and chunked, and 31 MiB downloads pass intact; the documented 30 MB limit was not enforced at that size; the real limit is a gap | `lb_payload: *` |
| WebSockets | probed | text and binary echo; the worker's subprotocol is carried; a refused handshake → 403; server close code (4001) reaches the client; a 90 s idle session survives | `lb_websocket: *` |
| Routing without affinity | probed | sequential requests all went to one of two ready workers; replay does not compare which (next gap row) | `lb_affinity: whoami` 1–6 |
| Soft affinity | probed | `<id>` routes to that worker; an unknown id falls back to a ready worker (which one is not compared in replay) | `lb_affinity: soft to worker 1`, `soft to unknown` |
| Strict affinity | probed | `strict <id>` and `strict-resume <id>` route to that worker; an unknown id → 404 problem+json | `lb_affinity: strict to worker 2`, `strict-resume to worker 2`, `strict to unknown` |
| Strict to a busy worker | probed | waits until the worker is free (about 18 s for a 20 s hold), then served | `lb_affinity: observation strict to busy worker` |
| Strict affinity expiry | probed | 400 problem+json after about 301 s | `lb_affinity_timeout: strict to busy worker` |
| No worker ever ready | contradicts | no response within 200 s (the client gave up); the docs' 2 min answer did not come; what happens later is a gap | `lb_no_workers: request with no ready worker` |
| Processing timeout | probed | 504 `text/html` after about 330 s (5.5 min) with no response headers, regardless of a 30 s endpoint `timeout` (a 60 s request got 200) | `lb_processing_timeout: sleep 60 with endpoint timeout 30 s`, `sleep 400 default timeout` |
| Timeout after headers | probed | none: a body still arriving at 404 s completed | `lb_processing_timeout: slow body 400` |
| Registration, health polling, selection, `maxConcurrency`, request log, `pendingLb` | local | as designed above | — |
| `requestUrls` host vs. path prefix | gap | live gives each LB endpoint its own host; the emulator's `base` is `<origin>/_lb/v1/<id>` ("Addressing"). The fixture replay reads the exact normalized prefix `<base>/_lb/v1/<id>` as `<base>` (`EMULATOR_LB_BASE` in `conformance/compare.py`), and the boolean observation `lb defaults: baseIsEndpointHost` is exempt (`LB_OBSERVATION_EXEMPT` in `tests/conformance/test_fixtures.py`); host-name routing is under "Later" | `lb_crud: create endpoint` |
| Which ready worker unpinned traffic reaches | gap | live sent unpinned requests to the worker the scenario discovered second; the emulator picks the fewest in flight, then registration order (**assumed**). Replay compares that the ordinal is present and an integer, not its value (`LB_WORKER_ORDINAL_EXEMPT` in `tests/conformance/test_fixtures.py`: `whoami`, `whoami 2`–`6`, `soft to unknown`) | `lb_affinity: whoami` 1–6, `soft to unknown` |
| Concurrency of the affinity probe's workers | inferred | the live strict request did not end before the hold (`strictEndedBeforeHold: false`), so the probe's workers are taken to serve one request at a time; replay registers the `lb_affinity` and `lb_affinity_timeout` workers with `maxConcurrency` 1 (`LB_REPLAY_SINGLE_SLOT` in `conformance/lb_replay.py`) | `lb_affinity: observation strict to busy worker`, `lb_affinity_timeout: strict to busy worker` |
| Autoscaling lifecycle, `strict-resume` resuming a scaled-down worker, overload drop, the real payload limit, the no-worker deadline | gap | README | — |

Design changes these verdicts make (Plan 7 builds to them):

- Health checks poll `/ping` on the worker's health URL; `HEALTH_CHECK_PATH` changes only
  `requestUrls.health`. A registered worker's default `healthUrl` is `url` + `/ping`.
- A worker answering non-200 after it was ready stays routable (no removal deadline is
  emulated); only a failed connection or a check before it was first ready keeps it out.
- Ingress: Bearer or bare key; `PATCH`, `OPTIONS` and `HEAD` are rejected with 403 before
  behavior selection; `Authorization` is stripped before forwarding.
- No 30 MB payload limit at the probed size: the emulator enforces none until the real
  limit is probed (`lb.payload` is supported: 31 MiB probed).
- No worker: the request waits until a worker is ready or the client disconnects; no
  2 min answer is emulated (`lb.no-workers` supported and **assumed**).
- Processing timeout: 504 at 5.5 min before headers only; endpoint `timeout` is ignored
  for LB requests.

## Left to the builder

- Module layout inside `lb/`, dispatcher data structures.
- Wording of emulator-authored problem bodies.
- The handler image's exact routes beyond those listed.
- Exact request-log field names; the WebSocket queue and message size limits (16 messages, 16 MiB).

## Later

- Host-name routing (`<id>.<suffix>:port`) for clients that need an origin per endpoint.
- A virtual worker lifecycle (`workers.min`, `idleTimeout`, `initTimeout`, scale-down,
  full `strict-resume`), if tests ask to observe autoscaling.
- Opt-in, bounded request body capture in the request log, if tests need it.
- Scripted streamed responses, if real-worker streaming tests prove too heavy.
- Launching the worker image from the emulator (shared with QB's container-backed worker).

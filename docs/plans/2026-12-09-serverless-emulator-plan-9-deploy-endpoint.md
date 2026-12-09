# Serverless emulator, Plan 9: deploy an endpoint with a worker fleet

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development
> (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps
> use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A test deploys an endpoint from a worker image with one call and then talks only
to the endpoint, as on Runpod. The Testcontainers module starts `workers.max` real worker
containers behind it, wires them to the emulator, and can leave them cold so the test sees
the cold start.

**Architecture:** Everything except one emulator route lives in the Python Testcontainers
client. `RunpodServerlessEmulator` joins a Docker network it owns (or the caller's) under a
fixed alias. `deploy_endpoint(body, ...)` creates the endpoint through the management API,
then starts one `DockerContainer` per `workers.max` from the body's `image`, on that
network:

- **Queue-based:** the emulator's default behavior becomes `{"worker": "external"}` and
  each container gets the SDK worker environment that `worker_env()` already builds.
- **Load-balanced:** each container is registered through the existing LB control routes
  by its network alias.

Readiness:

- **Queue-based:** every fleet worker appears in a new control route listing the workers
  that have polled the endpoint.
- **Load-balanced:** every worker's health check reports `ready`.

`wait=False` returns before readiness, so requests sent then go through a real cold start.

**Tech Stack:** Python 3.12, testcontainers 4.15 (`DockerContainer`, `Network`,
`DockerImage`), docker-py (`DeviceRequest`), httpx, pytest; the emulator side is the
existing FastAPI control router and `Scheduler`.

**Spec:** `docs/design.md` ("Testcontainers module (Python)", "Worker routes" and the
external-worker behavior) and `docs/design-load-balanced.md` ("Health", "Eligibility and
selection", "Worker affinity", "Testcontainers (Python)"). Scope was agreed in
conversation on 2026-12-09:

- The fleet size is `workers.max`, with the spec default of 3.
- All workers start warm.
- The fleet is fixed at deploy time.
- `wait=False` exposes the real cold start.

No design doc covers `deploy_endpoint` yet; Task 6 adds it, and rulings made before then
are provisional.

## Global Constraints

- Public-information rule (`AGENTS.md`): public docs, the pinned spec, public repos and
  conformance observations only.
- `uv` for everything, including Dockerfiles (pin `uv` by image tag as
  `examples/sample_app/lb_worker/Dockerfile` does); no new runtime dependency for either
  package (`docker` comes with `testcontainers`).
- `uv run prek run --all-files` and `uv run pytest` green at every commit; conventional
  commits; stage explicit paths.
- No lint/type suppressions without a reason in a comment.
- Docker-backed tests skip unless `SERVERLESS_EMULATOR_IMAGE` is set and Docker is
  reachable, exactly as `clients/python/tests/test_container.py` does. CI runs them
  (`uv run pytest clients/python/tests examples` with `SERVERLESS_EMULATOR_IMAGE`).
- Do not change `DEFAULT_IMAGE` or either package version: the new control route ships
  with the next emulator release, and the README already tells users to build the image.
- Values set by the platform win over a caller's `env`: `RUNPOD_POD_ID`,
  `RUNPOD_ENDPOINT_ID`, the queue worker variables `worker_env()` returns, `PORT`,
  `PORT_HEALTH`.

## Review Focus

1. **A fleet that fails to start leaves nothing behind.** If any container fails to start,
   registration fails, or `wait=True` times out, then every container already started is
   stopped and the endpoint deleted before the error propagates. A `TimeoutError` names
   the workers that weren't ready and includes the end of their logs.
2. **Load-balanced, manual clock, `wait=False`.** The manual clock does no background
   health polling, so a request sent before readiness waits until the test calls
   `deployment.wait_ready()`. That call must make the held request complete. Covered by a
   test.
3. **Caller `env` cannot impersonate the platform.** A caller's `RUNPOD_POD_ID` or `PORT`
   is overridden. Unit-tested.
4. **`workers.max` 0.** No containers start, `wait_ready()` returns at once, and the
   endpoint is paused as the emulator already does.
5. **Two deployments of the same image, or two emulators on one Docker host.** Aliases
   and worker ids include the endpoint id, so they never collide. A second emulator gets
   its own network.

---

### Task 1: The queue worker roster

The emulator records which workers have polled a queue-based endpoint, so a client can tell
when its workers are up.

**Files:**
- Modify: `src/serverless_emulator/jobs/scheduler.py` (`take`, `_clear`, `_drop_endpoint`,
  a new `workers` reader)
- Modify: `src/serverless_emulator/control/routes.py`
- Modify: `clients/python/src/testcontainers_runpod_serverless/control.py`
- Test: `tests/control/test_control.py`, `tests/worker/` (the existing worker-route test
  module), `clients/python/tests/test_control.py`

**Interfaces:**
- Produces: `Scheduler.workers(endpoint_id: str) -> list[dict]`, each
  `{"workerId": str, "firstPollAt": int}` (emulator clock ms), ordered by first poll.
- Produces: `GET /_emulator/v1/endpoints/{id}/workers` → 200 `{"workers": [...]}` as above.
  The control token applies as on every control route. Errors:
  - 404 for an unknown endpoint;
  - 409 `not allowed for QB API` for a load-balanced endpoint (use
    `_require_queue_endpoint`).
- Produces: `EmulatorControl.workers(endpoint_id: str) -> list[dict]`.

- [ ] **Step 1: Write the failing tests**
  - `test_workers_lists_take_pollers_in_first_poll_order`:
    - two workers poll `job-take` (one also polls `job-take-batch`, one also
      `job-stop`), the clock advanced between them;
    - the route returns both, in first-poll order, with the clock values at their first
      take;
    - a `job-stop` poll alone does not add a worker.
  - `test_workers_empty_before_any_poll`: `{"workers": []}`.
  - `test_workers_cleared_by_reset_and_endpoint_delete`: after `POST /reset` the route's
    list is empty. After deleting the endpoint, the route answers 404 and
    `scheduler.workers(id) == []` (the deleted endpoint's roster is dropped, not kept).
  - `test_workers_unknown_endpoint_404` and `test_workers_lb_endpoint_409` (body `detail`
    as other 409s on that router).
  - Client, `test_workers_round_trip` (against the in-process control app, as the other
    `test_control.py` tests): `control.workers(id)` returns the route's list.
- [ ] **Step 2: Run them; they fail** (`uv run pytest tests/control tests/worker
  clients/python/tests/test_control.py -k workers`).
- [ ] **Step 3: Implement**
  - The scheduler keeps `_seen_workers: dict[str, dict[str, int]]` (endpoint → worker →
    first take ms). It is filled in `take()` under the lock, using the time `take()`
    already reads, and only for a worker not yet seen.
  - `_clear()` resets it; `_drop_endpoint()` pops the endpoint.
  - The route returns `scheduler.workers(id)`. The client method is a `GET` returning
    `["workers"]`.
- [ ] **Step 4: Run them; they pass. Run the whole suite.**
- [ ] **Step 5: Commit**: `feat: list the workers that have polled a queue-based endpoint`.

### Task 2: The emulator joins a network it can share

Worker containers reach the emulator by a fixed name on a shared Docker network.

**Files:**
- Modify: `clients/python/src/testcontainers_runpod_serverless/container.py`
- Test: `clients/python/tests/test_container.py`

**Interfaces:**
- Produces: `EMULATOR_ALIAS = "serverless-emulator"` (module constant, exported).
- Produces, on `RunpodServerlessEmulator`:
  - `network -> Network` (after `start()`);
  - `internal_api_origin -> str`: `f"http://{alias}:{API_PORT}"`, the API origin as seen
    from a container on `network`.
- Behavior:
  - Without `with_network(...)`: `start()` creates a `Network`, attaches the emulator to it
    with alias `EMULATOR_ALIAS`, and `stop()` removes it after the container stops.
  - With the caller's network: it is used and never removed. If the caller set no
    aliases, `EMULATOR_ALIAS` is added. `internal_api_origin` uses the first alias.

- [ ] **Step 1: Write the failing tests** (Docker-gated):
  - `test_owns_a_network_by_default`: after `start()` the container is on `network` with
    alias `serverless-emulator`. After `stop()` the network no longer exists (look it up
    with `docker.from_env().networks.get(id)` → `NotFound`).
  - `test_uses_callers_network_and_keeps_it`: with `with_network(net)` (no aliases), the
    alias is `serverless-emulator`. With `with_network_aliases("emu")`,
    `internal_api_origin == "http://emu:8000"`. After `stop()`, `net` still exists.
  - `test_internal_api_origin_reachable_from_a_sibling`: a `curlimages/curl` or
    `python:3.12-slim` container on `network` fetches
    `f"{internal_api_origin}/v2/serverless"` with the API key and gets 200. Use an image
    the suite already pulls if one fits.
- [ ] **Step 2: Run; they fail.**
- [ ] **Step 3: Implement.** Use `DockerContainer._network` and `_network_aliases` as
  testcontainers 4.15 defines them (`with_network`, `with_network_aliases`). Track whether
  the network is owned.
- [ ] **Step 4: Run; they pass.**
- [ ] **Step 5: Commit**: `feat: put the emulator container on a network workers can share`.

### Task 3: Example workers that can show a cold start

Images the integration tests and examples deploy, so the suite needs no external image.

**Files:**
- Create: `examples/sample_app/qb_worker/Dockerfile`, `examples/sample_app/qb_worker/handler.py`
- Modify: `examples/sample_app/lb_worker/app.py`, `examples/sample_app/lb_worker/Dockerfile`
- Test: the image behavior is exercised by Task 5; here, a unit test of the LB app's
  `/ping` timing with Starlette's `TestClient` (`examples/sample_app/test_lb_worker_app.py`,
  no Docker).

**Interfaces:**
- **Queue worker** (`runpod==2.4.1`, installed with `uv pip install --system`):
  - The handler returns `{"input": job["input"], "worker": os.environ["RUNPOD_POD_ID"]}`.
  - When `input["sleep_s"]` is a number, it first sleeps that long.
  - At start it sleeps `INIT_SECONDS` (default 0) before `runpod.serverless.start(...)`.
- **Load-balanced worker:**
  - Listens on `$PORT` (default `80`). The Dockerfile `CMD` reads it through `sh -c`.
  - `/ping` returns 204 until `INIT_SECONDS` (default 0) have passed since import, then 200.
  - New `GET /sleep?s=<float>` sleeps, then returns `{"worker": $RUNPOD_POD_ID}`.
  - Existing routes are unchanged.

- [ ] **Step 1: Write the failing test** `test_ping_initializing_then_ready`: with
  `INIT_SECONDS` set (monkeypatched env, then module import), `/ping` returns 204 before
  the time and 200 after it. Patch the module's clock function rather than sleeping.
- [ ] **Step 2: Run; it fails.**
- [ ] **Step 3: Implement both workers.** Keep each Dockerfile in the `lb_worker` style.
  Use `ENV PYTHONUNBUFFERED=1` so logs reach `docker logs` for Task 4's timeout message.
- [ ] **Step 4: Run; it passes. Build both images locally once**
  (`docker build examples/sample_app/qb_worker`, `.../lb_worker`); both build.
- [ ] **Step 5: Commit**: `feat: example workers with a configurable cold start`.

### Task 4: `deploy_endpoint` and `Deployment`

**Files:**
- Create: `clients/python/src/testcontainers_runpod_serverless/deploy.py`
- Modify: `clients/python/src/testcontainers_runpod_serverless/container.py`,
  `clients/python/src/testcontainers_runpod_serverless/__init__.py`
- Test: `clients/python/tests/test_deploy_unit.py` (no Docker)

**Interfaces:**
- Consumes:
  - Task 1's `EmulatorControl.workers`;
  - Task 2's `network` and `internal_api_origin`;
  - the existing `worker_env()`, `register_lb_worker`, `check_lb_worker`,
    `wait_lb_worker_ready`, `set_default_behavior`.
- Produces: `RunpodServerlessEmulator.deploy_endpoint(body, *, env=None, volumes=(),
  gpu=False, port=80, health_port=None, wait=True, ready_timeout=300.0) -> Deployment`:
  - `body: Mapping[str, Any]` is a management create body, sent unchanged to
    `POST /v2/serverless`. It must contain an `image` string (`ValueError` otherwise;
    template-only bodies are out of scope).
  - `env: Mapping[str, str] | None` is added to every worker, under the platform's values.
  - `volumes: Sequence[tuple[str, str, str]]` is `(host path or volume, container path,
    mode)` per worker.
  - `gpu: bool` requests every GPU; see `gpu_kwargs`.
  - `port` and `health_port` apply to load-balanced workers (`health_port` defaults to
    `port`).
  - `ready_timeout: float` is in seconds.
- Produces: `Deployment`, exported:
  - Read-only attributes:
    - `id: str`
    - `type: Literal["QUEUE", "LOAD_BALANCER"]`
    - `endpoint: dict` (the create response)
    - `url: str` (load-balanced: `emulator.lb_url(id)`; queue-based:
      `f"{emulator.jobs_url}/{id}"`)
    - `worker_ids: list[str]`
  - Methods:
    - `wait_ready(timeout: float | None = None) -> None` (defaults to `ready_timeout`);
    - `logs(worker_id: str) -> str`;
    - `delete() -> None` (idempotent);
    - context-manager support (`__exit__` calls `delete()`).
- Produces, module-level pure helpers in `deploy.py` (unit-tested):
  - `worker_ids(endpoint_id: str, count: int) -> list[str]`: `f"{endpoint_id}-w{i}"` for
    `i` in `range(count)`. The id is also the container's network alias.
  - `queue_worker_env(user_env, worker_id, endpoint_id, api_origin, api_key, gpu) -> dict[str, str]`:
    - `user_env`, then `worker_env(api_origin, endpoint_id, api_key)` with `RUNPOD_POD_ID`
      replaced by `worker_id`;
    - plus `RUNPOD_SKIP_GPU_CHECK=1` when `gpu` is false and the caller's env does not set
      it (the SDK's GPU check fails on CPU machines; see the root README).
  - `lb_worker_env(user_env, worker_id, endpoint_id, port, health_port) -> dict[str, str]`:
    `user_env`, then `RUNPOD_POD_ID`, `RUNPOD_ENDPOINT_ID`, `PORT`, `PORT_HEALTH`.
  - `gpu_kwargs(docker_info: Mapping[str, Any]) -> dict[str, Any]`:
    - with `"nvidia"` in `docker_info["Runtimes"]`:
      `{"device_requests": [DeviceRequest(count=-1, capabilities=[["gpu"]])]}`;
    - otherwise raises `RuntimeError("gpu=True needs Docker's nvidia runtime ...")`.
- Deploy sequence:
  1. Validate `body`, then create the endpoint and read the fleet size from the
     response's `workers["max"]` (the emulator applies the spec default of 3).
  2. Queue-based: set the default behavior to `{"worker": "external"}`.
  3. Start each container on `emulator.network`, with alias = worker id, the env above,
     `volumes` and `gpu_kwargs`.
  4. Load-balanced: register each as `f"http://{worker_id}:{port}"`, with
     `health_url=f"http://{worker_id}:{health_port}/ping"` only when `health_port != port`.
  5. If `wait`, call `wait_ready()`.
  6. Any failure in 1–5 stops started containers and deletes the endpoint, then re-raises.
- `wait_ready`:
  - **Queue-based:** poll `control.workers(id)` until it contains every worker id.
  - **Load-balanced:** call `wait_lb_worker_ready` per worker with the remaining budget.
    Its checks also make readiness happen under the manual clock.
  - On timeout, raise `TimeoutError` listing the workers that weren't ready and the last
    50 lines of each one's logs. The caller (deploy, step 6) cleans up.
- `delete()`: `DELETE /v2/serverless/{id}` (a 404 is fine), then stop every container.
- The emulator keeps its live deployments. `stop()` deletes them (best effort: an error
  is logged, not raised) before stopping itself, then removes an owned network.

- [ ] **Step 1: Write the failing unit tests** in `test_deploy_unit.py`:
  - `test_worker_ids_include_endpoint_id`: `worker_ids("abc", 3) == ["abc-w0", "abc-w1",
    "abc-w2"]`; `worker_ids("abc", 0) == []`.
  - `test_queue_env_platform_values_win`: a caller env with `RUNPOD_POD_ID="x"`,
    `RUNPOD_WEBHOOK_GET_JOB="y"` and `FOO="1"` gives `RUNPOD_POD_ID == worker_id`, the
    emulator's take URL (containing `/_worker/v1/<endpoint>/job-take/`), and `FOO == "1"`.
  - `test_queue_env_skips_gpu_check_without_gpu`: `RUNPOD_SKIP_GPU_CHECK == "1"` when
    `gpu=False`. It is absent when `gpu=True`, and the caller's value is kept when they
    set one.
  - `test_lb_env_platform_values_win`: a caller `PORT="1"` is overridden by `port`, and
    `PORT_HEALTH == str(health_port)`.
  - `test_gpu_kwargs_with_and_without_nvidia`: `{"Runtimes": {"nvidia": {}, "runc": {}}}`
    gives one `DeviceRequest` with `Count == -1` and `Capabilities == [["gpu"]]`;
    `{"Runtimes": {"runc": {}}}` raises `RuntimeError`.
  - `test_deploy_requires_image`: `deploy_endpoint({"name": "x", "templateId": "t"})` on an
    unstarted emulator object raises `ValueError` before any network call.
- [ ] **Step 2: Run; they fail.**
- [ ] **Step 3: Implement `deploy.py` and wire `deploy_endpoint`, the deployment
  registry and `stop()` in `container.py`; export `Deployment` and `EMULATOR_ALIAS`.**
- [ ] **Step 4: Run; they pass.** `uv run ty check` and `ruff` clean.
- [ ] **Step 5: Commit**: `feat: deploy an endpoint with a fleet of worker containers`.

### Task 5: Fleet integration tests

**Files:**
- Create: `clients/python/tests/test_deploy.py` (Docker-gated as `test_container.py`)

**Interfaces:**
- Consumes Tasks 1–4. Images are built once per session with `DockerImage(path=...)` from
  `examples/sample_app/qb_worker` and `.../lb_worker`, which are repo-relative to the test
  file. One emulator per module; a fresh deployment per test, deleted in teardown.
- Bodies are `test_container.py`'s `ENDPOINT_BODY` and `LB_ENDPOINT_BODY` with `image` set
  to the built tag and `workers` removed unless a test sets it, so the default of 3 is
  exercised.

- [ ] **Step 1: Write the tests**:
  - `test_queue_fleet_spreads_jobs`: deploy a queue-based endpoint with defaults, so 3
    workers come up warm. Submit 3 jobs over `/run` with `{"sleep_s": 2}` and poll
    `/status` until `COMPLETED`, bounded at 60 s. The set of output `worker` values equals
    `set(deployment.worker_ids)`, and `control.jobs(id)`'s `workerId`s match.
  - `test_lb_fleet_spreads_concurrent_requests`: deploy load-balanced with defaults. Send 3
    concurrent `GET /sleep?s=1` requests (threads) with the bearer key. The responses'
    `X-Runpod-Worker-Id` headers and body `worker` values each equal
    `set(deployment.worker_ids)`.
  - `test_lb_strict_affinity_reaches_named_worker`: `X-Runpod-Worker-Id: strict
    <worker_ids[2]>` on `/hello` is served by that worker (response header).
  - `test_queue_cold_start_with_wait_false`:
    - deploy with `env={"INIT_SECONDS": "5"}` and `wait=False`;
    - submit a job at once; `control.workers(id)` is still empty;
    - the job reaches `COMPLETED` (bounded at 90 s);
    - `deployment.wait_ready()` returns.
  - `test_lb_cold_start_held_until_ready_manual_clock`:
    - deploy with `workers={"max": 1}`, `env={"INIT_SECONDS": "3"}` and `wait=False` on
      the manual clock;
    - send `/hello` in a background thread and wait until `control.pending_lb() == 1`;
    - call `deployment.wait_ready()`;
    - the request returns 200 from `worker_ids[0]`.
  - `test_workers_max_zero_starts_nothing`: `workers={"max": 0}` gives
    `worker_ids == []`, `wait_ready()` returns at once, and no container carries the
    endpoint id in its name or alias.
  - `test_delete_stops_workers_and_endpoint`: after `delete()`:
    - `GET /v2/serverless/{id}` answers 404;
    - each worker container is gone (`docker.from_env().containers.get` raises
      `NotFound`, or it is not running);
    - a second `delete()` is a no-op.
  - `test_failed_deploy_cleans_up`:
    - deploy load-balanced from the **queue** worker image (it serves no HTTP) with
      `ready_timeout=5`; the call raises `TimeoutError`;
    - the message names each worker id;
    - no endpoint is left (the management list has none with the body's `name`), and no
      worker container is left.
  - `test_emulator_stop_removes_fleets_and_network`: on a dedicated emulator, deploy, then
    `stop()`. The worker containers and the owned network are gone.
- [ ] **Step 2: Run them** with a built emulator image (`docker build -t
  serverless-emulator:dev .`, `SERVERLESS_EMULATOR_IMAGE=serverless-emulator:dev uv run
  pytest clients/python/tests/test_deploy.py -v`). Fix anything that fails in Tasks 1–4
  code, keeping each test's assertion as written; if an assertion proves wrong, record the
  ruling in the report.
- [ ] **Step 3: Run the new tests 3 times in a row**; all pass each time.
- [ ] **Step 4: Commit**: `test: deploy queue and load-balanced fleets end to end`.

### Task 6: Docs and the example

**Files:**
- Modify: `clients/python/README.md`, `README.md`, `docs/design.md`,
  `docs/design-load-balanced.md`, `examples/sample_app/README.md`,
  `examples/sample_app/test_lb_sample.py`

- [ ] **Step 1: Migrate `test_lb_sample.py` to `deploy_endpoint`.**
  - Delete the hand-built network, alias and registration code.
  - Set `workers={"max": 1}` in its body, to keep the example small.
  - Every existing assertion still passes (`uv run pytest examples` with the image set).
- [ ] **Step 2: Client README.** Add a "Deploying an endpoint" section ahead of
  "Load-balanced endpoints" and "Running a worker", covering:
  - the call;
  - the fleet size (`workers.max`, default 3; set `{"max": 1}` for GPU images, since
    every worker loads its own model);
  - `wait=False` and the manual-clock rule from Review Focus 2;
  - `env` precedence, `volumes` (a model cache example), `gpu`;
  - `delete()` and cleanup on `stop()`;
  - what is not emulated: autoscaling, idle scale-down, fleet changes after a PATCH,
    template-only bodies.

  Keep the low-level sections as "Wiring workers yourself".
- [ ] **Step 3: Root README.** In "Running your own worker" and the load-balanced section,
  one sentence each pointing to `deploy_endpoint`.
- [ ] **Step 4: Design docs.**
  - `design.md` "Testcontainers module (Python)": add `deploy_endpoint`, `Deployment`,
    `network` and `internal_api_origin`.
  - `design.md` control API: add `GET /endpoints/{id}/workers`.
  - `design-load-balanced.md` "Testcontainers (Python)": the deploy path, and that the
    cold start under the manual clock completes on `wait_ready()`.
  - Example README: the new `qb_worker` image and the `INIT_SECONDS`, `PORT` and `/sleep`
    knobs.
- [ ] **Step 5: Run `uv run prek run --all-files` and the Docker suites.**
- [ ] **Step 6: Commit**: `docs: deploy endpoints from the Testcontainers module`.

## Out of scope

- Autoscaling: scale-up and scale-down timing, `workers.min`, idle timeout.
- Simulated cold starts in scripted mode, which belong to a later virtual-worker-lifecycle
  plan.
- Resizing the fleet when a PATCH changes `workers.max`. The emulator still limits
  routing to the new max.
- Endpoints defined only by `templateId`.
- `initializing` counts in queue-based `/health`.
- Building images inside `deploy_endpoint`: pass a tag, or build one with `DockerImage`.
- The emulator launching containers itself.
- Other languages, and running the emulator without Docker.

# Serverless emulator, Plan 9: deploy an endpoint with a worker fleet

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development
> (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps
> use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A test deploys an endpoint with one call and then talks only to the endpoint, as
on Runpod. The Testcontainers module starts `workers.max` real worker containers behind it
from the endpoint's own image, env and command, wires them to the emulator, and can leave
them cold so the test sees the cold start.

**Architecture:** Everything except one emulator route lives in the Python Testcontainers
client.

- `RunpodServerlessEmulator` joins a Docker network it owns (or the caller's) under a
  fixed alias.
- `deploy_endpoint(body, ...)` creates the endpoint through the management API, then
  reads the launch settings from the **created endpoint resource**: `image`, `env`,
  `entrypoint`, `cmd`, `workers.max` and `type`. The emulator fills these in from a
  template too, and applies the spec's defaults.
- It starts one `DockerContainer` per `workers.max` on that network, labelled with the
  endpoint and worker ids.

Wiring by endpoint type:

- **Queue-based:** the emulator's default behavior becomes `{"worker": "external"}`, and
  each container gets the SDK worker environment that `worker_env()` already builds.
- **Load-balanced:** each worker is registered through the existing LB control routes by
  its network alias, before its container starts.

Readiness:

- **Queue-based:** every fleet worker appears in a new control route listing the workers
  that have begun polling.
- **Load-balanced:** every worker's health check reports `ready`.

`wait=False` returns before readiness, so requests sent then go through a real cold start.

**Tech Stack:** Python 3.12, testcontainers 4.15 (`DockerContainer`, `Network`,
`DockerImage`), docker-py (`DeviceRequest`), runpod 2.4.1 (example worker), httpx,
pytest; the emulator side is the existing FastAPI control router and `Scheduler`.

**Spec:** `docs/design.md` ("Testcontainers module (Python)", worker routes, external
behavior) and `docs/design-load-balanced.md` ("Health", "Eligibility and selection",
"Worker affinity", "Testcontainers (Python)"). Scope was agreed in conversation on
2026-12-09:

- The fleet size is `workers.max`, with the spec default of 3.
- All workers start warm.
- The fleet is fixed at deploy time.
- `wait=False` exposes the real cold start.

No design doc covers `deploy_endpoint` yet; Task 6 adds it, and rulings made before then
are provisional. Revised after a Codex review of the first draft.

## Global Constraints

- Public-information rule (`AGENTS.md`): public docs, the pinned spec, public repos and
  conformance observations only.
- `uv` for everything, including Dockerfiles (pin `uv` by image tag as
  `examples/sample_app/lb_worker/Dockerfile` does); no new runtime dependency for either
  package (`docker` comes with `testcontainers`).
- `uv run prek run --all-files` green at every commit; conventional commits; stage
  explicit paths.
- Tests at every commit: `uv run pytest` (collects `tests/` only).
  - Any task touching `clients/python` or `examples` also runs
    `uv run pytest clients/python/tests examples`.
  - With Docker, that run sets `SERVERLESS_EMULATOR_IMAGE=serverless-emulator:dev` after
    `docker build -t serverless-emulator:dev .`. CI runs it the same way.
- No lint/type suppressions without a reason in a comment.
- Docker-backed tests skip unless `SERVERLESS_EMULATOR_IMAGE` is set and Docker is
  reachable, exactly as `clients/python/tests/test_container.py` does.
- Do not change `DEFAULT_IMAGE` or either package version: the new control route ships
  with the next emulator release. The docs say to build the image (Task 6).
- The fleet's launch settings come from the created endpoint resource, never from
  separate arguments. Platform values win over the endpoint's `env`:
  - `RUNPOD_POD_ID`, `RUNPOD_ENDPOINT_ID`;
  - the queue worker variables `worker_env()` returns;
  - `PORT` and `PORT_HEALTH` keep the endpoint's own values, defaulting to `80`, as the
    emulator's `ports` field already does.
- Cleanup contract, used by every task that creates Docker resources:
  - Track each resource **before** the call that might fail after creating it. For
    testcontainers 4.15, `DockerContainer.start()` assigns `_container` before Docker
    starts it.
  - Attempt every cleanup step independently, and accept a management 404 or Docker
    `NotFound`.
  - Never let a cleanup error replace the original exception: log it, and attach it as a
    note.

## Review Focus

1. **A fleet that fails to start leaves nothing behind.** On any failure in deploy:
   - containers created but not started are removed, as are those already started;
   - the endpoint is deleted (its name stays reserved, as for any delete);
   - a cleanup error never hides the original error;
   - a `TimeoutError` names the workers that weren't ready and includes the end of their
     logs.
2. **Load-balanced, manual clock, `wait=False`.** The manual clock does no background
   health polling, so a request sent before readiness is held until the test calls
   `deployment.wait_ready()`, whose checks make the worker ready. Covered by a test that
   first proves the worker is not ready and the request unfinished.
3. **An emulator image without the new route.** The default `0.2.0` image is an example.
   `deploy_endpoint` fails with an actionable message (build the image, or set
   `SERVERLESS_EMULATOR_IMAGE`) **before** starting any container, `wait=False` included.
4. **`workers.max` 0.** No containers start, `wait_ready()` returns at once, and the
   endpoint is paused as the emulator already does.
5. **Two deployments of the same image, or two emulators on one Docker host.** Aliases,
   worker ids and labels include the endpoint id, so they never collide. A second emulator
   gets its own network.

---

### Task 1: The queue worker roster

The emulator records which workers have begun polling a queue-based endpoint, so a client
can tell when its workers are up.

**Files:**
- Modify: `src/serverless_emulator/jobs/scheduler.py` (`take`, `_clear`, `_drop_endpoint`,
  a new `workers` reader)
- Modify: `src/serverless_emulator/control/routes.py`
- Modify: `clients/python/src/testcontainers_runpod_serverless/control.py`
- Test: `tests/control/test_control.py`, `clients/python/tests/test_control.py`

**Interfaces:**
- Produces: `Scheduler.workers(endpoint_id: str) -> list[dict]`, each
  `{"workerId": str, "firstPollAt": int}` (emulator clock ms), ordered by first poll.
- Produces: `GET /_emulator/v1/endpoints/{id}/workers` → 200 `{"workers": [...]}` as above.
  The control token applies as on every control route. Errors:
  - 404 for an unknown endpoint;
  - 409 `not allowed for QB API` for a load-balanced endpoint (use
    `_require_queue_endpoint`).
- Produces: `EmulatorControl.workers(endpoint_id: str) -> list[dict]`.
- The roster means a worker has begun polling, not that its handler is warm or that it is
  still alive. Task 6 documents this.

- [ ] **Step 1: Write the failing tests**
  - `test_workers_lists_take_pollers_in_first_poll_order`:
    - two workers poll `job-take` (one also polls `job-take-batch`, one also
      `job-stop`), the clock advanced between them;
    - the route returns both, in first-poll order, with the clock values at their first
      take;
    - a `job-stop` poll alone does not add a worker.
  - `test_workers_empty_before_any_poll`: `{"workers": []}`.
  - `test_workers_cleared_by_reset_and_endpoint_delete`: after `POST /reset` the route's
    list is empty. After deleting the endpoint:
    - the route answers 404;
    - a **late take poll** for that endpoint id (the worker routes still accept it) leaves
      `scheduler.workers(id) == []`.
  - `test_workers_unknown_endpoint_404` and `test_workers_lb_endpoint_409` (body `detail`
    as other 409s on that router). A take poll on an id never created leaves no roster
    entry either.
  - Client, `test_workers_round_trip` (against the in-process control app, as the other
    `clients/python/tests/test_control.py` tests): `control.workers(id)` returns the
    route's list.
- [ ] **Step 2: Run them; they fail** (`uv run pytest tests/control
  clients/python/tests/test_control.py -k workers`).
- [ ] **Step 3: Implement**
  - The scheduler keeps `_seen_workers: dict[str, dict[str, int]]` (endpoint → worker →
    first take ms).
  - `take()` fills it under the lock, using the time it already reads. It records only a
    worker not yet seen, and only when `self._store.endpoints.get(endpoint_id)` is a queue
    endpoint. That is the same lookup `_claim` uses; it keeps unknown and deleted
    endpoints out.
  - `_clear()` resets it; `_drop_endpoint()` pops the endpoint.
  - The route returns `scheduler.workers(id)`. The client method is a `GET` returning
    `["workers"]`.
- [ ] **Step 4: Run them; they pass. Run `uv run pytest`.**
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
  - If `start()` fails at any point (Docker start or the readiness wait), it removes the
    emulator container and an owned network under the cleanup contract, then re-raises.
    A later `stop()` or context-manager exit is then a no-op.

- [ ] **Step 1: Write the failing tests** (Docker-gated):
  - `test_owns_a_network_by_default`: after `start()` the container is on `network` with
    alias `serverless-emulator`. After `stop()` the network no longer exists (look it up
    with `docker.from_env().networks.get(id)` → `NotFound`).
  - `test_uses_callers_network_and_keeps_it`:
    - with `with_network(net)` and no aliases, the alias is `serverless-emulator`;
    - with `with_network_aliases("emu")`, `internal_api_origin == "http://emu:8000"`;
    - after `stop()`, `net` still exists.
  - `test_internal_api_origin_reachable_from_a_sibling`: a container from an image the
    suite already uses (the emulator image itself, with a `python -c` command) on
    `network` fetches `f"{internal_api_origin}/v2/serverless"` with the API key and gets
    200.
  - `test_failed_start_removes_owned_network`:
    - monkeypatch `_wait_until_ready` to raise;
    - `start()` raises that error;
    - no network created by this emulator remains, and its container is gone;
    - with a caller network, that network survives.
- [ ] **Step 2: Run; they fail.**
- [ ] **Step 3: Implement.** Use `DockerContainer._network` and `_network_aliases` as
  testcontainers 4.15 defines them (`with_network`, `with_network_aliases`). Track whether
  the network is owned.
- [ ] **Step 4: Run; they pass. Run `uv run pytest clients/python/tests examples` with the
  image set.**
- [ ] **Step 5: Commit**: `feat: put the emulator container on a network workers can share`.

### Task 3: Example workers that can show a cold start

Images the integration tests and examples deploy, so the suite needs no external image.

**Files:**
- Create: `examples/sample_app/qb_worker/Dockerfile`, `examples/sample_app/qb_worker/handler.py`
- Modify: `examples/sample_app/lb_worker/app.py`, `examples/sample_app/lb_worker/Dockerfile`
- Test: `examples/sample_app/test_lb_worker_app.py` (Starlette `TestClient`, no Docker)

**Interfaces:**
- **Queue worker** (`runpod==2.4.1`, installed with `uv pip install --system`):
  - The handler returns `{"input": job["input"], "worker": os.environ["RUNPOD_POD_ID"]}`.
  - When `job["input"]["sleep_s"]` is a number, it first sleeps that long.
  - Before `runpod.serverless.start(...)`, it sleeps `INIT_SECONDS` (default 0), so its
    first poll comes after the cold start.
  - The Dockerfile sets `RUNPOD_SKIP_AUTO_SYSTEM_CHECKS=1`, with a comment: it is a CPU
    test image, and the SDK's memory and disk minimums must not depend on the CI host.
- **Load-balanced worker:**
  - Listens on `$PORT`, falling back to **8000** when unset. That keeps the current
    `test_lb_sample.py` (port 8000, no `PORT`) passing until Task 6. The Dockerfile `CMD`
    reads it through `sh -c`.
  - `/ping` returns 204 until `INIT_SECONDS` (default 0) have passed since import, then 200.
  - New `GET /sleep?s=<float>` sleeps, then returns `{"worker": $RUNPOD_POD_ID}`.
  - Existing routes are unchanged.
- Both Dockerfiles set `ENV PYTHONUNBUFFERED=1`, so logs reach `docker logs` for Task 4's
  timeout message.

- [ ] **Step 1: Write the failing test** `test_ping_initializing_then_ready`: with
  `INIT_SECONDS` set (monkeypatched env, then module import), `/ping` returns 204 before
  the time and 200 after it. Patch the module's clock function rather than sleeping.
- [ ] **Step 2: Run; it fails.**
- [ ] **Step 3: Implement both workers** in the `lb_worker` Dockerfile style.
- [ ] **Step 4: Run; it passes.**
  - Build both images (`docker build examples/sample_app/qb_worker` and
    `.../lb_worker`).
  - Run `uv run pytest clients/python/tests examples` with the image set;
    `test_lb_sample.py` still passes.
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
  - the existing `worker_env()`, `register_lb_worker`, `remove_lb_worker`,
    `wait_lb_worker_ready` and `set_default_behavior`.
- Produces: `RunpodServerlessEmulator.deploy_endpoint(body, *, volumes=(), gpu=False,
  wait=True, ready_timeout=300.0) -> Deployment`:
  - `body: Mapping[str, Any]` is a management create body, sent unchanged to
    `POST /v2/serverless`. It may give `image` directly or through `templateId`.
  - `volumes: Sequence[tuple[str, str, str]]` is `(host path or volume, container path,
    mode)` per worker.
  - `gpu: bool` requests every GPU; see `gpu_kwargs`.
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
- Produces, module-level helpers in `deploy.py` (unit-tested):
  - `LABEL_ENDPOINT = "serverless-emulator.endpoint"`,
    `LABEL_WORKER = "serverless-emulator.worker"`: every fleet container carries both.
  - `worker_ids(endpoint_id: str, count: int) -> list[str]`: `f"{endpoint_id}-w{i}"` for
    `i` in `range(count)`. One id names the worker everywhere: its network alias,
    `RUNPOD_POD_ID`, its LB registration (`worker_id=` passed **explicitly**), the
    `LABEL_WORKER` label and error messages.
  - `launch_settings(resource: Mapping[str, Any]) -> LaunchSettings`, a frozen dataclass
    with:
    - `image: str`;
    - `env: dict[str, str]`;
    - `command: list[str] | None` (the resource's `cmd`);
    - `entrypoint: list[str] | None`;
    - `workers: int` (`resource["workers"]["max"]`);
    - `type`.

    It raises `ValueError` when the resource has no `image`.
  - `queue_worker_env(endpoint_env, worker_id, endpoint_id, api_origin, api_key) -> dict[str, str]`:
    `endpoint_env`, then `worker_env(api_origin, endpoint_id, api_key)` with
    `RUNPOD_POD_ID` replaced by `worker_id`.
  - `lb_worker_env(endpoint_env, worker_id, endpoint_id) -> dict[str, str]`:
    - `endpoint_env`, then `RUNPOD_POD_ID` and `RUNPOD_ENDPOINT_ID`;
    - `PORT` and `PORT_HEALTH` keep the endpoint's values or default to `"80"`.
  - `lb_urls(worker_id, env) -> tuple[str, str | None]`: the worker URL
    `f"http://{worker_id}:{env['PORT']}"`. The health URL is
    `f"http://{worker_id}:{env['PORT_HEALTH']}/ping"` only when the two ports differ,
    else `None`, leaving the emulator's default `/ping` on the data port.
  - `gpu_kwargs(docker_info: Mapping[str, Any]) -> dict[str, Any]`:
    - with `"nvidia"` in `docker_info["Runtimes"]`:
      `{"device_requests": [DeviceRequest(count=-1, capabilities=[["gpu"]])]}`;
    - otherwise raises `RuntimeError("gpu=True needs Docker's nvidia runtime ...")`.
  - `cleanup(steps: Sequence[Callable[[], None]], original: BaseException | None) -> None`:
    - runs every step;
    - ignores a management 404 or Docker `NotFound`;
    - logs other errors, and adds them to `original` as notes (`add_note`);
    - re-raises nothing.
- **Deploy sequence:**
  1. If `gpu`, compute `gpu_kwargs(docker info)` first, so a missing runtime fails before
     anything is created.
  2. Create the endpoint and build `launch_settings` from the response. A `ValueError`
     here deletes the endpoint (cleanup).
  3. **Prove the emulator supports deploy before any container starts**, mapping a plain
     route-level 404 to `RuntimeError` with the build/`SERVERLESS_EMULATOR_IMAGE` hint:
     - **Queue-based:** call `control.workers(id)` (expects `[]`). A problem body whose
       `detail` is `Endpoint not found.` is a real 404, so re-raise it.
     - **Load-balanced:** register each worker (`register_lb_worker(id, url,
       worker_id=wid, health_url=...)`). Its health is not yet ready; that's fine.
  4. **Queue-based:** set the default behavior to `{"worker": "external"}`.
  5. For each worker:
     - build its `DockerContainer` (through module-level `_new_container(image)`, which
       unit tests patch);
     - **append it to the deployment's list**;
     - configure network, alias, env, labels, `command`/`entrypoint`, `volumes` and
       `gpu_kwargs`;
     - call `start()`.
  6. If `wait`, call `wait_ready()`.
  7. Any failure in 2–6 runs `cleanup`: for every tracked container, `stop()` (removes
     it), then `docker remove` by label for any container that `start()` created but did
     not return. Then remove the LB registrations and delete the endpoint. Then re-raise
     the original error.
- `wait_ready`:
  - **Queue-based:** poll `control.workers(id)` until it contains every worker id.
  - **Load-balanced:** call `wait_lb_worker_ready` per worker with the remaining budget.
    Its checks also make readiness happen under the manual clock.
  - On timeout, raise `TimeoutError` listing the workers that weren't ready and the last
    50 lines of each one's logs. A logs error is noted, not raised.
- `delete()` runs `cleanup` with: `DELETE /v2/serverless/{id}`, each container's `stop()`,
  and a by-label removal sweep. Steps that succeed are not retried on a second call;
  failed ones are.
- The emulator keeps its live deployments. `stop()` calls `delete()` on each (errors
  logged) before stopping itself, then removes an owned network.

- [ ] **Step 1: Write the failing unit tests** in `test_deploy_unit.py`:
  - `test_worker_ids_include_endpoint_id`: `worker_ids("abc", 3) == ["abc-w0", "abc-w1",
    "abc-w2"]`; `worker_ids("abc", 0) == []`.
  - `test_launch_settings_from_resource`: a resource with `image`, `env`, `entrypoint`,
    `cmd` and `workers.max` 3 maps field for field. A resource without `image` raises
    `ValueError`.
  - `test_queue_env_platform_values_win`: an endpoint env with `RUNPOD_POD_ID="x"`,
    `RUNPOD_WEBHOOK_GET_JOB="y"` and `FOO="1"` gives `RUNPOD_POD_ID == worker_id`, the
    emulator's take URL (containing `/_worker/v1/<endpoint>/job-take/`), and `FOO == "1"`.
  - `test_lb_env_and_urls`:
    - an endpoint env without ports gives `PORT == PORT_HEALTH == "80"` and
      `lb_urls → ("http://<wid>:80", None)`;
    - `PORT="8000"` with `PORT_HEALTH="8001"` gives the URL on 8000 and
      `"http://<wid>:8001/ping"`;
    - an endpoint env `RUNPOD_POD_ID="x"` is overridden.
  - `test_gpu_kwargs_with_and_without_nvidia`: `{"Runtimes": {"nvidia": {}, "runc": {}}}`
    gives one `DeviceRequest` with `Count == -1` and `Capabilities == [["gpu"]]`;
    `{"Runtimes": {"runc": {}}}` raises `RuntimeError`.
  - `test_cleanup_runs_every_step_and_keeps_original`: three steps, where the second
    raises `RuntimeError("b")` and the first raises a Docker `NotFound`. All three run,
    the original exception is untouched except for one note mentioning `b`, and nothing
    is raised.
  - `test_failed_second_container_rolls_back`, with fake emulator, control and
    containers:
    - the second container's `start()` raises;
    - deploy raises that error;
    - the first container was stopped;
    - the second was removed by its label;
    - the endpoint DELETE was sent;
    - `register_lb_worker` was called with `worker_id=` equal to each worker id (an LB
      variant).
  - `test_old_emulator_image_fails_before_containers`: the fake control raises a plain 404
    on `workers()`. Deploy raises `RuntimeError` mentioning `SERVERLESS_EMULATOR_IMAGE`,
    no container was built, and the endpoint was deleted.
- [ ] **Step 2: Run; they fail.**
- [ ] **Step 3: Implement `deploy.py`** and wire `deploy_endpoint`, the deployment registry
  and `stop()` in `container.py`; export `Deployment`, `EMULATOR_ALIAS` and the label
  constants.
- [ ] **Step 4: Run; they pass.** `uv run ty check` and `ruff` clean; run
  `uv run pytest clients/python/tests examples` with the image set.
- [ ] **Step 5: Commit**: `feat: deploy an endpoint with a fleet of worker containers`.

### Task 5: Fleet integration tests

**Files:**
- Create: `clients/python/tests/test_deploy.py` (Docker-gated as `test_container.py`)

**Interfaces:**
- Consumes Tasks 1–4.
- Images: lazy session fixtures build each image once with `DockerImage(path=...)` from
  `examples/sample_app/qb_worker` and `.../lb_worker`, repo-relative to the test file. A
  test that needs only one type builds only that one.
- One emulator per module (manual clock); a fresh deployment per test, deleted in
  teardown.
- **Every body gets a unique `name`** (`f"tc-{uuid4().hex[:8]}"`): a deleted endpoint's
  name stays reserved for the emulator's lifetime.
- Bodies otherwise follow `test_container.py`'s `ENDPOINT_BODY` and `LB_ENDPOINT_BODY`,
  with `image` set to the built tag. `workers` is removed unless a test sets it, so the
  default of 3 is exercised. Worker settings such as `INIT_SECONDS` go in the body's
  `env`.
- Bound every poll and thread join (60 s unless stated).

- [ ] **Step 1: Write the tests**:
  - `test_queue_fleet_spreads_jobs`:
    - deploy queue-based; `len(deployment.worker_ids) == 3`;
    - submit 3 jobs over `/run` with `{"input": {"sleep_s": 5}}`;
    - poll `/status` until all 3 are `IN_PROGRESS` **at the same time**, which only 3
      single-slot workers can do;
    - at that point, `control.jobs(id)`'s `workerId`s are exactly
      `set(deployment.worker_ids)`;
    - each job then reaches `COMPLETED`, with output `worker` equal to its `workerId`.
  - `test_lb_fleet_spreads_concurrent_requests`:
    - deploy load-balanced; `len(worker_ids) == 3`;
    - send 3 concurrent `GET /sleep?s=5` requests (threads) with the bearer key;
    - poll `control.lb_workers(id)` until every worker shows `inFlight == 1`;
    - the responses' `X-Runpod-Worker-Id` headers equal `set(worker_ids)`, and each
      body's `worker` matches its header.
  - `test_lb_strict_affinity_reaches_named_worker`: `X-Runpod-Worker-Id: strict
    <worker_ids[2]>` on `/hello` is served by that worker (response header).
  - `test_queue_cold_start_with_wait_false`:
    - deploy with env `INIT_SECONDS=10` and `wait=False`;
    - submit a job at once;
    - right away, `control.workers(id) == []` and the job's status is `IN_QUEUE`;
    - the job then reaches `COMPLETED` (bounded at 90 s);
    - `deployment.wait_ready()` returns.
  - `test_lb_cold_start_held_until_ready_manual_clock`:
    - deploy with `workers={"max": 1}`, env `INIT_SECONDS=3` and `wait=False`;
    - send `/hello` in a background thread;
    - wait until `control.pending_lb() == 1`;
    - then assert the worker's `health` in `control.lb_workers(id)` is not `ready` and the
      thread is still running. The manual clock does no background polling, so this
      cannot race;
    - call `deployment.wait_ready()`;
    - the request returns 200 from `worker_ids[0]`.
  - `test_workers_max_zero_starts_nothing`: `workers={"max": 0}` gives
    `worker_ids == []`, `wait_ready()` returns at once, and no container carries the
    endpoint label.
  - `test_delete_stops_workers_and_endpoint`:
    - before deletion, Docker lists 3 containers with the endpoint label (record their
      ids);
    - after `delete()`, `GET /v2/serverless/{id}` answers 404, and each recorded id raises
      `NotFound`;
    - a second `delete()` is a no-op.
  - `test_failed_deploy_cleans_up`:
    - deploy load-balanced from the **queue** worker image (it serves no HTTP) with
      `ready_timeout=5`; the call raises `TimeoutError`;
    - the message names each worker id;
    - no container with the endpoint label remains (`all=True`);
    - the endpoint is gone (404).
  - `test_template_endpoint_deploys`:
    - create a serverless template (`POST /v2/templates`) with the queue image and an env
      value;
    - deploy a body with only `templateId`;
    - a job's output shows the worker ran, and the container's env has the template's
      value.
  - `test_emulator_stop_removes_fleets_and_network`: on a dedicated emulator, deploy, then
    `stop()`. No container carries the endpoint label, and the owned network is gone.
- [ ] **Step 2: Run them** (`SERVERLESS_EMULATOR_IMAGE=serverless-emulator:dev uv run
  pytest clients/python/tests/test_deploy.py -v` after rebuilding the emulator image).
  Fix any failure in Tasks 1–4 code, keeping each test's assertion as written. If an
  assertion proves wrong, record the ruling in the report.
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
  - Set `env.PORT` to `"8000"`, or let the default of 80 apply.
  - Every existing assertion still passes.
- [ ] **Step 2: Client README.** Add a "Deploying an endpoint" section ahead of
  "Load-balanced endpoints" and "Running a worker". **Its first example passes a built
  emulator `image=`** (or sets `SERVERLESS_EMULATOR_IMAGE`) and says why. It covers:
  - what launches: the endpoint's `image`, `env`, `entrypoint` and `cmd`, templates
    included, with platform variables winning;
  - the fleet size (`workers.max`, default 3; set `{"max": 1}` for GPU images, since
    every worker loads its own model);
  - `wait=False`, the manual-clock rule from Review Focus 2, and what queue readiness
    means: every worker has begun polling. Images should load models before
    `runpod.serverless.start()`, since the SDK runs prestart hooks concurrently with
    polling;
  - `volumes` (a model cache example) and `gpu`;
  - worker images must not carry `~/.runpod/config.toml`, since the SDK prefers its key;
  - `delete()`, cleanup on `stop()`, and that a deleted or rolled-back endpoint's name
    stays reserved;
  - what is not emulated: autoscaling, idle scale-down, fleet changes after a PATCH.

  Keep the low-level sections as "Wiring workers yourself".
- [ ] **Step 3: Root README.**
  - In "Running your own worker" and the load-balanced section, one sentence each
    pointing to `deploy_endpoint`.
  - Correct the GPU-check sentence. The runpod 2.4.1 SDK already skips its GPU check
    when `nvidia-smi` finds no GPU (`runpod/_health/gpu.py`). What CPU hosts may need is
    `RUNPOD_SKIP_AUTO_SYSTEM_CHECKS=1`, for the memory and disk minimums.
- [ ] **Step 4: Design docs.**
  - `design.md` "Testcontainers module (Python)": add `deploy_endpoint`, `Deployment`,
    `network` and `internal_api_origin`.
  - `design.md` control API: add `GET /endpoints/{id}/workers`.
  - `design-load-balanced.md` "Testcontainers (Python)": the deploy path, and that the
    cold start under the manual clock completes on `wait_ready()`.
  - Example README: the new `qb_worker` image and the `INIT_SECONDS`, `PORT` and `/sleep`
    knobs.
- [ ] **Step 5: Run `uv run prek run --all-files`, `uv run pytest`, and the Docker
  suites.**
- [ ] **Step 6: Commit**: `docs: deploy endpoints from the Testcontainers module`.

## Out of scope

- Autoscaling: scale-up and scale-down timing, `workers.min`, idle timeout.
- Simulated cold starts in scripted mode, which belong to a later virtual-worker-lifecycle
  plan.
- Resizing the fleet when a PATCH changes `workers.max`. The emulator still limits
  routing to the new max.
- A readiness signal for SDK prestart hooks.
- `initializing` counts in queue-based `/health`.
- Building images inside `deploy_endpoint`: pass a tag, or build one with `DockerImage`.
- Sharing image builds between `clients/python/tests` and `examples`. Docker's layer
  cache makes the second build cheap; measure before optimizing.
- The emulator launching containers itself.
- Other languages, and running the emulator without Docker.

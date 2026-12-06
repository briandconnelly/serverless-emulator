# Serverless emulator, Plan 2: job API, test clock, control API, Testcontainers module

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A developer's test suite can submit jobs to an emulated queue endpoint, script how each job behaves, control time, and start the whole thing from Python with a Testcontainers module, with the Runpod Python SDK working unchanged.

**Architecture:** One `Scheduler` owns every job and every transition, driven by a `Clock` (real or manual) through a timer heap, under the store's existing lock. A `ScriptedWorker` turns a claimed job and its behavior into an outcome over time; a `BehaviorSelector` picks each job's behavior; the endpoint kind says which job operations an endpoint has. Job routes and control routes are thin layers over the scheduler. The Testcontainers module is a separate distribution in the same repo (uv workspace member) that speaks only the control API.

**Tech Stack:** Python ≥ 3.12, FastAPI, uvicorn, pydantic (via FastAPI), httpx, `testcontainers` (client package only), `runpod==2.4.1` (root dev group and the client's `sdk` extra), uv, ruff, ty, pytest.

**Spec:** `docs/design.md` (the repo copy). Its "Probed rules" section wins over everything above it; where it marks a rule **assumed** or **inconclusive**, this plan states the rule to implement, marks it `assumed` in a code comment, and sets `assumed=True` on its registry row.

## Global Constraints

- **Public-information rule** (`docs/design.md` § Public-information rule, `AGENTS.md`): only public sources — docs.runpod.io, the public OpenAPI document, public repos `runpod/runpod-python` and `runpod/runpodctl`, and conformance observations. No internal hostnames, service names, real ids, API keys, Slack/Linear/warehouse content in code, tests, fixtures, docs or commit messages. Never read other repos under `~/runpod`.
- `uv` for everything; never pip. Dependencies in `pyproject.toml`. `uv run ruff check .`, `uv run ruff format --check .`, `uv run ty check`, `uv run pytest` all pass at every commit. Line length 100.
- Conventional commits. Stage explicit paths only. Edit files with the editor tool, not shell redirection or `sed -i`.
- No new lint/type suppressions without a reason comment. No `time.sleep` in tests except where a step names it. Every thread, subprocess and server a test starts is joined with a wall-clock bound (≤ 10 s) and its exceptions are re-raised in the test.
- Every job response is `application/json`; every error is `application/problem+json` via `ProblemError` (title, status, detail; `code` only where stated). Never invent response keys the probe did not record.
- Registry rows drive strict mode: a `jobs.*` row flips to `supported` only in the task that implements it, and `scripts/render_matrix.py` is rerun in that task.
- Brian-gated (ask in session, wait): any new fixture exemption; Task 11 (live re-probe, publishing the emulator image). Never write `RUNPOD_API_KEY` anywhere.

### Concurrency contract (every task that touches the scheduler)

- **One lock.** The scheduler uses `Store.lock` (an `RLock`) and a `threading.Condition` built on it. No other lock guards job or endpoint state. Endpoint create/PATCH/DELETE go through `scheduler.endpoint_write(endpoint_id, apply)`, which in one critical section settles timers due strictly before now against the old record, calls `apply()` (the store change), then settles timers due at or before now against the new record. `reset` takes the lock once for both store and scheduler.
- **Commit-time checks.** A submission parses its body outside the lock, then, under the lock, re-reads the endpoint (404 if gone, 409 `ENDPOINT_PAUSED` if `workers.max` is 0) before enqueuing.
- **Waiters.** `/runsync` calls `submit_and_wait`, which enqueues and registers the waiter (with its expiry timer, keyed by a waiter id) in one critical section. The future is created on the request's running loop; the scheduler detaches the waiter under the lock and resolves it with `loop.call_soon_threadsafe(_resolve, fut, value)`, where `_resolve` does nothing if `fut.done()`. Shutdown resolves it with the exception `EmulatorShuttingDown` instead. A cancelled future removes its waiter via a done-callback that takes the lock. The runsync route races the future against an HTTP-disconnect watcher (awaiting `request.receive()` until `http.disconnect`, after the body is read) and cancels the future when the client goes; the job keeps running.
- **Snapshots.** Nothing outside the scheduler sees a `Job` object. Routes and the control API get dicts built under the lock; the worker gets a frozen `ExecutionInput`.
- **Ties.** Inside one locked operation, the scheduler first runs timers due strictly before now, applies the operation, then settles timers due at or before now. So under the manual clock a cancel at the instant a job would finish wins. Under the real clock the driver thread may settle that timer first; no test relies on the real-clock tie.
- **Shutdown.** `serve()` owns both uvicorn servers and the scheduler. Both servers are an `EmulatorServer(uvicorn.Server)` whose `handle_exit` does no work in the signal handler itself: it schedules one callback on the serving loop (`loop.call_soon_threadsafe`), and that callback calls `scheduler.shutdown()` — refuse new submissions (503), fail every waiter with `EmulatorShuttingDown` (the route answers 503 `Service Unavailable`, "The emulator is shutting down."), stop the driver — and then sets `should_exit` on both servers. This happens before uvicorn drains requests, so a pending manual-clock `/runsync` cannot hold the drain. The driver thread is joined outside the lock with a 5 s bound.

## Review Focus

1. **Concurrent submissions** (pytest-xdist, `asyncio.gather`, threads): never more than `workers.max` jobs `IN_PROGRESS` on an endpoint, none lost, claims FIFO by submission. → Task 4 `test_concurrent_submissions_respect_workers_max`.
2. **A waiting `/runsync` whose job disappears** (endpoint deleted, emulator reset, job purged or ttl-expired): the request returns promptly (404 problem), never hangs. → Task 5 `test_runsync_returns_404_when_endpoint_deleted_while_waiting`, Task 4 `test_waiters_released_on_reset`.
3. **Large or invalid clock advances**: `advance` by 7 days with thousands of due timers finishes in order in well under a second; negative, fractional, boolean or string `ms` → 422. → Task 4 `test_advance_seven_days_many_jobs`, Task 6 `test_clock_advance_rejects_bad_ms`.
4. **Changing `workers.max` while jobs run**: lowering it lets running jobs finish and claims nothing until below the new max; raising it claims queued jobs at once; setting 0 makes new submissions 409 while queued jobs stay queued. → Task 5 `test_lowering_and_raising_workers_max`.
5. **Non-finite numbers in a request** (`1e400`, `NaN`, `Infinity` in a job input or a behavior output): rejected with 422 at parse time, never accepted and then failing to serialize. → Task 5 `test_non_finite_numbers_rejected` (job input), Task 6 `test_behavior_routes_reject_non_finite` (behaviors).

---

## Decisions this plan makes (from "Probed rules"; `assumed` where the probe was silent)

| Topic | Rule |
|---|---|
| Job id | `f"{uuid.uuid4()}-u1"` (the form in Runpod's public docs examples). |
| Status body | `IN_QUEUE` `{id,status}`; `IN_PROGRESS` `+delayTime`; `COMPLETED` `+delayTime,executionTime,output`; `FAILED` and `TIMED_OUT` `{id,status,delayTime,executionTime}`; `CANCELLED` `+delayTime,executionTime` if it had started, else `{id,status}` (**assumed**). `delayTime` = attempt start − original submission (also for a retried attempt: probed in Task 11, `execution_timeout_then_retry: retry attempt status 3 FAILED`), `executionTime` = end − start, integer ms. The emulator never produces `TIMED_OUT` (a timeout ends `FAILED`, Task 11). A scripted `error` is kept for the control API only: the probe saw two unnamed keys on `FAILED` and the design says not to invent them. |
| `/run` | 200 `{id, status: "IN_QUEUE"}` (snapshot before any transition). |
| Order of checks on run/runsync | auth (401) → endpoint exists (404, **assumed**) → kind supports the operation → `workers.max == 0` → 409 `code: ENDPOINT_PAUSED`, title `Conflict` → body size → JSON object (422 via `json_object_body`, **assumed**) → field gates → `policy` validation (400, **assumed**) → `wait` range (400, **assumed**) → commit-time recheck (Concurrency contract). |
| Field gates | `webhook` (`jobs.field.webhook`), `s3Config` (`jobs.field.s3Config`), `policy.lowPriority` (`jobs.field.lowPriority`); a top-level `lowPriority` is treated as an unknown key. Strict → 501 `emulator_unsupported`; non-strict → accepted, recorded, `X-Emulator-Warning`. |
| Size limits | `/run` body > 10 MiB (10 485 760 bytes) → 400 `Bad Request`; `/runsync` > 20 MiB. |
| `input` | Optional. Other unknown top-level keys are accepted, recorded, and flagged in `X-Emulator-Warning` (**assumed**). |
| `policy` | Absent → defaults. Present but not an object (including `null`) → 400. `executionTimeout` 5 000 – 604 800 000 and `ttl` 10 000 – 604 800 000, each an exact `int` (not `bool`, not float); otherwise 400. |
| Effective execution timeout (probed in Task 11; the 600 000 ms default is not) | `policy.executionTimeout` if sent (it wins over the endpoint `timeout` either way), else endpoint `timeout` if > 0, else 600 000 ms; computed when an attempt starts; runs from `IN_PROGRESS`; exceeding it → `FAILED` (never `TIMED_OUT`; **contradicts** the docs), enforced exactly at the limit (live: 0.6–6.7 s late). The timed-out attempt's slot stays busy for the rest of its scripted `executionMs`, at most 25 000 ms (`TIMED_OUT_SLOT_HOLD_MS`; live freed the worker after ~22–27 s), then a RELEASE timer frees it. |
| ttl (queued and started expiry probed; origin for a started job **assumed**) | Default 86 400 000 ms; timer from each enqueue (submit or retry); when it fires the job is removed if still queued or running (`ttl_started_job: status at 30 s`); a finished job is kept until retention (public docs: retention is separate from TTL). A running job's slot is released. |
| Retention | Terminal jobs are removed 30 min (`/run`, **assumed**: docs only) or 60 s (`/runsync`, probed) after they end. |
| Unknown job id | Never issued by this emulator, or issued on another endpoint → 400 `Bad Request`; issued then removed (ttl, retention, purge) → 404 `Not Found`. |
| runsync | `wait` query, ms, 1 000–570 000, default 90 000. Answers the status body when the job ends or `wait` elapses (then the current status; the job keeps running). Job removed while waiting → 404. |
| cancel | `IN_QUEUE`/`IN_PROGRESS` → `CANCELLED`, 200 with the status body. Terminal job → 200 `{status: <current>}` (no `id`), unchanged. |
| retry | Only `FAILED`/`TIMED_OUT` → 200 `{id, status: "IN_QUEUE"}`, same id, output/error cleared, `retried` +1, new behavior (per-job retry behavior, else next FIFO, else default), a fresh execution deadline (probed in Task 11) and a new ttl timer (**assumed**); `delayTime` still counts from the original submission. Otherwise 400. |
| purge-queue | Removes `IN_QUEUE` jobs only → 200 `{removed: n, status: "completed"}`. |
| health | `jobs.completed`/`failed` (`FAILED`, timeouts included)/`retried`: lifetime counters per endpoint; `inProgress`/`inQueue`: current counts; `workers.running` = busy slots (including one a timed-out job still holds: **assumed**, not read live during a hold), `workers.idle` = `max(workers.min − running, 0)`. |
| Default behavior | None scripted → complete at once with `output` = `input` (`null` when absent). |
| Retry behavior | A per-job retry behavior (control API) if set, else `behaviors.for_retry`. Per-job overrides live in the scheduler, keyed by job, cleared when used, when the endpoint is deleted, and on reset. |
| Status reads | The scheduler counts `/status` reads per job (`statusReads` in the control snapshot), so tests can wait for a client's poll before advancing. |
| Timer order at one instant | FINISH, TIMEOUT, WAIT_EXPIRY, TTL, READY, RETENTION, RELEASE (Task 11: frees a timed-out attempt's held slot), then insertion order. `advance(ms)` runs timers due at or before the target, setting the clock to each timer's due time as it runs. |
| Auth on job routes | `Authorization: Bearer <key>` or the bare key; none → 401. Management stays bearer-only. |
| Non-finite JSON numbers | Rejected by `bodies.json_body` (all surfaces) with the existing 422 shape. |

---

### Task 1: Bring the design doc up to date

**Files:**
- Modify: `docs/design.md`
- Create: `docs/plans/2026-12-05-serverless-emulator-plan-2-jobs.md` (copy of this plan, unchanged)

Text below is from public runpod-python@791cdfa6083160226cf9bc4244686a3e6eb5729f.

- [ ] **Step 1:** Under "Constraints and facts", after the bullet ending "they go to production.", add:

```markdown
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
```

- [ ] **Step 2:** In "Verification" item 3, append after "proving nothing reaches production.":

```markdown
   It also runs, under the manual clock, `Job.output(timeout=...)` and `run_sync` across
   a clock advance (the SDK polls on wall-clock time), a scripted `FAILED` and a timeout
   surfacing as `JobError`, and an invalid management request surfacing as `QueryError`.
```

- [ ] **Step 3:** In "Later, if feedback asks for it", append before the final period: `; scriptable rate limiting (429 with Retry-After and the RateLimit header format the SDK parses; see Constraints and facts) so users can test their backoff (control API + a middleware on each surface)`.
- [ ] **Step 4:** In "Architecture and extension points", under the table, add: "Plan 2 places the seams as follows: the `Scheduler` owns time, slots and state; `ScriptedWorker` (the worker seam) turns a claimed job into an outcome; the endpoint kind lists the job operations it serves; `BehaviorSelector` is the behavior-selection seam."
- [ ] **Step 5:** Copy this plan into `docs/plans/`. Commit: `docs: add SDK client facts to the design and Plan 2`.

### Task 2: Clock

**Files:**
- Create: `src/serverless_emulator/clock.py`
- Test: `tests/test_clock.py`

**Interfaces:**
- Produces: `class Clock(Protocol): def now_ms(self) -> int`; `class RealClock` (`time.monotonic_ns() // 1_000_000`); `class ManualClock(start_ms: int = 0)` with `now_ms()` and `set_ms(ms: int) -> None` (raises `ValueError` if `ms` < current). `def make_clock(kind: Literal["real", "manual"]) -> Clock`.

- [ ] **Step 1: Tests:** `test_manual_clock_starts_at_zero_and_only_moves_forward` (`now_ms() == 0`; `set_ms(5)` → 5; `set_ms(4)` raises `ValueError`); `test_real_clock_is_monotonic_ms` (two reads, second ≥ first, both `int`); `test_make_clock`.
- [ ] **Step 2:** `uv run pytest tests/test_clock.py -v` → FAIL (module missing).
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Tests pass; ruff, ty clean.
- [ ] **Step 5:** Commit `feat: add real and manual clocks`.

### Task 3: Job model, behaviors and the scripted worker

**Files:**
- Create: `src/serverless_emulator/jobs/__init__.py`, `jobs/model.py`, `jobs/behaviors.py`, `jobs/worker.py`
- Modify: `src/serverless_emulator/ids.py`, `src/serverless_emulator/bodies.py`
- Test: `tests/jobs/test_model.py`, `tests/jobs/test_behaviors.py`, `tests/jobs/test_worker.py`, `tests/test_errors_auth.py` (non-finite JSON)

**Interfaces:**
- `ids.new_job_id() -> str` (`<uuid4>-u1`).
- `bodies.json_body` rejects non-finite numbers (`parse_constant` for `NaN`/`Infinity`/`-Infinity`, and a float overflowing to `inf`) with the existing 422 problem.
- `jobs/model.py`:
  - `class JobStatus(StrEnum)`: `IN_QUEUE, IN_PROGRESS, COMPLETED, FAILED, TIMED_OUT, CANCELLED`; `TERMINAL: frozenset[JobStatus]` (last four).
  - `class Behavior(BaseModel)` (`extra="forbid"`, `frozen=True`): `queueDelayMs: StrictNonNegativeInt = 0`, `executionMs: StrictNonNegativeInt = 0`, `outcome: Literal["COMPLETED", "FAILED"] = "COMPLETED"`, `output: JsonValue = None` (a model validator walks it recursively and rejects any non-finite float), `error: str | None = None`. Define `StrictNonNegativeInt = Annotated[StrictInt, Field(ge=0)]`.
  - `@dataclass class Job`: `id`, `endpoint_id`, `body: dict` (as received), `sync: bool`, `submit_seq: int` (immutable, store-wide), `queue_seq: int` (set on each enqueue, FIFO key), `status: JobStatus`, `enqueued_ms: int`, `started_ms: int | None`, `ended_ms: int | None`, `behavior: Behavior`, `output: object`, `error: str | None`, `attempt: int` (1-based), `timeout_ms: int | None` (effective, set at start), `history: list[tuple[JobStatus, int]]`, `removed_ms: int | None`, `removed_reason: Literal["ttl", "retention", "purge"] | None`.
  - `status_body(job: Job) -> dict` — the "Status body" decision.
- `jobs/behaviors.py`:
  - `class BehaviorSelector(Protocol)`: `for_submission(endpoint_id: str, body: dict) -> Behavior`; `for_retry(endpoint_id: str, job_id: str, body: dict) -> Behavior`; `reset() -> None`; `forget_endpoint(endpoint_id: str) -> None`.
  - `class ScriptedBehaviors`: implements it, plus `set_default(endpoint_id, behavior)`, `queue(endpoint_id, behaviors: list[Behavior])`. Submission: next queued (popped) else default else echo (`Behavior(output=body.get("input"))`). `for_retry` applies the submission rule. Uses its own lock; never calls into the scheduler. (Per-job retry overrides live in the scheduler, Task 4.)
- `jobs/worker.py`:
  - `@dataclass(frozen=True) class ExecutionInput: job_id: str; endpoint_id: str; attempt: int; behavior: Behavior` — the scheduler passes `behavior.model_copy(deep=True)`, and `Behavior` is a frozen model (`model_config = ConfigDict(extra="forbid", frozen=True)`).
  - `@dataclass(frozen=True) class Execution: duration_ms: int; outcome: JobStatus; output: object; error: str | None`.
  - `class Worker(Protocol): def execute(self, work: ExecutionInput) -> Execution`.
  - `class ScriptedWorker`: `execute` maps `work.behavior` to `Execution(executionMs, JobStatus(outcome), output, error)`. The scheduler applies the effective timeout, not the worker.

- [ ] **Step 1: Tests** (`test_model.py`): `test_new_job_id_format` (regex `^[0-9a-f-]{36}-u1$`); `test_behavior_rejects_unknown_fields_and_bad_ms` (`{"foo": 1}`, `{"executionMs": -1}`, `{"executionMs": True}`, `{"executionMs": 1.5}`, `{"outcome": "TIMED_OUT"}`, and `output` containing `float("nan")`/`float("inf")` nested in a list raise `ValidationError`); one `test_status_body_<status>` per status asserting the exact key set, including `CANCELLED` before and after start and `FAILED` without `error`.
- [ ] **Step 2: Tests** (`test_behaviors.py`): `test_default_is_echo`; `test_queue_is_fifo_then_default`; `test_retry_uses_submission_rule`; `test_forget_endpoint_and_reset_clear_state`. (`test_worker.py`): `test_scripted_worker_maps_behavior`. (`tests/test_errors_auth.py`): `test_non_finite_json_is_422` for `{"a": NaN}`, `{"a": Infinity}`, `{"a": 1e400}` on a management create.
- [ ] **Step 3:** Run → FAIL. **Step 4:** Implement. **Step 5:** Pass, lint clean. **Step 6:** Commit `feat: add job model, behavior selection and scripted worker`.

### Task 4: Scheduler

**Files:**
- Create: `src/serverless_emulator/jobs/scheduler.py`
- Test: `tests/jobs/test_scheduler.py`

**Interfaces:**
- Consumes: `Clock`, `ManualClock`, `RealClock` (Task 2); `Job`, `JobStatus`, `Behavior`, `status_body`, `BehaviorSelector`, `Worker`, `ScriptedWorker` (Task 3); `Store` (`store.lock`; `store.endpoints[id]` with `workers.min`, `workers.max`, `timeout`).
- Produces `class Scheduler(clock: Clock, store: Store, behaviors: BehaviorSelector, worker: Worker | None = None)` (default `ScriptedWorker()`), following the Concurrency contract:
  - `submit(endpoint_id: str, body: dict, *, sync: bool) -> dict` → `{id, status: "IN_QUEUE"}`. Raises `EndpointGone` or `EndpointPaused` from the commit-time recheck.
  - `submit_and_wait(endpoint_id: str, body: dict, wait_ms: int, loop: asyncio.AbstractEventLoop) -> asyncio.Future[dict | None]` — enqueues as a sync job and registers its waiter atomically; the future resolves with the status body when the job ends or at enqueue time + `wait_ms`, or with `None` if the job is removed or its endpoint deleted.
  - `status(endpoint_id, job_id) -> dict`; `cancel(endpoint_id, job_id) -> dict`; `retry(endpoint_id, job_id) -> dict` (raises `NotRetryable`); `purge(endpoint_id) -> int`; `health(endpoint_id) -> dict`. `status`/`cancel`/`retry` raise `JobUnknown` (never issued, or another endpoint's) or `JobGone` (issued, removed).
  - `endpoint_write(endpoint_id: str, apply: Callable[[], None], *, deleted: bool = False) -> None` — the Concurrency contract's endpoint-write boundary. After `apply()`, claims up to the current max; with `deleted=True`, drops the endpoint's jobs, resolves its waiters with `None`, clears its retry overrides, and calls `behaviors.forget_endpoint`.
  - `set_retry_behavior(job_id: str, behavior: Behavior) -> None` — under the lock; raises `JobUnknown` (never issued) or `JobGone` (removed).
  - `advance(ms: int) -> int` (manual clock only; else raises `ClockNotManual`); `now_ms() -> int`; `next_due_ms() -> int | None`; `pending_waiters() -> int`; `is_manual: bool`.
  - `snapshot(endpoint_id: str) -> list[dict]` — detached records for the control API, ordered by `submit_seq`, removed jobs included: `{id, endpointId, sync, status, attempt, request, behavior, output, error, statusReads, history: [{status, atMs}], removed: {atMs, reason} | None}` where `request` is the body with any `s3Config` value replaced by `"<redacted>"`. Authorization headers are never stored.
  - `start()` / `shutdown()`: with a `RealClock`, a daemon thread waits on the condition until the next due timer (or a notify) and settles. No thread with a `ManualClock`. `shutdown()` (idempotent) makes later submissions raise `EmulatorShuttingDown`, fails every waiter's future with `EmulatorShuttingDown`, and stops the driver.
  - `reset() -> None`: drops all jobs, tombstones, counters, timers; resolves waiters with `None`; `behaviors.reset()`. Clock unchanged.
  - Exceptions in the same module: `JobUnknown`, `JobGone`, `NotRetryable`, `ClockNotManual`, `EndpointGone`, `EndpointPaused`, `EmulatorShuttingDown`.
- Timers: a heap of `(due_ms, kind_rank, insertion_seq, job_id, attempt, waiter_id)`; stale entries (attempt changed, job gone, status moved on, waiter gone) are skipped when popped.

- [ ] **Step 1: Tests**, with `ManualClock` and a `Store` holding endpoint `e1` = `{"workers": {"min": 0, "max": 1}, "timeout": 0}` unless stated:
  - `test_default_behavior_completes_on_submit` — `submit` returns `IN_QUEUE`; `status` → `COMPLETED`, `output == input`, `delayTime == 0`, `executionTime == 0`.
  - `test_lifecycle_with_scripted_delays` — `queueDelayMs 1000, executionMs 2000`: `IN_QUEUE` at 999, `IN_PROGRESS` at 1000 (`delayTime 1000`), `COMPLETED` at 3000 (`executionTime 2000`).
  - `test_slots_fifo` — three 1000 ms jobs: second starts at 1000, third at 2000.
  - `test_failed_has_no_error_key_but_snapshot_keeps_it`.
  - `test_timeout_policy_then_endpoint_then_default` (policy 5000 with endpoint 20000 → `TIMED_OUT` at 5000; endpoint 5000 alone → 5000; neither → 600 000); `test_completion_beats_timeout_at_same_instant`.
  - `test_cancel_wins_at_same_instant` — `clock.set_ms(T)` directly (no settle), then `cancel` → `CANCELLED`.
  - `test_cancel_terminal_is_noop` (`{"status": "COMPLETED"}`); `test_cancel_queued_has_no_times`.
  - `test_retry_only_failed_or_timed_out` (`NotRetryable` for `COMPLETED`; `FAILED` → `IN_QUEUE`, same id, output cleared, `retried == 1`, second attempt uses `for_retry`, then `COMPLETED`). Also a `TIMED_OUT` job retried to `COMPLETED`.
  - `test_retry_uses_current_endpoint_timeout` (endpoint `timeout` changed between attempts).
  - `test_ttl_removes_queued_and_running_jobs` (an occupying job holds the slot; queued job with `policy.ttl 10000` → `JobGone` at 10 000; a running job with `policy.ttl 10000` and `executionMs 60000` → `JobGone` at 10 000 and its slot claims the next job).
  - `test_endpoint_write_settles_older_timers_first` (`clock.set_ms` past a due claim without settling, then an `endpoint_write` that lowers `workers.max` to 0: the claim happened under the old record) and `test_retry_override_cleared_on_delete`.
  - `test_retention_run_30_min_runsync_60_s` (`JobGone` at end + 1 800 000 / end + 60 000; present 1 ms earlier).
  - `test_unknown_vs_gone` (`JobUnknown` for a never-issued id and for another endpoint's job).
  - `test_purge_removes_only_queued`; `test_health_counts`.
  - `test_submit_and_wait_end_and_expiry` — in `asyncio.run`: wait 2000 on a 10 000 ms job; `advance(2000)` → body `{id, status: IN_PROGRESS, delayTime}`; the job still completes at 10 000. A second waiter on a 500 ms job resolves `COMPLETED` on `advance(500)`.
  - `test_waiters_released_on_reset` and on endpoint delete (result `None`); `test_cancelled_future_removes_waiter` (`pending_waiters()` back to 0); `test_shutdown_fails_waiters_and_refuses_submissions` (awaiting the future raises `EmulatorShuttingDown`; a later `submit` raises it too).
  - `test_waiter_resolves_across_loops` — submit on a loop in thread A, `advance` from thread B, future resolves in A.
  - `test_snapshot_order_and_removal` (after a retry and a purge: order by `submit_seq`, `attempt == 2`, purged job has `removed.reason == "purge"`); `test_snapshot_redacts_s3_config` (nested synthetic value → `"<redacted>"`).
  - `test_concurrent_submissions_respect_workers_max` (Review Focus 1: 8 threads × 25 submits, max 2, `executionMs 100`; after each `advance(50)`, `IN_PROGRESS` count ≤ 2; finally all 200 `COMPLETED`, start order equals `queue_seq` order).
  - `test_advance_seven_days_many_jobs` (Review Focus 3: 5 000 jobs, max 10, `executionMs 1000`; `advance(604_800_000)` completes all in < 1 s wall).
  - `test_advance_requires_manual_clock`.
  - `test_real_clock_driver_completes_job` — permitted real-time test: `RealClock`, `executionMs 50`, `start()`, poll status for up to 2 s, `shutdown()` joins within 5 s.
- [ ] **Step 2:** Run → FAIL. **Step 3:** Implement. **Step 4:** Pass; lint and ty clean. **Step 5:** Commit `feat: add job scheduler with timers, slots and waiters`.

### Task 5: Job routes

**Files:**
- Create: `src/serverless_emulator/jobs/routes.py`
- Modify: `app.py`, `auth.py`, `registry.py`, `kinds.py`, `management/endpoints.py`, `__main__.py`, `scripts/render_matrix.py`, `README.md`
- Test: `tests/jobs/test_routes.py`; update `tests/management/test_endpoints.py` (`test_request_url_reaches_emulator`), `tests/test_registry.py` (`test_unsupported_strict_raises_501` → use `jobs.stream`), `tests/test_app.py`, `tests/test_errors_auth.py`

**Interfaces:**
- `EmulatorState` gains `clock: Clock`, `behaviors: BehaviorSelector`, `scheduler: Scheduler`, all defaulted (a `ManualClock`, `ScriptedBehaviors()`, a scheduler over this state's store). Add `EmulatorState.create(config: EmulatorConfig, spec: Spec | None, *, behaviors: BehaviorSelector | None = None) -> EmulatorState`, building the clock from `config.clock` and the scheduler with the given selector. Existing `EmulatorState(spec=...)` calls keep working.
- `auth.require_job_auth(config)`: bearer or bare key, same `api_key` check. Move auth from the API app's global dependency to each router: management routers `require_bearer`, job router `require_job_auth`.
- `kinds.EndpointKind` gains `job_operations: frozenset[str]`; `QueueKind.job_operations` = `{"run", "runsync", "status", "cancel", "retry", "purge-queue", "health"}`. Job routes look up the endpoint's kind and answer 501 `emulator_unsupported` for an operation it lacks.
- Routes on `/v2/{endpoint_id}/`: `POST run`, `POST runsync`, `GET status/{job_id}`, `POST cancel/{job_id}`, `POST retry/{job_id}`, `POST purge-queue`, `GET health`; `stream` and `status-sync` keep their blocking 501 stubs. Mapping: `JobUnknown`/`NotRetryable` → 400, `JobGone` → 404, unknown/deleted endpoint → 404, paused → 409 `ENDPOINT_PAUSED` `Conflict`, waiter `None` → 404, `EmulatorShuttingDown` (from submission or the awaited future) → 503 `Service Unavailable`.
- `management/endpoints.py`: create/PATCH/DELETE perform their store change inside `scheduler.endpoint_write(...)` (`deleted=True` for DELETE).
- `__main__.serve()`: builds state with `EmulatorState.create`, calls `scheduler.start()`, runs both servers as `EmulatorServer`, and follows the Concurrency contract's shutdown rule.
- The status route increments the job's `statusReads`.
- Registry: `Feature` gains `assumed: bool = False`; `render_matrix` shows `supported (assumed)` for those rows and a footnote linking "Probed rules". Flip `jobs.run`, `jobs.runsync`, `jobs.status`, `jobs.cancel`, `jobs.retry`, `jobs.purge-queue`, `jobs.health` to `supported` with `fixture_steps`: `jobs.run` → `run_status_lifecycle:run sleep 5`, `fail_status:run mode fail`; `jobs.runsync` → `retry_completed:runsync echo`, `runsync_wait_expiry:runsync sleep 10 wait 2000`; `jobs.status` → `run_status_lifecycle:lifecycle status 2 COMPLETED`, `missing_job_status:status of unknown job`; `jobs.cancel` → `cancel_in_progress:cancel`, `cancel_completed:cancel completed job`; `jobs.retry` → `retry_completed:retry completed job`; `jobs.purge-queue` → `purge_queue:purge-queue`; `jobs.health` → `health_shape:health`, `job_auth_forms:health with bare key`. Mark `jobs.retry` `assumed=True` (only rejection is fixtured). Add `jobs.policy.executionTimeout` (supported, `assumed=True`, no steps), `jobs.policy.ttl` (supported, `assumed=True` for started jobs, `ttl_expiry_in_queue:status after ttl`) and `jobs.retention` (supported, `assumed=True` for `/run`, `runsync_retention:status after 70 s`).

- [ ] **Step 1: Tests** (`tests/jobs/test_routes.py`; `TestClient` over `EmulatorState.create(EmulatorConfig(clock="manual"), spec)`; an endpoint created through the management API with `workers.max` 1):
  - `test_run_status_shapes` — `/run` 200 exactly `{id, status: IN_QUEUE}`; status 200 `application/json`.
  - `test_bare_key_and_bearer_accepted_none_401`; `test_management_still_bearer_only` (bare key on `/v2/templates` → 401).
  - `test_paused_endpoint_409_before_validation` — PATCH `workers.max` 0; `/run` with an 11 MiB body and with `[]` → 409, `code == "ENDPOINT_PAUSED"`, title `Conflict`.
  - `test_unknown_endpoint_404`; `test_run_oversized_400` (10 MiB + 1 → 400; a valid body of exactly 10 MiB → 200); `test_runsync_limit_is_20_mib`.
  - `test_run_without_input_accepted`; `test_unknown_top_level_field_warns`.
  - `test_policy_validation_400` (`policy: null`, `policy: []`, `executionTimeout` 4999, `true`, `5000.0`, `"5000"`, `ttl` 9999 → 400).
  - `test_job_field_gates` — `webhook`, `s3Config`, `policy.lowPriority`: strict → 501 `emulator_unsupported`; `strict=False` → 200 and `X-Emulator-Warning`.
  - `test_non_finite_numbers_rejected` (Review Focus 5).
  - `test_runsync_completes_within_wait` and `test_runsync_wait_expiry` — send on a worker thread; wait (≤ 5 s wall) until `scheduler.pending_waiters() == 1`; `advance`; join. `wait=999` and `wait=570001` → 400.
  - `test_runsync_returns_404_when_endpoint_deleted_while_waiting` (Review Focus 2).
  - `test_runsync_client_disconnect_drops_waiter` — real uvicorn server on a free loopback port in a thread; an httpx client sends `/runsync` with a 0.5 s client timeout; `pending_waiters()` returns to 0 within 2 s wall without any advance; the job still completes after `advance`.
  - `test_shutdown_answers_pending_runsync_503` — `serve()` in a thread, a pending manual-clock `/runsync`, then `handle_exit(signal.SIGTERM, None)` on the API server: the request gets 503 and both servers exit within 10 s.
  - `test_unknown_job_400_gone_404`; `test_cancel_and_retry_routes`; `test_purge_queue_body`; `test_health_body` (exact keys).
  - `test_lowering_and_raising_workers_max` (Review Focus 4, via PATCH).
  - `test_endpoint_update_affects_next_job` (PATCH `timeout` 5000 → next job with `executionMs 10000` ends `TIMED_OUT`).
  - `test_stream_and_status_sync_still_501`.
  - In `tests/management/test_endpoints.py`, `test_request_url_reaches_emulator` now follows the returned `health` and `run` URLs and asserts 200 with the job shapes.
- [ ] **Step 2:** Run → FAIL. **Step 3:** Implement. **Step 4:** Full suite passes, including the unchanged management fixture replay. **Step 5:** `uv run python scripts/render_matrix.py`; README: Status ("The job API works for queue endpoints; see the matrix"), the `EMULATOR_CLOCK` row ("`manual`: time moves only via the control API's `clock/advance`"). **Step 6:** Commit `feat: serve the job API for queue endpoints`.

### Task 6: Control API

**Files:**
- Create: `src/serverless_emulator/control/__init__.py`, `control/routes.py`
- Modify: `app.py` (`create_control_app` includes the router; keep `/_emulator/v1/health`), `README.md` ("Control API" section)
- Test: `tests/control/test_control.py`

**Interfaces** (under `/_emulator/v1`; control-token dependency unchanged; unknown endpoint or job id → 404 problem; invalid body → 422). Behavior routes need `state.behaviors` to be a `ScriptedBehaviors`; otherwise 409.
- `PUT /endpoints/{id}/default-behavior` body `Behavior` → 200 the behavior.
- `POST /endpoints/{id}/behaviors` body non-empty `list[Behavior]` → 200 `{"queued": n}`.
- `POST /jobs/{job_id}/retry-behavior` body `Behavior` → 200 the behavior, via `scheduler.set_retry_behavior` (unknown or removed job → 404).
- `GET /endpoints/{id}/jobs` → 200 `{"jobs": scheduler.snapshot(id)}`.
- `GET /clock` → `{"mode": "manual" | "real", "nowMs": int, "pendingRunsync": int}`. `pendingRunsync` lets a test wait until a `/runsync` it sent is registered before advancing.
- `POST /clock/advance` body `{"ms": StrictInt ≥ 0}` → 200 `{"nowMs": int}` after settling; 409 on a real clock.
- `POST /reset` → 204: store and scheduler reset in one locked block.

- [ ] **Step 1: Tests:** `test_default_behavior_applies_to_new_jobs`; `test_queued_behaviors_bind_in_submission_order`; `test_retry_behavior_for_specific_job` (FAILED, then COMPLETED on retry); `test_jobs_listing` (request, history, attempt, removal; `s3Config` redacted with strict off); `test_clock_get_and_advance` (including `pendingRunsync` going 1 → 0 around a runsync); `test_clock_advance_rejects_bad_ms` (−1, 1.5, true, "10", missing → 422); `test_advance_on_real_clock_409`; `test_reset_clears_everything`; `test_unknown_ids_404`; `test_control_token_required_when_set`; `test_control_routes_not_on_api_port`; `test_behavior_routes_reject_non_finite` (raw bodies with `NaN`, `Infinity`, `1e400` in `output` on the default, list and retry routes → 422, and no behavior is stored).
- [ ] **Step 2:** Run → FAIL. **Step 3:** Implement. **Step 4:** Pass. **Step 5:** Commit `feat: add control API for behaviors, jobs, clock and reset`.

### Task 7: Offline job conformance

**Files:**
- Create: `conformance/handler_behaviors.py`
- Modify: `conformance/run.py` (`run_scenario` gains `clock: Callable[[], float] = time.monotonic`, passed to both `Recorder` and `ScenarioContext`; defaults unchanged for live runs), `conformance/compare.py` (`replay_jobs`, `compare_jobs`, `ClockedTarget`), `tests/conformance/test_fixtures.py`, `conformance/README.md`

**Interfaces:**
- `HandlerBehaviors` (a `BehaviorSelector`) mirroring `conformance/handler/handler.py`; every behavior has `queueDelayMs` 0:
  - input missing, `mode` `fail`, or unknown mode → `FAILED`, `executionMs` 1 (so the first poll sees `IN_PROGRESS`, as in `fail_status`), error `"conformance failure"` for `fail`;
  - `sleep` → `executionMs = round(seconds × 1000)`, output `{"value": value}`;
  - `echo` (default) → `executionMs` 0, output `{"value": value}`.
- `replay_jobs(name: str, spec: Spec) -> ScenarioResult`: state from `EmulatorState.create(EmulatorConfig(clock="manual"), spec, behaviors=HandlerBehaviors())`; `run_scenario(..., sleep=lambda s: scheduler.advance(round(s * 1000)), clock=lambda: scheduler.now_ms() / 1000)` through a `ClockedTarget`.
- `ClockedTarget` (wraps `EmulatorTarget`): every request whose parsed path does not end in `/runsync` goes straight through at fixed virtual time. A runsync is sent on a worker thread; then, within a 10 s wall bound: if the thread has finished, stop; if `pending_waiters() > 0`, `advance(next_due_ms() - now_ms())`; otherwise join the thread for 5 ms and loop. An instant job may register and resolve its waiter in one critical section, so a finished thread with no waiter ever seen is normal. Never advance after the thread finishes; re-raise its exception.
- `compare_jobs(expected, actual) -> list[str]`: `compare` with `_droppedKeys` removed from every body on both sides.
- Exemptions in `tests/conformance/test_fixtures.py`, each with its reason:
  - `JOB_SCENARIO_EXEMPT = {"execution_timeout_then_retry", "endpoint_timeout_precedence"}` — the live API enforced no 5 s timeout on a 10 s job; the emulator enforces the assumed rule. Task 11 re-records these scenarios.
  - `JOB_STEP_EXEMPT = {"run_without_input:runsync without input"}` — live answered `IN_PROGRESS` after a cold start; the emulator has none.
  - `ASSUMED_UNFIXTURED = {"jobs.policy.executionTimeout"}`.

- [ ] **Step 1: Tests:** `test_job_fixtures_match_emulator` over every job fixture not in `JOB_SCENARIO_EXEMPT`, exempt steps removed from both sides; `test_supported_features_have_fixture_steps` extended to `jobs` rows; `test_exemptions_are_live` (every exempt scenario and step exists in `fixtures/`).
- [ ] **Step 2:** Run → FAIL. **Step 3:** Implement. Fix divergences in the emulator, not by adding exemptions (a new exemption needs Brian's OK). **Step 4:** Pass; run `uv run pytest tests/conformance -k job -q` five separate times with no failure (flake check); the whole suite runs in < 30 s. **Step 5:** Update `conformance/README.md` (job replay, the exemptions). **Step 6:** Commit `test: replay job fixtures against the emulator offline`.

### Task 8: Testcontainers module

**Files:**
- Create: `clients/python/pyproject.toml`, `clients/python/README.md`, `clients/python/src/testcontainers_runpod_serverless/{__init__.py,container.py,control.py}`, `clients/python/tests/test_container.py`
- Modify: root `pyproject.toml`, `uv.lock`, `Dockerfile` (only if the workspace requires it)

**Packaging:** `clients/python/pyproject.toml`: name `testcontainers-runpod-serverless`, version `0.1.0`, MIT, `requires-python >=3.12`, deps `testcontainers>=4`, `httpx`; optional extra `sdk = ["runpod>=2.4"]`; hatchling with `packages = ["src/testcontainers_runpod_serverless"]`. Root: `[tool.uv.workspace] members = ["clients/python"]`; dev group gains `testcontainers-runpod-serverless[sdk]` with `[tool.uv.sources] testcontainers-runpod-serverless = { workspace = true }`, and `runpod==2.4.1`. The emulator image must not contain `testcontainers` or `runpod`.

**Interfaces:**
- `DEFAULT_IMAGE = "ghcr.io/briandconnelly/serverless-emulator:0.1.0"`; env `SERVERLESS_EMULATOR_IMAGE` overrides it.
- `class EmulatorControl(base_url: str, token: str)`: `set_default_behavior(endpoint_id: str, behavior: dict) -> None`, `queue_behaviors(endpoint_id: str, behaviors: list[dict]) -> None`, `set_retry_behavior(job_id: str, behavior: dict) -> None`, `advance(ms: int) -> int`, `now() -> int`, `pending_runsync() -> int`, `jobs(endpoint_id: str) -> list[dict]`, `reset() -> None`. Sends `X-Emulator-Control-Token` on every call. Non-2xx → `EmulatorControlError(status: int, problem: dict)`.
- `class RunpodServerlessEmulator(DockerContainer)`: `__init__(image: str | None = None, *, api_key: str = "test-key", clock: Literal["manual", "real"] = "manual", strict: bool = True, control_token: str | None = None, **kwargs)`. A `None` token becomes `secrets.token_urlsafe(16)`; an empty string raises `ValueError`. The token is always passed as `EMULATOR_CONTROL_TOKEN`. Port 8000 is published normally; port 8001 is published to host `127.0.0.1` only, on a Docker-assigned port. Properties `api_key`, `management_url` (`http://<host>:<mapped 8000>`), `jobs_url` (`management_url + "/v2"`), `control_url`, `control: EmulatorControl`. `start()` waits for `GET control_url/_emulator/v1/health` → 200 with the token (30 s cap). README: with a remote Docker host, the control port is unreachable by design.
- `configure_sdk() -> None`: sets `RUNPOD_API_KEY`, `RUNPOD_API_BASE_URL=management_url`, `RUNPOD_ENDPOINT_BASE_URL=jobs_url` in `os.environ` and, importing `runpod` lazily (clear `ImportError` naming the `sdk` extra), `runpod.api_key` and `runpod.endpoint_url_base`. Docstring and README: call it before constructing any `runpod.Endpoint`; existing clients keep their old URL.

- [ ] **Step 1: Tests** (module-level skip with a clear reason unless `SERVERLESS_EMULATOR_IMAGE` is set and Docker is reachable; a fixture restores `os.environ` and `runpod` globals): `test_starts_and_reports_urls`; `test_control_port_bound_to_loopback` (inspect the container's port bindings: 8001 → `127.0.0.1`); `test_configure_sdk_after_import` (`import runpod` first, then `configure_sdk()`, then a real `runpod.Endpoint(id).health()` reaches the emulator); `test_control_round_trip` (create an endpoint via httpx, queue a `FAILED` behavior, run, status `FAILED`, `jobs()` shows it, `reset()` empties it); `test_control_requires_token` (a raw httpx call without the token → 401); `test_empty_control_token_rejected`; `test_control_error_raises`.
- [ ] **Step 2:** `docker build -t serverless-emulator:dev .` then `SERVERLESS_EMULATOR_IMAGE=serverless-emulator:dev uv run pytest clients/python/tests -v` → FAIL. **Step 3:** Implement. **Step 4:** Pass. Also: `uv sync --locked` succeeds, `uv build --package testcontainers-runpod-serverless` builds a wheel, `docker build` succeeds, and `docker run --rm serverless-emulator:dev python -c "import testcontainers"` fails with `ModuleNotFoundError` (same for `runpod`). **Step 5:** Commit `feat: add Python Testcontainers module`.

### Task 9: SDK smoke test

**Files:**
- Create: `tests/sdk/__init__.py`, `tests/sdk/smoke_script.py`, `tests/sdk/test_sdk_smoke.py`

**Interfaces:**
- `smoke_script.py` is one self-contained file (the guard is inline) run as `[sys.executable, "-I", path, mode]` with a controlled `env`: only `PATH`, `HOME`, `RUNPOD_API_KEY=dummy`, `RUNPOD_API_BASE_URL`, `RUNPOD_ENDPOINT_BASE_URL`, `CONTROL_URL`, `CONTROL_TOKEN` (no proxy variables, no other `RUNPOD_*`). Before `import runpod` it patches `socket.getaddrinfo` and `socket.socket.connect` so any destination other than the emulator's host and ports raises `ConnectionRefusedError` and is recorded; it prints the record and exits non-zero if the record is non-empty.
- Mode `smoke` (exact SDK 2.4.1 calls; check each against the installed package before relying on it):
  1. `runpod.create_template(name=..., image_name="example/image:1", is_serverless=True)`; `runpod.create_endpoint(name=..., template_id=..., gpu_ids=..., workers_max=1)`.
  2. Queue a behavior with `executionMs 3000`; `job = runpod.Endpoint(id).run({"input": {...}})`; start `job.output(timeout=10)` on a thread; wait (≤ 5 s wall) until the control snapshot shows `statusReads ≥ 1` for the job (the SDK has seen a non-terminal status); `advance(3000)`; the thread returns the scripted output.
  3. `run_sync` fallback: queue a behavior with `executionMs 120000`; call `run_sync({"input": {...}}, timeout=30)` on a thread; wait until `pendingRunsync == 1`; `advance(90000)` (the default `wait`), so `/runsync` answers `IN_PROGRESS`; wait until `statusReads ≥ 1`; `advance(30000)`; the thread returns the output.
  4. A queued `FAILED` behavior, and `Endpoint.run({"input": {...}, "policy": {"executionTimeout": 5000}})` with an `executionMs 10000` behavior: `output()` after `advance` raises `runpod.error.JobError` with `status` `FAILED` and `TIMED_OUT`.
  5. `runpod.api.rest.run_rest_request("GET", "/v2/serverless/doesnotexist")` raises `runpod.error.QueryError` with `status_code == 404`.
- Modes `leak-jobs` (no `RUNPOD_ENDPOINT_BASE_URL`; `runpod.Endpoint("x").health()`) and `leak-management` (no `RUNPOD_API_BASE_URL`; `runpod.create_template(...)`): must exit non-zero with `api.runpod.ai` and `api.runpod.io` respectively in the record.
- `test_sdk_smoke.py` starts the emulator in-process (two uvicorn servers on free loopback ports in a background thread, `EmulatorConfig(clock="manual", control_token=...)`), runs the script with a 60 s subprocess timeout, and shuts the servers down (≤ 10 s).

- [ ] **Step 1: Tests:** `test_sdk_reaches_only_the_emulator` (mode `smoke`, returncode 0); `test_guard_catches_production_job_calls` and `test_guard_catches_production_management_calls` — the positive controls proving the guard can fail.
- [ ] **Step 2:** Run → FAIL. **Step 3:** Implement. If an SDK call needs an emulator change, make it in the owning module with a test there. **Step 4:** Pass. **Step 5:** Commit `test: prove the runpod SDK reaches only the emulator`.

### Task 10: Example suite, CI and README

**Files:**
- Create: `examples/sample_app/sample_app.py`, `examples/sample_app/test_sample_app.py`, `examples/sample_app/README.md`
- Modify: `.github/workflows/ci.yml` (the `docker` job, after the build: `uv sync`, then `SERVERLESS_EMULATOR_IMAGE=serverless-emulator:ci uv run pytest clients/python/tests examples -v`), `README.md` (Python quickstart with the module; curl quickstart with `-p 127.0.0.1:8001:8001` for control and the control token; Status), `clients/python/README.md`

**Interfaces** (`sample_app.py`, SDK 2.4.1 calls):
- `deploy(name: str, *, workers_max: int = 1) -> str` — `create_template(..., is_serverless=True)` then `create_endpoint(..., workers_max=workers_max)`; returns the endpoint id.
- `set_timeout(endpoint_id: str, timeout_ms: int) -> None` — `run_rest_request("PATCH", f"/v2/serverless/{endpoint_id}", json={"timeout": timeout_ms})`.
- `submit(endpoint_id: str, text: str) -> runpod.endpoint.Job`; `summarize(endpoint_id: str, text: str, timeout_s: int = 30) -> dict` (`run_sync`).
- `test_sample_app.py`: one session-scoped `RunpodServerlessEmulator` (`configure_sdk()` in the fixture, before any client is built), a fresh endpoint per test, the manual clock, `reset()` only at session teardown, no sleeps. Tests: `test_fail_then_succeed_retry`; `test_timeout`; `test_cancel_in_progress`; `test_management_update_affects_later_job`; `test_runsync_with_manual_clock` (uses `pending_runsync()`).

- [ ] **Step 1:** Write the tests. **Step 2:** Run against a local image → FAIL. **Step 3:** Implement `sample_app.py`. **Step 4:** Pass, total < 60 s (`--durations=0`). **Step 5:** Update README and CI. **Step 6:** Full local gate: `uv run pytest`, ruff, ty, `docker build`, the docker-dependent suites. **Step 7:** Commit `feat: add example suite and run container tests in CI` (touches `.github/workflows/`; Brian pushes).

### Task 11 (Brian-gated): re-probe, then publish the image

Ask Brian before each step; he may skip either. The re-probe comes first so the published image carries its result.

- [ ] **Step 1: Re-probe** (Brian supplies `RUNPOD_API_KEY` in the session env; never written anywhere). Rework `execution_timeout_then_retry` and `endpoint_timeout_precedence`, keeping their names so promotion replaces the old fixtures:
  - enforcement: a `sleep 60` job against endpoint `timeout` 10 000 alone, and against `policy.executionTimeout` 10 000 alone (endpoint 0);
  - precedence: a `sleep 20` job with endpoint 10 000 / policy 30 000, and with endpoint 30 000 / policy 10 000 — the job finishes only under the larger limit, so the terminal status names the winner;
  - retry: after a `TIMED_OUT`, `POST /retry` with no body (the original input is requeued) and follow it, recording `delayTime`/`executionTime` per attempt;
  - ttl on a started job: `policy.ttl` 20 000 on a `sleep 60` job on a warm worker; a checkpoint requires `IN_PROGRESS` before 20 s (otherwise the trial is recorded inconclusive); status at 30 s.
  Run them with `endpoint_name_reserved`. Review the raw fixtures with Brian, then promote.
- [ ] **Step 2:** Update "Probed rules" from the new fixtures. Then either remove the `JOB_SCENARIO_EXEMPT` entries (behavior as assumed) or change the scheduler's timeout/ttl rules and their tests to what was observed, and say which in the design. Drop the `endpoint-name-reserved` exemption and fill its `fixture_steps`; drop `assumed` from rows the fixtures now cover. Full local gate passes.
- [ ] **Step 3:** Leftover check via the management API: no `conformance-*` endpoints or templates remain. Commit `test: re-probe execution timeouts, ttl and reserved endpoint names`.
- [ ] **Step 4: Publish** `ghcr.io/briandconnelly/serverless-emulator:0.1.0` (`linux/amd64` and `linux/arm64`) from the commit after Step 3 (or after Task 10 if Brian skipped the probe), once Brian has run `docker login ghcr.io` himself in a separate terminal; he makes the package public. Verify with an anonymous manifest inspect.

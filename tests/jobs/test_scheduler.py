import asyncio
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

import pytest

from serverless_emulator.clock import ManualClock, RealClock
from serverless_emulator.jobs import scheduler as scheduler_module
from serverless_emulator.jobs.behaviors import ScriptedBehaviors
from serverless_emulator.jobs.model import Behavior
from serverless_emulator.jobs.scheduler import (
    TIMED_OUT_SLOT_HOLD_MS,
    ClockNotManual,
    EmulatorShuttingDown,
    EndpointGone,
    EndpointPaused,
    JobGone,
    JobUnknown,
    NotRetryable,
    Scheduler,
)
from serverless_emulator.store import Store

THREAD_BOUND_S = 10


@dataclass
class Env:
    scheduler: Scheduler
    store: Store
    clock: ManualClock
    behaviors: ScriptedBehaviors


def make_env(
    *, workers_min: int = 0, workers_max: int = 1, timeout: int = 0, behaviors=None
) -> Env:
    store = Store()
    store.add(
        "endpoints", "e1", {"workers": {"min": workers_min, "max": workers_max}, "timeout": timeout}
    )
    clock = ManualClock()
    behaviors = behaviors or ScriptedBehaviors()
    return Env(Scheduler(clock, store, behaviors), store, clock, behaviors)


@pytest.fixture
def env() -> Env:
    return make_env()


def set_endpoint(store: Store, endpoint_id: str, **changes: object) -> Callable[[], None]:
    """An `apply` for `endpoint_write` that changes `workers.*` or top-level keys."""

    def apply() -> None:
        record = store.endpoints[endpoint_id]
        for key, value in changes.items():
            if key in ("min", "max"):
                record["workers"][key] = value
            else:
                record[key] = value

    return apply


def run_threads(*targets: Callable[[], None]) -> None:
    """Run each target on its own thread, join with a wall bound, re-raise any error."""
    errors: list[BaseException] = []

    def wrap(target: Callable[[], None]) -> Callable[[], None]:
        def run() -> None:
            try:
                target()
            except BaseException as exc:  # re-raised below in the test thread
                errors.append(exc)

        return run

    threads = [threading.Thread(target=wrap(t)) for t in targets]
    for thread in threads:
        thread.start()
    deadline = time.monotonic() + THREAD_BOUND_S
    for thread in threads:
        thread.join(max(0.0, deadline - time.monotonic()))
    assert not any(thread.is_alive() for thread in threads), "thread did not finish in time"
    if errors:
        raise errors[0]


def status_of(env: Env, job_id: str) -> str:
    return env.scheduler.status("e1", job_id)["status"]


# --- lifecycle -------------------------------------------------------------------------


def test_default_behavior_completes_on_submit(env: Env) -> None:
    submitted = env.scheduler.submit("e1", {"input": {"a": 1}}, sync=False)
    job_id = submitted["id"]
    assert submitted == {"id": job_id, "status": "IN_QUEUE"}
    assert job_id.endswith("-u1")
    assert env.scheduler.status("e1", job_id) == {
        "id": job_id,
        "status": "COMPLETED",
        "delayTime": 0,
        "executionTime": 0,
        "output": {"a": 1},
    }


def test_lifecycle_with_scripted_delays(env: Env) -> None:
    env.behaviors.queue("e1", [Behavior(queueDelayMs=1000, executionMs=2000, output="x")])
    job_id = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    assert env.scheduler.next_due_ms() == 1000
    env.scheduler.advance(999)
    assert env.scheduler.status("e1", job_id) == {"id": job_id, "status": "IN_QUEUE"}
    env.scheduler.advance(1)
    assert env.scheduler.status("e1", job_id) == {
        "id": job_id,
        "status": "IN_PROGRESS",
        "delayTime": 1000,
    }
    env.scheduler.advance(1999)
    assert status_of(env, job_id) == "IN_PROGRESS"
    env.scheduler.advance(1)
    assert env.scheduler.status("e1", job_id) == {
        "id": job_id,
        "status": "COMPLETED",
        "delayTime": 1000,
        "executionTime": 2000,
        "output": "x",
    }
    assert env.scheduler.now_ms() == 3000


def test_slots_fifo(env: Env) -> None:
    env.behaviors.set_default("e1", Behavior(executionMs=1000))
    first, second, third = (
        env.scheduler.submit("e1", {"input": n}, sync=False)["id"] for n in range(3)
    )
    assert [status_of(env, j) for j in (first, second, third)] == [
        "IN_PROGRESS",
        "IN_QUEUE",
        "IN_QUEUE",
    ]
    env.scheduler.advance(1000)
    assert status_of(env, first) == "COMPLETED"
    assert env.scheduler.status("e1", second)["delayTime"] == 1000
    assert status_of(env, third) == "IN_QUEUE"
    env.scheduler.advance(1000)
    assert status_of(env, second) == "COMPLETED"
    assert env.scheduler.status("e1", third) == {
        "id": third,
        "status": "IN_PROGRESS",
        "delayTime": 2000,
    }


def test_failed_shows_the_scripted_error(env: Env) -> None:
    env.behaviors.queue("e1", [Behavior(outcome="FAILED", error="boom", executionMs=10)])
    job_id = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    env.scheduler.advance(10)
    assert env.scheduler.status("e1", job_id) == {
        "id": job_id,
        "status": "FAILED",
        "delayTime": 0,
        "executionTime": 10,
        "error": "boom",
    }
    [record] = env.scheduler.snapshot("e1")
    assert record["error"] == "boom"


@pytest.mark.parametrize(
    ("endpoint_timeout", "policy", "expected_ms"),
    [
        (20_000, {"executionTimeout": 5000}, 5000),
        (5000, None, 5000),
        (0, None, 600_000),
    ],
)
def test_timeout_policy_then_endpoint_then_default(
    endpoint_timeout: int, policy: dict | None, expected_ms: int
) -> None:
    env = make_env(timeout=endpoint_timeout)
    env.behaviors.queue("e1", [Behavior(executionMs=700_000)])
    body: dict = {"input": 1}
    if policy is not None:
        body["policy"] = policy
    job_id = env.scheduler.submit("e1", body, sync=False)["id"]
    env.scheduler.advance(expected_ms - 1)
    assert status_of(env, job_id) == "IN_PROGRESS"
    env.scheduler.advance(1)
    # Live, a timed-out job ends FAILED, never TIMED_OUT (design, "Probed rules").
    assert env.scheduler.status("e1", job_id) == {
        "id": job_id,
        "status": "FAILED",
        "delayTime": 0,
        "executionTime": expected_ms,
        "error": "job failed",
    }
    assert env.scheduler.health("e1")["jobs"]["failed"] == 1


def test_timed_out_handler_holds_the_slot_until_its_execution_ends() -> None:
    env = make_env(timeout=5000)
    env.behaviors.queue("e1", [Behavior(executionMs=12_000), Behavior(output="next")])
    timed = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    env.scheduler.advance(5000)
    assert env.scheduler.status("e1", timed)["status"] == "FAILED"
    queued = env.scheduler.submit("e1", {"input": 2}, sync=False)["id"]
    assert env.scheduler.health("e1")["jobs"]["inProgress"] == 0
    assert env.scheduler.health("e1")["workers"] == {"idle": 0, "running": 1}
    env.scheduler.advance(6999)
    assert env.scheduler.status("e1", queued) == {"id": queued, "status": "IN_QUEUE"}
    env.scheduler.advance(1)
    assert env.scheduler.status("e1", queued) == {
        "id": queued,
        "status": "COMPLETED",
        "delayTime": 7000,
        "executionTime": 0,
        "output": "next",
    }
    assert env.scheduler.health("e1")["workers"] == {"idle": 0, "running": 0}
    assert env.scheduler.status("e1", timed)["status"] == "FAILED"  # unchanged by its FINISH


def test_held_slot_is_released_at_most_25_s_after_the_timeout() -> None:
    env = make_env(timeout=5000)
    env.behaviors.queue("e1", [Behavior(executionMs=10**10), Behavior(output="next")])
    timed = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    env.scheduler.advance(5000)
    queued = env.scheduler.submit("e1", {"input": 2}, sync=False)["id"]
    env.scheduler.advance(TIMED_OUT_SLOT_HOLD_MS - 1)
    assert env.scheduler.status("e1", queued) == {"id": queued, "status": "IN_QUEUE"}
    env.scheduler.advance(1)
    assert env.scheduler.status("e1", queued)["status"] == "COMPLETED"
    assert env.scheduler.status("e1", queued)["delayTime"] == TIMED_OUT_SLOT_HOLD_MS
    assert env.scheduler.status("e1", timed)["status"] == "FAILED"
    assert env.scheduler.health("e1")["workers"] == {"idle": 0, "running": 0}


def test_reset_during_a_hold_frees_the_slot() -> None:
    env = make_env(timeout=5000)
    env.behaviors.queue("e1", [Behavior(executionMs=60_000)])
    env.scheduler.submit("e1", {"input": 1}, sync=False)
    env.scheduler.advance(5000)
    assert env.scheduler.health("e1")["workers"]["running"] == 1
    env.scheduler.reset()
    assert env.scheduler._draining == {}
    assert env.scheduler.next_due_ms() is None  # the RELEASE timer no longer applies
    job_id = env.scheduler.submit("e1", {"input": 2}, sync=False)["id"]
    assert env.scheduler.status("e1", job_id)["status"] == "COMPLETED"


def test_held_slot_is_released_after_retention_removes_its_job(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Retention (60 s at least) cannot fire within the 25 s hold with the real constants;
    # shorten it so the job is gone while its slot is still held.
    monkeypatch.setattr(scheduler_module, "RUN_RETENTION_MS", 1000)
    env = make_env(timeout=5000)
    env.behaviors.queue("e1", [Behavior(executionMs=60_000), Behavior(output="next")])
    timed = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    env.scheduler.advance(6000)
    with pytest.raises(JobGone):
        env.scheduler.status("e1", timed)
    queued = env.scheduler.submit("e1", {"input": 2}, sync=False)["id"]
    assert env.scheduler.health("e1")["workers"]["running"] == 1
    env.scheduler.advance(TIMED_OUT_SLOT_HOLD_MS - 1000)
    assert env.scheduler.status("e1", queued)["status"] == "COMPLETED"
    assert env.scheduler.health("e1")["workers"]["running"] == 0


def test_held_slot_is_dropped_with_its_endpoint() -> None:
    env = make_env(timeout=5000)
    env.behaviors.queue("e1", [Behavior(executionMs=12_000)])
    env.scheduler.submit("e1", {"input": 1}, sync=False)
    env.scheduler.advance(5000)
    env.scheduler.endpoint_write("e1", lambda: env.store.remove("endpoints", "e1"), deleted=True)
    assert env.scheduler._draining == {}
    assert env.scheduler.next_due_ms() is None  # its FINISH timer no longer applies


def test_completion_beats_timeout_at_same_instant(env: Env) -> None:
    env.behaviors.queue("e1", [Behavior(executionMs=5000, output="done")])
    body = {"input": 1, "policy": {"executionTimeout": 5000}}
    job_id = env.scheduler.submit("e1", body, sync=False)["id"]
    env.scheduler.advance(5000)
    assert env.scheduler.status("e1", job_id)["status"] == "COMPLETED"


# --- cancel ----------------------------------------------------------------------------


def test_cancel_wins_at_same_instant(env: Env) -> None:
    env.behaviors.queue("e1", [Behavior(executionMs=1000)])
    job_id = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    env.clock.set_ms(1000)
    assert env.scheduler.cancel("e1", job_id) == {
        "id": job_id,
        "status": "CANCELLED",
        "delayTime": 0,
        "executionTime": 1000,
    }
    assert status_of(env, job_id) == "CANCELLED"
    assert env.scheduler.health("e1")["jobs"]["completed"] == 0


def test_cancel_terminal_is_noop(env: Env) -> None:
    job_id = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    assert env.scheduler.cancel("e1", job_id) == {"status": "COMPLETED"}
    assert status_of(env, job_id) == "COMPLETED"


def test_cancel_queued_has_no_times(env: Env) -> None:
    env.behaviors.queue("e1", [Behavior(executionMs=1000)])
    running = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    queued = env.scheduler.submit("e1", {"input": 2}, sync=False)["id"]
    assert env.scheduler.cancel("e1", queued) == {"id": queued, "status": "CANCELLED"}
    env.scheduler.advance(1000)
    assert status_of(env, running) == "COMPLETED"
    assert env.scheduler.status("e1", queued) == {"id": queued, "status": "CANCELLED"}


# --- retry -----------------------------------------------------------------------------


def test_retry_only_failed_or_timed_out() -> None:
    env = make_env()
    completed = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    with pytest.raises(NotRetryable):
        env.scheduler.retry("e1", completed)

    env.behaviors.queue(
        "e1",
        [
            Behavior(outcome="FAILED", error="first", output="partial"),
            Behavior(queueDelayMs=100, executionMs=100, output="ok"),
        ],
    )
    failed = env.scheduler.submit("e1", {"input": 2}, sync=False)["id"]
    assert status_of(env, failed) == "FAILED"
    assert env.scheduler.retry("e1", failed) == {"id": failed, "status": "IN_QUEUE"}
    assert env.scheduler.status("e1", failed) == {"id": failed, "status": "IN_QUEUE"}
    record = next(r for r in env.scheduler.snapshot("e1") if r["id"] == failed)
    assert (record["attempt"], record["output"], record["error"]) == (2, None, None)
    assert record["behavior"]["output"] == "ok"
    assert env.scheduler.health("e1")["jobs"]["retried"] == 1
    env.scheduler.advance(200)
    assert env.scheduler.status("e1", failed) == {
        "id": failed,
        "status": "COMPLETED",
        "delayTime": 100,
        "executionTime": 100,
        "output": "ok",
    }

    timed = make_env(timeout=5000)
    timed.behaviors.queue("e1", [Behavior(executionMs=10_000), Behavior(output="fine")])
    job_id = timed.scheduler.submit("e1", {"input": 3}, sync=False)["id"]
    timed.scheduler.advance(5000)
    assert status_of(timed, job_id) == "FAILED"  # the timeout
    timed.scheduler.retry("e1", job_id)
    timed.scheduler.advance(5000)  # the timed-out attempt's handler frees the slot
    assert timed.scheduler.status("e1", job_id)["output"] == "fine"


def test_retry_delay_counts_from_the_original_submission() -> None:
    # Live: the retried attempt's delayTime ran from the original submission, and it got a
    # fresh execution timeout (design, "Probed rules").
    env = make_env(timeout=5000)
    env.behaviors.queue("e1", [Behavior(executionMs=60_000), Behavior(executionMs=60_000)])
    job_id = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    env.scheduler.advance(5000)
    assert env.scheduler.status("e1", job_id) == {
        "id": job_id,
        "status": "FAILED",
        "delayTime": 0,
        "executionTime": 5000,
        "error": "job failed",
    }
    env.scheduler.advance(1000)
    assert env.scheduler.retry("e1", job_id) == {"id": job_id, "status": "IN_QUEUE"}
    env.scheduler.advance(23_999)
    assert env.scheduler.status("e1", job_id) == {"id": job_id, "status": "IN_QUEUE"}
    env.scheduler.advance(1)  # the first attempt's slot is released 25 000 after its timeout
    assert env.scheduler.status("e1", job_id) == {
        "id": job_id,
        "status": "IN_PROGRESS",
        "delayTime": 30_000,
    }
    env.scheduler.advance(5000)
    assert env.scheduler.status("e1", job_id) == {
        "id": job_id,
        "status": "FAILED",
        "delayTime": 30_000,
        "executionTime": 5000,
        "error": "job failed",
    }


def test_retry_behavior_override_used_once(env: Env) -> None:
    env.behaviors.queue("e1", [Behavior(outcome="FAILED"), Behavior(outcome="FAILED")])
    job_id = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    env.scheduler.set_retry_behavior(job_id, Behavior(outcome="FAILED", error="override"))
    env.scheduler.retry("e1", job_id)
    assert env.scheduler.snapshot("e1")[0]["error"] == "override"
    env.scheduler.retry("e1", job_id)  # the override was used; the queue supplies this one
    assert env.scheduler.snapshot("e1")[0]["error"] is None
    assert env.scheduler.snapshot("e1")[0]["attempt"] == 3


def test_retry_uses_current_endpoint_timeout(env: Env) -> None:
    env.behaviors.queue("e1", [Behavior(outcome="FAILED"), Behavior(executionMs=10_000)])
    job_id = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    assert status_of(env, job_id) == "FAILED"
    env.scheduler.endpoint_write("e1", set_endpoint(env.store, "e1", timeout=5000))
    env.scheduler.retry("e1", job_id)
    env.scheduler.advance(4999)
    assert status_of(env, job_id) == "IN_PROGRESS"
    env.scheduler.advance(1)
    assert env.scheduler.status("e1", job_id) == {
        "id": job_id,
        "status": "FAILED",
        "delayTime": 0,
        "executionTime": 5000,
        "error": "job failed",
    }


# --- ttl, retention, endpoint writes ---------------------------------------------------


def test_ttl_removes_queued_and_running_jobs() -> None:
    env = make_env()
    env.behaviors.queue("e1", [Behavior(executionMs=60_000)])
    env.scheduler.submit("e1", {"input": 1}, sync=False)
    queued = env.scheduler.submit("e1", {"input": 2, "policy": {"ttl": 10_000}}, sync=False)["id"]
    env.scheduler.advance(9999)
    assert status_of(env, queued) == "IN_QUEUE"
    env.scheduler.advance(1)
    with pytest.raises(JobGone):
        env.scheduler.status("e1", queued)
    record = next(r for r in env.scheduler.snapshot("e1") if r["id"] == queued)
    assert record["removed"] == {"atMs": 10_000, "reason": "ttl"}

    env = make_env()
    env.behaviors.queue("e1", [Behavior(executionMs=60_000), Behavior(executionMs=1000)])
    running = env.scheduler.submit("e1", {"input": 1, "policy": {"ttl": 10_000}}, sync=False)["id"]
    waiting = env.scheduler.submit("e1", {"input": 2}, sync=False)["id"]
    env.scheduler.advance(9999)
    assert status_of(env, running) == "IN_PROGRESS"
    env.scheduler.advance(1)
    with pytest.raises(JobGone):
        env.scheduler.status("e1", running)
    assert env.scheduler.status("e1", waiting) == {
        "id": waiting,
        "status": "IN_PROGRESS",
        "delayTime": 10_000,
    }


def test_ttl_does_not_remove_finished_jobs(env: Env) -> None:
    job_id = env.scheduler.submit("e1", {"input": 1, "policy": {"ttl": 10_000}}, sync=False)["id"]
    assert status_of(env, job_id) == "COMPLETED"
    env.scheduler.advance(10_000)
    assert status_of(env, job_id) == "COMPLETED"
    env.scheduler.advance(1_800_000 - 10_000 - 1)
    assert status_of(env, job_id) == "COMPLETED"
    env.scheduler.advance(1)
    with pytest.raises(JobGone):
        env.scheduler.status("e1", job_id)
    record = env.scheduler.snapshot("e1")[0]
    assert record["removed"] == {"atMs": 1_800_000, "reason": "retention"}


def test_endpoint_write_settles_older_timers_first(env: Env) -> None:
    env.behaviors.queue("e1", [Behavior(executionMs=1000), Behavior(executionMs=1000)])
    first = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    second = env.scheduler.submit("e1", {"input": 2}, sync=False)["id"]
    env.clock.set_ms(1500)
    env.scheduler.endpoint_write("e1", set_endpoint(env.store, "e1", max=0))
    assert env.scheduler.status("e1", first)["executionTime"] == 1000
    # The claim at 1000 happened under the old record (max 1), before the write.
    assert env.scheduler.status("e1", second) == {
        "id": second,
        "status": "IN_PROGRESS",
        "delayTime": 1000,
    }


def test_endpoint_write_raising_max_claims_queued(env: Env) -> None:
    env.behaviors.set_default("e1", Behavior(executionMs=1000))
    env.scheduler.submit("e1", {"input": 1}, sync=False)
    queued = env.scheduler.submit("e1", {"input": 2}, sync=False)["id"]
    env.clock.set_ms(10)
    env.scheduler.endpoint_write("e1", set_endpoint(env.store, "e1", max=2))
    assert env.scheduler.status("e1", queued)["delayTime"] == 10


class SpyBehaviors(ScriptedBehaviors):
    def __init__(self) -> None:
        super().__init__()
        self.forgotten: list[str] = []

    def forget_endpoint(self, endpoint_id: str) -> None:
        self.forgotten.append(endpoint_id)
        super().forget_endpoint(endpoint_id)


def test_retry_override_cleared_on_delete() -> None:
    spy = SpyBehaviors()
    env = make_env(behaviors=spy)
    env.behaviors.queue("e1", [Behavior(outcome="FAILED")])
    job_id = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    env.scheduler.set_retry_behavior(job_id, Behavior(output="override"))
    env.scheduler.endpoint_write("e1", lambda: env.store.remove("endpoints", "e1"), deleted=True)
    assert spy.forgotten == ["e1"]
    # No public read shows overrides for a deleted endpoint's jobs; check the map directly.
    assert env.scheduler._retry_overrides == {}
    with pytest.raises(JobGone):
        env.scheduler.set_retry_behavior(job_id, Behavior())
    with pytest.raises(JobGone):
        env.scheduler.status("e1", job_id)
    with pytest.raises(EndpointGone):
        env.scheduler.submit("e1", {"input": 1}, sync=False)


def test_retention_run_30_min_runsync_60_s(env: Env) -> None:
    run_job = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    sync_job = env.scheduler.submit("e1", {"input": 2}, sync=True)["id"]
    env.scheduler.advance(59_999)
    assert status_of(env, sync_job) == "COMPLETED"
    env.scheduler.advance(1)
    with pytest.raises(JobGone):
        env.scheduler.status("e1", sync_job)
    assert status_of(env, run_job) == "COMPLETED"
    env.scheduler.advance(1_800_000 - 60_000 - 1)
    assert status_of(env, run_job) == "COMPLETED"
    env.scheduler.advance(1)
    with pytest.raises(JobGone):
        env.scheduler.status("e1", run_job)
    removed = {r["id"]: r["removed"] for r in env.scheduler.snapshot("e1")}
    assert removed == {
        run_job: {"atMs": 1_800_000, "reason": "retention"},
        sync_job: {"atMs": 60_000, "reason": "retention"},
    }


def test_unknown_vs_gone(env: Env) -> None:
    env.store.add("endpoints", "e2", {"workers": {"min": 0, "max": 1}, "timeout": 0})
    env.behaviors.queue("e1", [Behavior(executionMs=1000)])
    env.scheduler.submit("e1", {"input": 1}, sync=False)
    job_id = env.scheduler.submit("e1", {"input": 2}, sync=False)["id"]
    for operation in (env.scheduler.status, env.scheduler.cancel, env.scheduler.retry):
        with pytest.raises(JobUnknown):
            operation("e1", "never-issued-u1")
        with pytest.raises(JobUnknown):
            operation("e2", job_id)
    with pytest.raises(JobUnknown):
        env.scheduler.set_retry_behavior("never-issued-u1", Behavior())

    assert env.scheduler.purge("e1") == 1
    for operation in (env.scheduler.status, env.scheduler.cancel, env.scheduler.retry):
        with pytest.raises(JobGone):
            operation("e1", job_id)
    with pytest.raises(JobGone):
        env.scheduler.set_retry_behavior(job_id, Behavior())


def test_submit_rechecks_endpoint(env: Env) -> None:
    with pytest.raises(EndpointGone):
        env.scheduler.submit("missing", {"input": 1}, sync=False)
    env.scheduler.endpoint_write("e1", set_endpoint(env.store, "e1", max=0))
    with pytest.raises(EndpointPaused):
        env.scheduler.submit("e1", {"input": 1}, sync=False)
    assert env.scheduler.snapshot("e1") == []


def test_purge_removes_only_queued(env: Env) -> None:
    done = env.scheduler.submit("e1", {"input": 0}, sync=False)["id"]
    env.behaviors.queue("e1", [Behavior(executionMs=1000)])
    running = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    queued = [env.scheduler.submit("e1", {"input": n}, sync=False)["id"] for n in (2, 3)]
    assert env.scheduler.purge("e1") == 2
    assert status_of(env, done) == "COMPLETED"
    assert status_of(env, running) == "IN_PROGRESS"
    for job_id in queued:
        with pytest.raises(JobGone):
            env.scheduler.status("e1", job_id)
    assert env.scheduler.health("e1")["jobs"]["inQueue"] == 0
    assert env.scheduler.purge("e1") == 0
    env.scheduler.advance(1000)
    assert status_of(env, running) == "COMPLETED"


def test_health_counts() -> None:
    env = make_env(workers_min=2, workers_max=2)
    env.behaviors.queue(
        "e1",
        [
            Behavior(),
            Behavior(outcome="FAILED"),
            Behavior(executionMs=10_000),
            Behavior(executionMs=100_000),
        ],
    )
    env.scheduler.submit("e1", {"input": 1}, sync=False)
    failed = env.scheduler.submit("e1", {"input": 2}, sync=False)["id"]
    env.scheduler.submit("e1", {"input": 3, "policy": {"executionTimeout": 5000}}, sync=False)
    env.scheduler.submit("e1", {"input": 4}, sync=False)
    env.scheduler.submit("e1", {"input": 5}, sync=False)
    assert env.scheduler.health("e1") == {
        "jobs": {"completed": 1, "failed": 1, "inProgress": 2, "inQueue": 1, "retried": 0},
        "workers": {"idle": 0, "running": 2},
    }
    env.scheduler.retry("e1", failed)
    assert env.scheduler.health("e1")["jobs"]["inQueue"] == 2
    env.scheduler.advance(5000)
    # The timeout counts as failed; its handler holds the slot until 10 000.
    assert env.scheduler.health("e1") == {
        "jobs": {"completed": 1, "failed": 2, "inProgress": 1, "inQueue": 2, "retried": 1},
        "workers": {"idle": 0, "running": 2},
    }
    env.scheduler.advance(5000)
    assert env.scheduler.health("e1") == {
        "jobs": {"completed": 3, "failed": 2, "inProgress": 1, "inQueue": 0, "retried": 1},
        "workers": {"idle": 1, "running": 1},
    }


# --- waiters ---------------------------------------------------------------------------


def test_submit_and_wait_end_and_expiry(env: Env) -> None:
    env.behaviors.queue(
        "e1", [Behavior(executionMs=10_000, output="slow"), Behavior(executionMs=500, output="ok")]
    )

    async def main() -> None:
        loop = asyncio.get_running_loop()
        slow = env.scheduler.submit_and_wait("e1", {"input": 1}, 2000, loop)
        assert env.scheduler.pending_waiters() == 1
        env.scheduler.advance(2000)
        body = await asyncio.wait_for(slow, 5)
        assert body is not None
        assert body == {"id": body["id"], "status": "IN_PROGRESS", "delayTime": 0}
        assert env.scheduler.pending_waiters() == 0
        env.scheduler.advance(7999)
        assert status_of(env, body["id"]) == "IN_PROGRESS"
        env.scheduler.advance(1)
        assert status_of(env, body["id"]) == "COMPLETED"

        fast = env.scheduler.submit_and_wait("e1", {"input": 2}, 90_000, loop)
        env.scheduler.advance(500)
        done = await asyncio.wait_for(fast, 5)
        assert done is not None
        assert done["status"] == "COMPLETED"
        assert done["output"] == "ok"
        assert env.scheduler.snapshot("e1")[1]["sync"] is True

    asyncio.run(main())


def test_waiters_released_on_reset(env: Env) -> None:
    env.behaviors.queue("e1", [Behavior(executionMs=10_000)])

    async def main() -> str:
        loop = asyncio.get_running_loop()
        future = env.scheduler.submit_and_wait("e1", {"input": 1}, 90_000, loop)
        [record] = env.scheduler.snapshot("e1")
        env.scheduler.reset()
        assert await asyncio.wait_for(future, 5) is None
        return record["id"]

    job_id = asyncio.run(main())
    assert env.scheduler.pending_waiters() == 0
    assert env.scheduler.next_due_ms() is None
    with pytest.raises(JobUnknown):
        env.scheduler.status("e1", job_id)


def test_stale_done_callback_after_reset_keeps_new_waiter(env: Env) -> None:
    async def main() -> None:
        loop = asyncio.get_running_loop()
        env.behaviors.queue("e1", [Behavior(executionMs=10_000)])
        old = env.scheduler.submit_and_wait("e1", {"input": 1}, 90_000, loop)
        env.scheduler.reset()
        env.behaviors.queue("e1", [Behavior(executionMs=10_000)])
        new = env.scheduler.submit_and_wait("e1", {"input": 2}, 2000, loop)
        assert await asyncio.wait_for(old, 5) is None  # its done-callback has now run
        assert env.scheduler.pending_waiters() == 1
        env.scheduler.advance(2000)
        body = await asyncio.wait_for(new, 5)
        assert body is not None
        assert body["status"] == "IN_PROGRESS"

    asyncio.run(main())


def test_waiters_released_on_endpoint_delete(env: Env) -> None:
    env.behaviors.queue("e1", [Behavior(executionMs=10_000)])

    async def main() -> None:
        loop = asyncio.get_running_loop()
        future = env.scheduler.submit_and_wait("e1", {"input": 1}, 90_000, loop)
        env.scheduler.endpoint_write(
            "e1", lambda: env.store.remove("endpoints", "e1"), deleted=True
        )
        assert await asyncio.wait_for(future, 5) is None

    asyncio.run(main())
    assert env.scheduler.pending_waiters() == 0
    assert env.scheduler.snapshot("e1") == []


def test_cancelled_future_removes_waiter(env: Env) -> None:
    env.behaviors.queue("e1", [Behavior(executionMs=10_000)])

    async def main() -> None:
        loop = asyncio.get_running_loop()
        future = env.scheduler.submit_and_wait("e1", {"input": 1}, 90_000, loop)
        assert env.scheduler.pending_waiters() == 1
        future.cancel()
        await asyncio.sleep(0)  # let the done-callback run
        assert env.scheduler.pending_waiters() == 0

    asyncio.run(main())
    env.scheduler.advance(10_000)
    [record] = env.scheduler.snapshot("e1")
    assert record["status"] == "COMPLETED"


def test_shutdown_fails_waiters_and_refuses_submissions(env: Env) -> None:
    env.behaviors.queue("e1", [Behavior(executionMs=10_000)])

    async def main() -> None:
        loop = asyncio.get_running_loop()
        future = env.scheduler.submit_and_wait("e1", {"input": 1}, 90_000, loop)
        env.scheduler.shutdown()
        with pytest.raises(EmulatorShuttingDown):
            await asyncio.wait_for(future, 5)
        with pytest.raises(EmulatorShuttingDown):
            env.scheduler.submit_and_wait("e1", {"input": 2}, 90_000, loop)

    asyncio.run(main())
    assert env.scheduler.pending_waiters() == 0
    with pytest.raises(EmulatorShuttingDown):
        env.scheduler.submit("e1", {"input": 3}, sync=False)
    env.scheduler.shutdown()  # idempotent


def test_waiter_resolves_across_loops(env: Env) -> None:
    env.behaviors.queue("e1", [Behavior(executionMs=1000, output="across")])
    registered = threading.Event()
    results: list[dict | None] = []

    def thread_a() -> None:
        async def main() -> None:
            loop = asyncio.get_running_loop()
            future = env.scheduler.submit_and_wait("e1", {"input": 1}, 90_000, loop)
            registered.set()
            results.append(await asyncio.wait_for(future, 5))

        asyncio.run(main())

    def thread_b() -> None:
        assert registered.wait(5)
        env.scheduler.advance(1000)

    run_threads(thread_a, thread_b)
    [body] = results
    assert body is not None
    assert body["status"] == "COMPLETED"
    assert body["output"] == "across"


# --- snapshots -------------------------------------------------------------------------


def test_snapshot_order_and_removal(env: Env) -> None:
    env.behaviors.queue("e1", [Behavior(outcome="FAILED", error="e")])
    first = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    env.scheduler.set_retry_behavior(first, Behavior(executionMs=10_000))
    env.scheduler.retry("e1", first)
    second = env.scheduler.submit("e1", {"input": 2}, sync=False)["id"]
    third = env.scheduler.submit("e1", {"input": 3}, sync=False)["id"]
    assert env.scheduler.status("e1", first)["status"] == "IN_PROGRESS"
    assert env.scheduler.purge("e1") == 2

    records = env.scheduler.snapshot("e1")
    assert [r["id"] for r in records] == [first, second, third]
    head = records[0]
    assert head == {
        "id": first,
        "endpointId": "e1",
        "sync": False,
        "status": "IN_PROGRESS",
        "attempt": 2,
        "request": {"input": 1},
        "behavior": Behavior(executionMs=10_000).model_dump(mode="json"),
        "output": None,
        "error": None,
        "statusReads": 1,
        "workerId": None,
        "history": [
            {"status": "IN_QUEUE", "atMs": 0},
            {"status": "IN_PROGRESS", "atMs": 0},
            {"status": "FAILED", "atMs": 0},
            {"status": "IN_QUEUE", "atMs": 0},
            {"status": "IN_PROGRESS", "atMs": 0},
        ],
        "removed": None,
    }
    assert records[1]["removed"] == {"atMs": 0, "reason": "purge"}
    assert records[2]["removed"] == {"atMs": 0, "reason": "purge"}
    # Snapshots are detached copies.
    head["request"]["input"] = "mutated"
    assert env.scheduler.snapshot("e1")[0]["request"] == {"input": 1}


def test_snapshot_redacts_s3_config(env: Env) -> None:
    body = {"input": 1, "s3Config": {"accessId": "synthetic-id", "bucketName": "synthetic"}}
    env.scheduler.submit("e1", body, sync=False)
    [record] = env.scheduler.snapshot("e1")
    assert record["request"] == {"input": 1, "s3Config": "<redacted>"}
    assert body["s3Config"] == {"accessId": "synthetic-id", "bucketName": "synthetic"}


# --- concurrency, scale, clocks --------------------------------------------------------


def in_progress(env: Env) -> int:
    return sum(r["status"] == "IN_PROGRESS" for r in env.scheduler.snapshot("e1"))


def test_concurrent_submissions_respect_workers_max() -> None:
    env = make_env(workers_max=2)
    env.behaviors.set_default("e1", Behavior(executionMs=100))
    start = threading.Barrier(9)
    observed: list[int] = []

    def submitter() -> None:
        start.wait(5)
        for n in range(25):
            env.scheduler.submit("e1", {"input": n}, sync=False)

    def advancer() -> None:
        start.wait(5)
        for _ in range(40):
            env.scheduler.advance(50)
            observed.append(in_progress(env))

    run_threads(*([submitter] * 8), advancer)
    for _ in range(1000):
        if all(r["status"] == "COMPLETED" for r in env.scheduler.snapshot("e1")):
            break
        env.scheduler.advance(50)
        observed.append(in_progress(env))

    records = env.scheduler.snapshot("e1")
    assert len(records) == 200
    assert all(r["status"] == "COMPLETED" for r in records)
    assert max(observed) <= 2
    # No retries, so submit order is queue order; starts must follow it.
    starts = [
        next(h["atMs"] for h in r["history"] if h["status"] == "IN_PROGRESS") for r in records
    ]
    assert starts == sorted(starts)


def test_advance_seven_days_many_jobs() -> None:
    env = make_env(workers_max=10)
    env.behaviors.set_default("e1", Behavior(executionMs=1000))
    for n in range(5000):
        env.scheduler.submit("e1", {"input": n}, sync=False)
    began = time.perf_counter()
    env.scheduler.advance(604_800_000)
    elapsed = time.perf_counter() - began
    assert elapsed < 1.0
    assert env.scheduler.health("e1")["jobs"]["completed"] == 5000
    records = env.scheduler.snapshot("e1")
    assert all(r["status"] == "COMPLETED" for r in records)
    assert env.scheduler.now_ms() == 604_800_000


def test_advance_requires_manual_clock() -> None:
    real = Scheduler(RealClock(), Store(), ScriptedBehaviors())
    assert real.is_manual is False
    with pytest.raises(ClockNotManual):
        real.advance(1)
    manual = make_env()
    assert manual.scheduler.is_manual is True
    assert manual.scheduler.advance(5) == 5
    with pytest.raises(ValueError):
        manual.scheduler.advance(-1)


def test_next_due_skips_stale_timers(env: Env) -> None:
    env.behaviors.queue("e1", [Behavior(queueDelayMs=1000)])
    job_id = env.scheduler.submit("e1", {"input": 1, "policy": {"ttl": 50_000}}, sync=False)["id"]
    assert env.scheduler.next_due_ms() == 1000
    env.scheduler.cancel("e1", job_id)
    # READY and TTL are stale now (TTL spares finished jobs); only retention is left.
    assert env.scheduler.next_due_ms() == 1_800_000
    env.scheduler.advance(1_800_000)
    assert env.scheduler.snapshot("e1")[0]["removed"] == {"atMs": 1_800_000, "reason": "retention"}
    assert env.scheduler.next_due_ms() is None


# --- callback timers ------------------------------------------------------------------


def test_call_at_fires_on_advance(env: Env) -> None:
    fired: list[int] = []
    env.scheduler.call_at(1000, fired.append)
    env.scheduler.advance(999)
    assert fired == []
    env.scheduler.advance(1)
    assert fired == [1000]


def test_cancelled_call_never_fires(env: Env) -> None:
    fired: list[int] = []
    timer_id = env.scheduler.call_at(1000, fired.append)
    env.scheduler.cancel_call(timer_id)
    env.scheduler.cancel_call(timer_id)
    env.scheduler.cancel_call(timer_id + 1000)
    env.scheduler.advance(1000)
    assert fired == []


def test_call_at_counts_for_next_due_ms(env: Env) -> None:
    timer_id = env.scheduler.call_at(1000, lambda _: None)
    assert env.scheduler.next_due_ms() == 1000
    env.scheduler.cancel_call(timer_id)
    assert env.scheduler.next_due_ms() is None


def test_reset_drops_calls(env: Env) -> None:
    fired: list[int] = []
    timer_id = env.scheduler.call_at(1000, fired.append)
    env.scheduler.reset()
    env.scheduler.advance(1000)
    assert fired == []
    assert env.scheduler.next_due_ms() is None
    assert env.scheduler.call_at(2000, fired.append) > timer_id


def test_call_runs_last_at_an_instant(env: Env) -> None:
    env.behaviors.queue("e1", [Behavior(executionMs=1000)])
    job_id = env.scheduler.submit("e1", {"input": 1}, sync=False)["id"]
    observed: list[str] = []
    env.scheduler.call_at(1000, lambda _: observed.append(status_of(env, job_id)))
    env.scheduler.advance(1000)
    assert observed == ["COMPLETED"]


def test_call_at_fires_on_the_real_clock() -> None:
    scheduler = Scheduler(RealClock(), Store(), ScriptedBehaviors())
    scheduler.start()
    fired = threading.Event()
    try:
        scheduler.call_at(scheduler.now_ms() + 50, lambda _: fired.set())
        assert fired.wait(timeout=5) is True
    finally:
        scheduler.shutdown()


def test_real_clock_driver_completes_job() -> None:
    store = Store()
    store.add("endpoints", "e1", {"workers": {"min": 0, "max": 1}, "timeout": 0})
    behaviors = ScriptedBehaviors()
    behaviors.set_default("e1", Behavior(executionMs=50, output="real"))
    scheduler = Scheduler(RealClock(), store, behaviors)
    scheduler.start()

    async def main() -> dict | None:
        # Only the driver can settle the FINISH timer: awaiting the future makes no
        # scheduler call (status() would settle timers itself).
        loop = asyncio.get_running_loop()
        future = scheduler.submit_and_wait("e1", {"input": 1}, 90_000, loop)
        return await asyncio.wait_for(future, 2)

    try:
        body = asyncio.run(main())
        assert body is not None
        assert body["status"] == "COMPLETED"
        assert body["output"] == "real"
    finally:
        began = time.monotonic()
        scheduler.shutdown()
        assert time.monotonic() - began < 5
    assert not any(t.name == "scheduler-driver" and t.is_alive() for t in threading.enumerate())

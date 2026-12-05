from serverless_emulator.jobs.behaviors import ScriptedBehaviors
from serverless_emulator.jobs.model import Behavior


def test_default_is_echo() -> None:
    behaviors = ScriptedBehaviors()
    assert behaviors.for_submission("ep", {"input": {"a": 1}}) == Behavior(output={"a": 1})
    assert behaviors.for_submission("ep", {}) == Behavior(output=None)


def test_set_default_applies_to_that_endpoint_only() -> None:
    behaviors = ScriptedBehaviors()
    scripted = Behavior(executionMs=7, output="d")
    behaviors.set_default("a", scripted)
    assert behaviors.for_submission("a", {"input": 1}) == scripted
    assert behaviors.for_submission("b", {"input": 1}) == Behavior(output=1)


def test_queue_is_fifo_then_default() -> None:
    behaviors = ScriptedBehaviors()
    first, second, fallback = Behavior(output=1), Behavior(output=2), Behavior(output=3)
    behaviors.set_default("ep", fallback)
    behaviors.queue("ep", [first, second])
    assert behaviors.for_submission("ep", {}) is first
    assert behaviors.for_submission("ep", {}) is second
    assert behaviors.for_submission("ep", {}) is fallback
    assert behaviors.for_submission("ep", {}) is fallback


def test_queue_appends() -> None:
    behaviors = ScriptedBehaviors()
    behaviors.queue("ep", [Behavior(output=1)])
    behaviors.queue("ep", [Behavior(output=2)])
    assert behaviors.for_submission("ep", {}).output == 1
    assert behaviors.for_submission("ep", {}).output == 2


def test_retry_uses_submission_rule() -> None:
    behaviors = ScriptedBehaviors()
    queued = Behavior(outcome="FAILED", error="x")
    behaviors.queue("ep", [queued])
    assert behaviors.for_retry("ep", "job-1", {"input": 9}) is queued
    assert behaviors.for_retry("ep", "job-1", {"input": 9}) == Behavior(output=9)


def test_forget_endpoint_and_reset_clear_state() -> None:
    behaviors = ScriptedBehaviors()
    for endpoint in ("a", "b"):
        behaviors.set_default(endpoint, Behavior(output="d"))
        behaviors.queue(endpoint, [Behavior(output="q")])
    behaviors.forget_endpoint("a")
    assert behaviors.for_submission("a", {"input": 1}) == Behavior(output=1)
    assert behaviors.for_submission("b", {"input": 1}).output == "q"
    behaviors.reset()
    assert behaviors.for_submission("b", {"input": 1}) == Behavior(output=1)

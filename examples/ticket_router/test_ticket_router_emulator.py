"""The ticket router against the serverless emulator: real SDK calls, scripted answers.

The emulator stands in for the endpoint, so these tests need Docker but no GPU, model or
Runpod account. Each test scripts what the "model" answers (or how the job fails) and checks
what the app does with it, and what it sent. The manual clock means a slow or timed-out job
costs no wall time.

Runs only with `SERVERLESS_EMULATOR_IMAGE` set to a built image (for example
`serverless-emulator:dev`) and a reachable Docker daemon.
"""

import json
import os
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

WAIT_S = 10  # wall-clock bound on every wait below; a test that hits it fails


def _docker_reachable() -> bool:
    try:
        import docker

        docker.from_env().ping()
    except Exception:
        return False
    return True


if not os.environ.get("SERVERLESS_EMULATOR_IMAGE"):
    pytest.skip("SERVERLESS_EMULATOR_IMAGE is not set", allow_module_level=True)
if not _docker_reachable():
    pytest.skip("Docker is not reachable", allow_module_level=True)

import runpod  # noqa: E402  (after the skip guards)
from runpod.api.rest import run_rest_request  # noqa: E402
from test_ticket_router import answer  # noqa: E402
from testcontainers_runpod_serverless import RunpodServerlessEmulator  # noqa: E402
from ticket_router import Routing, main, route  # noqa: E402

CORPUS = Path(__file__).with_name("tickets.jsonl")
TICKET = "The dashboard shows a 500 error when I open billing settings."


@pytest.fixture(scope="session")
def emulator() -> Iterator[RunpodServerlessEmulator]:
    saved_env = dict(os.environ)
    saved_globals = (runpod.api_key, runpod.endpoint_url_base)
    try:
        with RunpodServerlessEmulator() as container:
            # Before any Endpoint is built: a client keeps the URL it was created with.
            container.configure_sdk()
            try:
                yield container
            finally:
                container.control.reset()
    finally:
        # Restore the SDK even if cleanup failed, so later tests never inherit the
        # emulator's URL and key.
        os.environ.clear()
        os.environ.update(saved_env)
        runpod.api_key, runpod.endpoint_url_base = saved_globals


@pytest.fixture
def endpoint_id(request: pytest.FixtureRequest, emulator: RunpodServerlessEmulator) -> str:
    """A fresh endpoint per test, named after the test; the session reset removes them."""
    name = request.node.name.replace("_", "-")
    return runpod.create_endpoint(
        name=name,
        template_id=runpod.create_template(
            name=f"{name}-template", image_name="example/ticket-router:1", is_serverless=True
        )["id"],
        gpu_ids="AMPERE_16",
    )["id"]


def test_confident_answer_routes_to_queue(
    emulator: RunpodServerlessEmulator, endpoint_id: str
) -> None:
    emulator.control.set_default_behavior(
        endpoint_id, {"outcome": "COMPLETED", "output": answer("technical", 0.93)}
    )
    assert route(TICKET, endpoint_id) == Routing("technical", "confident", 0.93)

    # What the app sent, as the worker would receive it.
    (job,) = emulator.control.jobs(endpoint_id)
    assert job["sync"] is True
    sent = job["request"]["input"]
    assert sent["state"] == TICKET
    question = sent["questions"]["route"]
    assert question["type"] == "choice"
    # The model needs criteria as a mapping of option to a description it can read.
    criteria = question["criteria"]
    assert isinstance(criteria, dict)
    assert set(criteria) == {"billing", "technical", "review"}
    assert all(isinstance(text, str) and text.strip() for text in criteria.values())


def test_unsure_answer_routes_to_review(
    emulator: RunpodServerlessEmulator, endpoint_id: str
) -> None:
    emulator.control.set_default_behavior(
        endpoint_id, {"outcome": "COMPLETED", "output": answer("billing", 0.55)}
    )
    assert route(TICKET, endpoint_id) == Routing("review", "low_confidence", 0.55)


def test_failed_job_routes_to_review(emulator: RunpodServerlessEmulator, endpoint_id: str) -> None:
    emulator.control.set_default_behavior(
        endpoint_id, {"outcome": "FAILED", "error": "CUDA out of memory"}
    )
    assert route(TICKET, endpoint_id) == Routing("review", "inference_failed", None)


def test_execution_timeout_routes_to_review(
    emulator: RunpodServerlessEmulator, endpoint_id: str
) -> None:
    # The worker would answer, but only after 10 s; the endpoint allows 5 s.
    emulator.control.set_default_behavior(
        endpoint_id,
        {"executionMs": 10_000, "outcome": "COMPLETED", "output": answer("billing", 0.95)},
    )
    run_rest_request("PATCH", f"/v2/serverless/{endpoint_id}", json={"timeout": 5_000})

    # route() blocks on /runsync, which waits on the emulator's clock: run it on a thread and
    # move the clock once the emulator reports the request is waiting. The thread is a daemon
    # so a test that fails here doesn't also wait out the SDK's own timeout.
    results: list[Routing] = []
    call = threading.Thread(target=lambda: results.append(route(TICKET, endpoint_id)), daemon=True)
    call.start()
    deadline = time.monotonic() + WAIT_S
    while emulator.control.pending_runsync() != 1:
        assert time.monotonic() < deadline, "the /runsync request never arrived"
        time.sleep(0.02)
    emulator.control.advance(5_000)
    call.join(WAIT_S)
    assert not call.is_alive(), f"route() did not return within {WAIT_S} s"
    assert results == [Routing("review", "inference_failed", None)]

    # It failed because of the execution timeout, exactly at the deadline.
    (job,) = emulator.control.jobs(endpoint_id)
    started, ended = job["history"][-2:]
    assert (started["status"], ended["status"]) == ("IN_PROGRESS", "FAILED")
    assert ended["atMs"] - started["atMs"] == 5_000


def test_routes_corpus(
    emulator: RunpodServerlessEmulator, endpoint_id: str, capsys: pytest.CaptureFixture[str]
) -> None:
    tickets = [json.loads(line) for line in CORPUS.read_text(encoding="utf-8").splitlines()]
    # Script each ticket's answer as its intended queue; every fourth one is unsure.
    scores = [0.55 if i % 4 == 3 else 0.95 for i in range(len(tickets))]
    emulator.control.queue_behaviors(
        endpoint_id,
        [
            {"outcome": "COMPLETED", "output": answer(t["intended"], p)}
            for t, p in zip(tickets, scores, strict=True)
        ],
    )

    assert main([endpoint_id, "--file", str(CORPUS)]) == 0

    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert lines == [
        {"id": t["id"], "queue": t["intended"], "reason": "confident", "confidence": p}
        if p >= 0.8
        else {"id": t["id"], "queue": "review", "reason": "low_confidence", "confidence": p}
        for t, p in zip(tickets, scores, strict=True)
    ]
    # Each ticket reached its job unchanged, non-ASCII text included.
    sent = [job["request"]["input"]["state"] for job in emulator.control.jobs(endpoint_id)]
    assert sent == [t["text"] for t in tickets]

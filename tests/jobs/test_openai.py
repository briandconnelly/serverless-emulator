"""The OpenAI-compatible route: the job it submits and how it relays what the job yields
(docs/design.md, "`/stream` and the OpenAI route"; Plan 4, Task 4)."""

import json
from typing import Any

import httpx
import pytest

from serverless_emulator.config import EmulatorConfig
from serverless_emulator.spec import Spec
from tests.jobs.test_routes import (
    AUTH,
    Background,
    Jobs,
    Served,
    assert_problem,
    make_jobs,
    wait_until,
)

CHAT = "openai/v1/chat/completions"
CHAT_BODY = {"model": "m", "messages": [{"role": "user", "content": "hi"}], "max_tokens": 5}
COMPLETION = {"id": "cmpl-1", "object": "chat.completion", "choices": []}


@pytest.fixture
def jobs(spec: Spec) -> Jobs:
    return make_jobs(spec)


SSE = ['data: {"choices": [{"delta": {"content": "a"}}]}\n\n', "data: [DONE]\n\n"]


def call(jobs: Jobs, path: str = CHAT, body: object = CHAT_BODY, **kwargs: Any) -> Background:
    """Start an OpenAI call on a thread and wait until its relay is watching the job."""
    if path.endswith("models"):
        pending = Background(lambda: jobs.client.get(jobs.url(path), **kwargs))
    else:
        pending = Background(lambda: jobs.client.post(jobs.url(path), json=body, **kwargs))
    wait_until(lambda: jobs.state.scheduler.pending_waiters("openai") == 1)
    return pending


def finish(jobs: Jobs, pending: Background, execution_ms: int = 1000) -> httpx.Response:
    jobs.state.scheduler.advance(execution_ms)
    return pending.join()


def only_job(jobs: Jobs) -> dict:
    (record,) = jobs.state.scheduler.snapshot(jobs.endpoint_id)
    return record


def assert_bad_gateway(response: httpx.Response) -> None:
    assert response.status_code == 502
    assert response.headers["content-type"].startswith("text/html")


@pytest.mark.parametrize(
    ("path", "body", "route", "openai_input"),
    [
        (CHAT, CHAT_BODY, "/v1/chat/completions", CHAT_BODY),
        ("openai/v1/completions", {"prompt": "hi"}, "/v1/completions", {"prompt": "hi"}),
        ("openai/v1/models", None, "/v1/models", {}),
    ],
)
def test_each_route_submits_one_job_with_its_input(
    jobs: Jobs, path: str, body: object, route: str, openai_input: dict
) -> None:
    jobs.script(executionMs=1000, stream=[COMPLETION])
    response = finish(jobs, call(jobs, path, body))
    assert response.status_code == 200
    assert response.json() == COMPLETION
    record = only_job(jobs)
    assert record["request"] == {"input": {"openai_route": route, "openai_input": openai_input}}
    assert record["status"] == "COMPLETED"


def test_input_is_the_body_as_sent_not_a_job_envelope(jobs: Jobs) -> None:
    jobs.script(executionMs=1000, stream=[COMPLETION])
    body = {"input": "x", "policy": "not validated", "webhook": "ignored", "n": 1.5}
    finish(jobs, call(jobs, body=body))
    assert only_job(jobs)["request"]["input"]["openai_input"] == body


@pytest.mark.parametrize("stream", [None, False, "true", 1])
def test_non_streaming_answers_the_first_object_chunk(jobs: Jobs, stream: object) -> None:
    jobs.script(executionMs=1000, stream=[COMPLETION, {"second": True}])
    body = dict(CHAT_BODY) if stream is None else {**CHAT_BODY, "stream": stream}
    response = finish(jobs, call(jobs, body=body))
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json() == COMPLETION


@pytest.mark.parametrize(
    "behavior",
    [
        {"stream": ["a string"]},  # the first chunk is not an object
        {"stream": [COMPLETION], "outcome": "FAILED", "error": "boom"},
        {"output": COMPLETION},  # returned, not yielded
        {"stream": []},
    ],
)
def test_non_streaming_answers_502_html(jobs: Jobs, behavior: dict) -> None:
    jobs.script(executionMs=1000, **behavior)
    assert_bad_gateway(finish(jobs, call(jobs)))


def test_streaming_relays_strings_verbatim(jobs: Jobs) -> None:
    jobs.script(executionMs=2000, stream=SSE)
    response = finish(jobs, call(jobs, body={**CHAT_BODY, "stream": True}), 2000)
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert response.text == "".join(SSE)


def test_streaming_turns_an_object_into_one_error_event_and_ends(jobs: Jobs) -> None:
    jobs.script(executionMs=3000, stream=[SSE[0], COMPLETION, SSE[1]])
    response = finish(jobs, call(jobs, body={**CHAT_BODY, "stream": True}), 3000)
    assert response.status_code == 200
    first, error, rest = response.text.split("\n\n", 2)
    assert first + "\n\n" == SSE[0]
    assert error.startswith("data: ")
    event = json.loads(error.removeprefix("data: "))
    assert set(event) == {"error"}
    assert set(event["error"]) == {"message", "type"}
    assert rest == ""


def test_streaming_a_failed_job_ends_after_what_it_yielded(jobs: Jobs) -> None:
    jobs.script(executionMs=2000, stream=SSE, outcome="FAILED")
    response = finish(jobs, call(jobs, body={**CHAT_BODY, "stream": True}), 2000)
    assert response.status_code == 200
    assert response.text == "".join(SSE)


def test_unscripted_calls(jobs: Jobs) -> None:
    # Without a script the job echoes its input at once and yields nothing.
    assert_bad_gateway(jobs.client.post(jobs.url(CHAT), json=CHAT_BODY))
    response = jobs.client.post(jobs.url(CHAT), json={**CHAT_BODY, "stream": True})
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert response.text == ""


def test_bare_key_auth_and_refusals_create_no_job(spec: Spec) -> None:
    jobs = make_jobs(spec, EmulatorConfig(clock="manual", api_key="test"))
    jobs.script(executionMs=1000, stream=[COMPLETION])
    bare = finish(jobs, call(jobs, headers={"Authorization": "test"}))
    assert bare.status_code == 200
    assert len(jobs.state.scheduler.snapshot(jobs.endpoint_id)) == 1

    no_auth = jobs.client.post(jobs.url(CHAT), json=CHAT_BODY, headers={"Authorization": ""})
    assert_problem(no_auth, 401, "Unauthorized")
    unknown = jobs.client.post(
        f"/v2/unknown-endpoint/{CHAT}", json=CHAT_BODY, headers={"Authorization": "test"}
    )
    assert_problem(unknown, 404, "Not Found")
    assert len(jobs.state.scheduler.snapshot(jobs.endpoint_id)) == 1


def test_paused_endpoint_409_before_any_job(jobs: Jobs) -> None:
    jobs.patch({"workers": {"max": 0}})
    for path in (CHAT, "openai/v1/models"):
        response = jobs.client.request(
            "GET" if path.endswith("models") else "POST", jobs.url(path), json=CHAT_BODY
        )
        body = assert_problem(response, 409, "Conflict")
        assert body["code"] == "ENDPOINT_PAUSED"
    assert jobs.state.scheduler.snapshot(jobs.endpoint_id) == []


@pytest.mark.parametrize("raw", [b"{", b"[]", b""])
def test_body_that_is_not_an_object_creates_no_job(jobs: Jobs, raw: bytes) -> None:
    response = jobs.client.post(jobs.url(CHAT), content=raw)
    assert_problem(response, 422, "Unprocessable Entity")
    assert jobs.state.scheduler.snapshot(jobs.endpoint_id) == []


@pytest.mark.parametrize("strict", [True, False])
@pytest.mark.parametrize(
    ("method", "path"),
    [("POST", "openai/v1/embeddings"), ("GET", "openai/v1/models/m"), ("GET", CHAT)],
)
def test_other_paths_501(spec: Spec, strict: bool, method: str, path: str) -> None:
    jobs = make_jobs(spec, EmulatorConfig(clock="manual", strict=strict))
    response = jobs.client.request(method, jobs.url(path), json={})
    body = assert_problem(response, 501, "Not Implemented")
    assert body["code"] == "emulator_unsupported"
    assert jobs.state.scheduler.snapshot(jobs.endpoint_id) == []


@pytest.mark.parametrize("stream", [False, True])
def test_client_disconnect_leaves_the_job_running(spec: Spec, stream: bool) -> None:
    served = Served(spec, EmulatorConfig(clock="manual"))
    try:
        endpoint_id = served.create_endpoint(executionMs=5000, stream=[COMPLETION])
        url = f"{served.base}/v2/{endpoint_id}/{CHAT}"
        with httpx.Client(timeout=0.5, headers=AUTH) as client:
            with pytest.raises(httpx.ReadTimeout):
                if stream:
                    with client.stream("POST", url, json={**CHAT_BODY, "stream": True}) as r:
                        r.read()
                else:
                    client.post(url, json=CHAT_BODY)
        wait_until(lambda: served.scheduler.pending_waiters() == 0, timeout_s=2.0)
        (record,) = served.scheduler.snapshot(endpoint_id)
        assert record["status"] == "IN_PROGRESS"
        served.scheduler.advance(5000)
        assert served.scheduler.snapshot(endpoint_id)[0]["status"] == "COMPLETED"
    finally:
        served.stop()


def test_relay_leaves_the_stream_cursor_alone(jobs: Jobs) -> None:
    jobs.script(executionMs=2000, stream=SSE)
    response = finish(jobs, call(jobs, body={**CHAT_BODY, "stream": True}), 2000)
    assert response.text == "".join(SSE)
    job_id = only_job(jobs)["id"]
    stream = jobs.other.get(jobs.url(f"stream/{job_id}")).json()
    assert stream == {"status": "COMPLETED", "stream": [{"output": c} for c in SSE]}

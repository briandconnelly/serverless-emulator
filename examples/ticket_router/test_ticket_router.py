"""Unit tests for the ticket router: no Docker, no GPU, no Runpod account.

`decide()` is a pure function, so most of the app's behavior is tested here with hand-written
model answers. `route()` is tested with `runpod.Endpoint` replaced by a fake, which stands in
for every way the SDK call can end.
"""

import io
import json
import math
from dataclasses import asdict
from pathlib import Path
from typing import Any

import pytest
import requests
import ticket_router
from runpod.error import JobError
from ticket_router import OPTIONS, Routing, build_request, decide, main, route
from urllib3.connection import HTTPConnection
from urllib3.connectionpool import HTTPConnectionPool
from urllib3.exceptions import MaxRetryError, NewConnectionError, ReadTimeoutError


def answer(choice: Any, p: Any, *, confidence: float | None = None) -> dict:
    """A decision-model output for the `route` question, as the worker returns it."""
    others = [o for o in OPTIONS if o != choice]
    rest = (1 - p) / len(others) if isinstance(p, float) and math.isfinite(p) else 0.0
    probabilities = {o: rest for o in others} | {choice: p}
    return {
        "answers": {
            "route": {
                "type": "choice",
                "choice": choice,
                "probabilities": probabilities,
                "confidence": p if confidence is None else confidence,
            }
        }
    }


def with_route(**fields: Any) -> dict:
    """A confident billing answer with some of its `route` fields replaced."""
    output = answer("billing", 0.9)
    output["answers"]["route"].update(fields)
    return output


INVALID = Routing("review", "invalid_result", None)


@pytest.mark.parametrize(
    ("output", "expected"),
    [
        (answer("billing", 0.95), Routing("billing", "confident", 0.95)),
        (answer("technical", 0.80), Routing("technical", "confident", 0.80)),
        (answer("review", 0.9), Routing("review", "confident", 0.9)),
        (answer("billing", 0.7999), Routing("review", "low_confidence", 0.7999)),
        (
            with_route(choice="technical", probabilities={"technical": 1}),
            Routing("technical", "confident", 1.0),
        ),
        (with_route(probabilities={"billing": 0}), Routing("review", "low_confidence", 0.0)),
        (None, INVALID),
        ([], INVALID),
        ("x", INVALID),
        ({}, INVALID),
        ({"answers": {}}, INVALID),
        ({"answers": {"route": []}}, INVALID),
        (with_route(type="noul"), INVALID),
        (with_route(choice="sales"), INVALID),
        (with_route(choice=3), INVALID),
        (with_route(probabilities={}), INVALID),
        (with_route(probabilities=[0.9]), INVALID),
        (with_route(probabilities={"billing": "0.9"}), INVALID),
        (with_route(probabilities={"billing": True}), INVALID),
        (with_route(probabilities={"billing": float("nan")}), INVALID),
        (with_route(probabilities={"billing": 1.5}), INVALID),
        (with_route(probabilities={"billing": -0.1}), INVALID),
        (with_route(probabilities={"billing": 10**309}), INVALID),  # too big for a float
    ],
)
def test_decide(output: object, expected: Routing) -> None:
    assert decide(output) == expected


def test_cutoff_uses_probability_not_model_confidence() -> None:
    # The model's own `confidence` field is on the other side of the cutoff each time.
    assert decide(answer("billing", 0.70, confidence=0.95)) == Routing(
        "review", "low_confidence", 0.70
    )
    assert decide(answer("billing", 0.85, confidence=0.40)) == Routing("billing", "confident", 0.85)


class FakeEndpoint:
    """Stands in for `runpod.Endpoint`: records each call and plays back queued results.

    A queued exception is raised from `run_sync`; anything else is returned as the job's
    output. Building one needs no API key, unlike the real `Endpoint`.
    """

    def __init__(self, results: list[Any]) -> None:
        self.results = results
        self.calls: list[tuple[str, dict, int]] = []

    def __call__(self, endpoint_id: str) -> "FakeEndpoint._Bound":
        return self._Bound(self, endpoint_id)

    class _Bound:
        def __init__(self, fake: "FakeEndpoint", endpoint_id: str) -> None:
            self.fake, self.endpoint_id = fake, endpoint_id

        def run_sync(self, request: dict, timeout: int) -> Any:
            self.fake.calls.append((self.endpoint_id, request, timeout))
            result = self.fake.results.pop(0)
            if isinstance(result, BaseException):
                raise result
            return result


@pytest.fixture
def fake_endpoint(monkeypatch: pytest.MonkeyPatch) -> FakeEndpoint:
    fake = FakeEndpoint([])
    monkeypatch.setattr(ticket_router.runpod, "Endpoint", fake)
    return fake


POOL = HTTPConnectionPool("api")  # only labels the errors below; never connects
TICKET = "The dashboard shows a 500 error when I open billing settings."


def test_route_returns_decision(fake_endpoint: FakeEndpoint) -> None:
    fake_endpoint.results = [answer("technical", 0.9)]
    assert route(TICKET, "ep-1", timeout=12) == Routing("technical", "confident", 0.9)
    assert fake_endpoint.calls == [("ep-1", build_request(TICKET), 12)]


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (TimeoutError("Job timed out."), "client_timeout"),
        (requests.exceptions.ReadTimeout(), "client_timeout"),
        # How the SDK reports a status check that kept timing out after its retries.
        (
            requests.exceptions.ConnectionError(
                MaxRetryError(POOL, "/status/j", ReadTimeoutError(POOL, "/status/j", "timed out"))
            ),
            "client_timeout",
        ),
        (JobError("j", "FAILED", "CUDA out of memory"), "inference_failed"),
        (JobError("j", "TIMED_OUT"), "inference_failed"),
        (JobError("j", "CANCELLED"), "inference_failed"),
    ],
)
def test_route_maps_errors(fake_endpoint: FakeEndpoint, error: Exception, reason: str) -> None:
    fake_endpoint.results = [error]
    assert route(TICKET, "ep-1") == Routing("review", reason, None)


@pytest.mark.parametrize(
    "error",
    [
        RuntimeError("Unauthorized request, please check your API key."),
        requests.exceptions.ConnectTimeout(),
        requests.exceptions.ConnectionError(
            MaxRetryError(POOL, "/runsync", NewConnectionError(HTTPConnection("api"), "refused"))
        ),
        requests.exceptions.HTTPError("404 Client Error"),
    ],
)
def test_route_propagates_setup_errors(fake_endpoint: FakeEndpoint, error: Exception) -> None:
    # Setup and outage problems surface instead of quietly sending every ticket to review.
    fake_endpoint.results = [error]
    with pytest.raises(type(error)) as raised:
        route(TICKET, "ep-1")
    assert raised.value is error


def run_cli(monkeypatch: pytest.MonkeyPatch, argv: list[str], stdin: str = "") -> int:
    monkeypatch.setattr("sys.stdin", io.StringIO(stdin))
    return main(argv)


def output_lines(capsys: pytest.CaptureFixture[str]) -> list[dict]:
    return [json.loads(line) for line in capsys.readouterr().out.splitlines()]


def test_cli_single_ticket(
    fake_endpoint: FakeEndpoint, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    fake_endpoint.results = [answer("billing", 0.95)]
    assert run_cli(monkeypatch, ["ep-1"], TICKET + "\n") == 0
    assert output_lines(capsys) == [asdict(Routing("billing", "confident", 0.95))]
    assert fake_endpoint.calls[0][1]["input"]["state"] == TICKET


def test_cli_empty_ticket_submits_nothing(
    fake_endpoint: FakeEndpoint, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run_cli(monkeypatch, ["ep-1"], "  \n") == 2
    assert fake_endpoint.calls == []
    assert "empty" in capsys.readouterr().err


def write_corpus(tmp_path: Path, lines: list[str]) -> Path:
    path = tmp_path / "tickets.jsonl"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_cli_file_routes_each_ticket(
    fake_endpoint: FakeEndpoint,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    path = write_corpus(
        tmp_path, ['{"id": "a", "text": "refund please"}', '{"id": "b", "text": "app crashes"}']
    )
    fake_endpoint.results = [answer("billing", 0.9), answer("technical", 0.6)]
    assert run_cli(monkeypatch, ["ep-1", "--file", str(path)]) == 0
    assert output_lines(capsys) == [
        {"id": "a", "queue": "billing", "reason": "confident", "confidence": 0.9},
        {"id": "b", "queue": "review", "reason": "low_confidence", "confidence": 0.6},
    ]
    assert [call[1]["input"]["state"] for call in fake_endpoint.calls] == [
        "refund please",
        "app crashes",
    ]


def test_cli_file_skips_blank_lines(
    fake_endpoint: FakeEndpoint,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    path = write_corpus(tmp_path, ["", '{"id": "a", "text": "refund please"}', "   "])
    fake_endpoint.results = [answer("billing", 0.9)]
    assert run_cli(monkeypatch, ["ep-1", "--file", str(path)]) == 0
    assert [line["id"] for line in output_lines(capsys)] == ["a"]


def test_cli_file_bad_line_names_line_number(
    fake_endpoint: FakeEndpoint,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    # The whole file is checked before any ticket is sent: a typo costs no jobs.
    path = write_corpus(tmp_path, ['{"id": "a", "text": "refund please"}', "{not json"])
    assert run_cli(monkeypatch, ["ep-1", "--file", str(path)]) == 2
    assert "line 2" in capsys.readouterr().err
    assert fake_endpoint.calls == []


@pytest.mark.parametrize(
    "line",
    [
        '{"id": "b", "text": "   "}',
        '{"id": "b", "text": ""}',
        '{"id": "b", "text": null}',
        '{"id": "b", "text": 5}',
        '{"id": null, "text": "app crashes"}',
        '{"id": 5, "text": "app crashes"}',
        '{"id": "", "text": "app crashes"}',
    ],
)
def test_cli_file_rejects_ticket_without_id_or_text(
    fake_endpoint: FakeEndpoint,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
    line: str,
) -> None:
    path = write_corpus(tmp_path, ['{"id": "a", "text": "refund please"}', line])
    assert run_cli(monkeypatch, ["ep-1", "--file", str(path)]) == 2
    assert "line 2" in capsys.readouterr().err
    assert fake_endpoint.calls == []


def test_cli_missing_file_is_an_error(
    fake_endpoint: FakeEndpoint,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    assert run_cli(monkeypatch, ["ep-1", "--file", str(tmp_path / "missing.jsonl")]) == 2
    assert "missing.jsonl" in capsys.readouterr().err


def test_cli_file_continues_after_failed_job(
    fake_endpoint: FakeEndpoint,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    path = write_corpus(
        tmp_path, ['{"id": "a", "text": "refund please"}', '{"id": "b", "text": "app crashes"}']
    )
    fake_endpoint.results = [JobError("j", "FAILED"), answer("technical", 0.9)]
    assert run_cli(monkeypatch, ["ep-1", "--file", str(path)]) == 0
    assert [line["reason"] for line in output_lines(capsys)] == ["inference_failed", "confident"]

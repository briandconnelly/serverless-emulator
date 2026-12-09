"""Route support tickets with a decision model on a Runpod Serverless endpoint.

The endpoint runs MachinePulseAI/karpo-decision-0.8B (see `worker/`). For each ticket the app
asks one question, which queue the ticket belongs in, and sends it there only when the model
is confident; everything else goes to human review.

It knows nothing about the emulator: point the SDK at one (`emulator.configure_sdk()`) or at
Runpod itself (`RUNPOD_API_KEY`) and the code is the same.
"""

import argparse
import json
import sys
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from pathlib import Path

import requests
import runpod
from runpod.error import JobError
from urllib3.exceptions import MaxRetryError, ReadTimeoutError

CUTOFF = 0.80  # illustrative; tune it from your own data
OPTIONS = ("billing", "technical", "review")
QUESTION = "route"

_CRITERIA = {
    "billing": "Invoices, charges, payments or refunds",
    "technical": "Errors, outages or features that do not work",
    "review": "Unclear, mixed or unrelated requests that a person should read",
}


@dataclass(frozen=True)
class Routing:
    """Where a ticket goes, why, and the model's probability for its choice (if any)."""

    queue: str
    reason: str  # confident | low_confidence | invalid_result | inference_failed | client_timeout
    confidence: float | None


INVALID = Routing("review", "invalid_result", None)


def build_request(ticket: str) -> dict:
    """The job request: the ticket as the model's state, plus the one routing question."""
    return {
        "input": {
            "state": ticket,
            "questions": {
                QUESTION: {
                    "type": "choice",
                    "instructions": "Which support queue should handle this ticket?",
                    "criteria": dict(_CRITERIA),
                }
            },
        }
    }


def decide(output: object) -> Routing:
    """Turn the worker's output into a routing; anything malformed goes to review."""
    answers = output.get("answers") if isinstance(output, Mapping) else None
    answer = answers.get(QUESTION) if isinstance(answers, Mapping) else None
    if not isinstance(answer, Mapping) or answer.get("type") != "choice":
        return INVALID
    choice = answer.get("choice")
    probabilities = answer.get("probabilities")
    if not (isinstance(choice, str) and choice in OPTIONS and isinstance(probabilities, Mapping)):
        return INVALID
    p = probabilities.get(choice)
    # bool is an int subclass: a True "probability" is a malformed answer, not 1.0.
    if isinstance(p, bool) or not isinstance(p, int | float):
        return INVALID
    # A range check, not math.isfinite(): it also rejects NaN and infinity, and an int too
    # big for a float can't overflow it.
    if not 0 <= p <= 1:
        return INVALID
    # The cutoff uses the selected option's probability; the model card does not define the
    # answer's separate `confidence` field, so it is ignored.
    if p >= CUTOFF:
        return Routing(choice, "confident", float(p))
    return Routing("review", "low_confidence", float(p))


def route(ticket: str, endpoint_id: str, *, timeout: int = 30) -> Routing:
    """Ask the endpoint where `ticket` belongs and decide from its answer.

    A job that ends unsuccessfully, or a call that runs out of `timeout` seconds, sends the
    ticket to review. Giving up only stops waiting: the job keeps running on the endpoint.
    Other errors (a bad API key, an unknown endpoint, no connection) are setup or outage
    problems and propagate, so they are not hidden behind a "review" result.
    """
    try:
        output = runpod.Endpoint(endpoint_id).run_sync(build_request(ticket), timeout=timeout)
    except JobError:
        return Routing("review", "inference_failed", None)
    # `TimeoutError` when the SDK's polling runs out; `ReadTimeout` when the /runsync response
    # itself outlasts the timeout. Not `requests.exceptions.Timeout`: that also covers
    # `ConnectTimeout`, a connection problem.
    except (TimeoutError, requests.exceptions.ReadTimeout):
        return Routing("review", "client_timeout", None)
    except requests.exceptions.ConnectionError as exc:
        # The SDK retries status checks; when they keep timing out, requests reports a
        # ConnectionError caused by a read timeout. That is a slow job, not an outage.
        if _caused_by_read_timeout(exc):
            return Routing("review", "client_timeout", None)
        raise
    return decide(output)


def _caused_by_read_timeout(exc: requests.exceptions.ConnectionError) -> bool:
    retries = exc.args[0] if exc.args else None
    return isinstance(retries, MaxRetryError) and isinstance(retries.reason, ReadTimeoutError)


def read_tickets(path: Path) -> list[tuple[str, str]]:
    """`(id, text)` for each non-blank line of a JSONL corpus, all checked before any is sent."""
    tickets = []
    with path.open(encoding="utf-8") as lines:
        for number, line in enumerate(lines, start=1):
            if not line.strip():
                continue
            try:
                ticket = json.loads(line)
                ticket_id, text = ticket["id"], ticket["text"]
            except (ValueError, KeyError, TypeError) as exc:
                raise ValueError(f"{path}: line {number} is not a ticket: {exc}") from exc
            if not (isinstance(ticket_id, str) and ticket_id.strip()):
                raise ValueError(f"{path}: line {number} has no ticket id")
            if not (isinstance(text, str) and text.strip()):
                raise ValueError(f"{path}: line {number} has no ticket text")
            tickets.append((ticket_id, text))
    return tickets


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Route support tickets with a decision model.")
    parser.add_argument("endpoint_id", help="the Runpod Serverless endpoint running the worker")
    parser.add_argument("--file", type=Path, help="a JSONL corpus of {id, text} tickets")
    parser.add_argument("--timeout", type=int, default=30, help="seconds to wait per ticket")
    args = parser.parse_args(argv)

    if args.file is None:
        ticket = sys.stdin.read().strip()
        if not ticket:
            print("error: the ticket on stdin is empty", file=sys.stderr)
            return 2
        print(json.dumps(asdict(route(ticket, args.endpoint_id, timeout=args.timeout))))
        return 0

    try:
        tickets = read_tickets(args.file)
    except (OSError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    for ticket_id, text in tickets:
        routing = route(text, args.endpoint_id, timeout=args.timeout)
        print(json.dumps({"id": ticket_id, **asdict(routing)}), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

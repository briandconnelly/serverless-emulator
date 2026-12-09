"""Route support tickets with a decision model on a Runpod Serverless endpoint.

The endpoint runs MachinePulseAI/karpo-decision-0.8B (see `worker/`). For each ticket the app
asks one question, which queue the ticket belongs in, and sends it there only when the model
is confident; everything else goes to human review.

It knows nothing about the emulator: point the SDK at one (`emulator.configure_sdk()`) or at
Runpod itself (`RUNPOD_API_KEY`) and the code is the same.
"""

import math
from collections.abc import Mapping
from dataclasses import dataclass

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
    if not (math.isfinite(p) and 0 <= p <= 1):
        return INVALID
    # The cutoff uses the selected option's probability; the model card does not define the
    # answer's separate `confidence` field, so it is ignored.
    if p >= CUTOFF:
        return Routing(choice, "confident", float(p))
    return Routing("review", "low_confidence", float(p))

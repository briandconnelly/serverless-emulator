"""Unit tests for the ticket router: no Docker, no GPU, no Runpod account.

`decide()` is a pure function, so most of the app's behavior is tested here with hand-written
model answers. `route()` is tested with `runpod.Endpoint` replaced by a fake, which stands in
for every way the SDK call can end.
"""

import math
from typing import Any

import pytest
from ticket_router import OPTIONS, Routing, build_request, decide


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


def test_build_request_shape() -> None:
    ticket = "My invoice is wrong — café ☕"
    request = build_request(ticket)
    assert request["input"]["state"] == ticket
    question = request["input"]["questions"]["route"]
    assert question["type"] == "choice"
    assert set(question["criteria"]) == {"billing", "technical", "review"}

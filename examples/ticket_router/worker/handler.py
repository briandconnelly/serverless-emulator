"""Runpod Serverless worker for the ticket router: karpo-decision-0.8B on one GPU.

Model: https://huggingface.co/MachinePulseAI/karpo-decision-0.8B, served with the public
karpo-decision package (https://github.com/machinepulse-ai/karpo-decision) at the commit
pinned in pyproject.toml. Each job's input is a decision request (`state` plus `questions`);
the job's output is the model's response, with one answer per question under `answers`.
"""

import os

import runpod
from karpo_decision.decider import Decider

MODEL_PATH = os.environ.get("KARPO_MODEL_PATH", "/models/karpo-decision-0.8B")

# Load once per worker, before the first job: this is the cold start.
decider = Decider.from_pretrained(MODEL_PATH, device="cuda")


def text_only(request: object) -> dict:
    """The request, checked to be text only: `state` and `questions`, nothing else.

    The model library also reads images and files (`images`, `assets`, or image parts inside
    the state, instructions or criteria). This worker serves a text app, so anything else is
    refused rather than handed to the model: callers with an API key can bypass the app.
    """
    if not isinstance(request, dict):
        raise ValueError("input must be an object")
    if extra := set(request) - {"state", "questions"}:
        raise ValueError(f"unsupported input fields: {sorted(extra)}")
    state, questions = request.get("state"), request.get("questions")
    if not isinstance(state, str) or not isinstance(questions, dict) or not questions:
        raise ValueError("input needs `state` (text) and `questions` (a non-empty object)")
    for name, question in questions.items():
        if not (isinstance(question, dict) and all(map(_is_text, question.values()))):
            raise ValueError(f"question {name!r} may contain only text")
    return {"state": state, "questions": questions}


def _is_text(value: object) -> bool:
    if isinstance(value, dict):
        return all(isinstance(k, str) and isinstance(v, str) for k, v in value.items())
    return isinstance(value, str | int | float)


def handler(job: dict) -> dict:
    try:
        request = text_only(job["input"])
    except ValueError as exc:
        return {"error": str(exc)}  # the SDK ends the job FAILED with this message
    return decider.decide(request)


if __name__ == "__main__":
    runpod.serverless.start({"handler": handler})

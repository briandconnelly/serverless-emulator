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


def handler(job: dict) -> dict:
    return decider.decide(job["input"])


if __name__ == "__main__":
    runpod.serverless.start({"handler": handler})

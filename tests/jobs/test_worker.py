from serverless_emulator.jobs.model import Behavior, JobStatus
from serverless_emulator.jobs.worker import Execution, ExecutionInput, ScriptedWorker


def test_scripted_worker_maps_behavior() -> None:
    behavior = Behavior(executionMs=250, outcome="FAILED", output={"k": [1]}, error="bad")
    work = ExecutionInput(job_id="j", endpoint_id="ep", attempt=2, behavior=behavior)
    assert ScriptedWorker().execute(work) == Execution(
        duration_ms=250, outcome=JobStatus.FAILED, output={"k": [1]}, error="bad"
    )


def test_scripted_worker_completed_default() -> None:
    work = ExecutionInput(job_id="j", endpoint_id="ep", attempt=1, behavior=Behavior(output=5))
    assert ScriptedWorker().execute(work) == Execution(
        duration_ms=0, outcome=JobStatus.COMPLETED, output=5, error=None
    )

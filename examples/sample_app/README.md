# Sample app

`sample_app.py` deploys a serverless endpoint and sends it jobs with the Runpod SDK. It has
no emulator-specific code. `test_sample_app.py` runs it against the emulator through the
[Testcontainers module](../../clients/python/README.md), using the manual clock: the tests
script job outcomes, advance time by hand and never sleep.

```sh
docker build -t serverless-emulator:dev .
SERVERLESS_EMULATOR_IMAGE=serverless-emulator:dev uv run pytest examples -v
```

Without `SERVERLESS_EMULATOR_IMAGE` (or without Docker) the tests are skipped.

| Test | Shows |
| --- | --- |
| `test_fail_then_succeed_retry` | Script a failure then a success; retry the job. |
| `test_timeout` | An endpoint timeout ends a slow job `FAILED` (as on Runpod) once the clock passes it. |
| `test_cancel_in_progress` | Cancel a running job. |
| `test_management_update_affects_later_job` | A management `PATCH` applies to jobs submitted afterwards. |
| `test_runsync_with_manual_clock` | `run_sync` blocks on the emulator's clock; wait for `pendingRunsync`, then advance. |

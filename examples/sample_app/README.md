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

## Load-balanced example

`test_lb_sample.py` runs a real worker container behind the emulator. `lb_worker/` is a
small Starlette server (`/ping`, `/hello`, `/sleep`, `/sse`, `/ws`); the test builds its
image with Testcontainers and deploys it with `emulator.deploy_endpoint(...)`, which
creates the endpoint and starts and registers one worker. The tests reach the endpoint
through `requestUrls.base` (`emulator.lb_url(id)`). The Docker build needs network access
to pull the base image and the pinned packages.

```sh
docker build -t serverless-emulator:dev .
SERVERLESS_EMULATOR_IMAGE=serverless-emulator:dev uv run pytest examples/sample_app/test_lb_sample.py -v
```

On a fresh clone, run `uv run prek install --hook-type pre-commit --hook-type pre-push`
once so the commit and push hooks run.

| Test | Shows |
| --- | --- |
| `test_lb_request_reaches_worker` | Deploy an LB endpoint with one worker and call it; the response carries `x-runpod-worker-id`. |
| `test_lb_no_worker_waits_on_manual_clock` | With no worker a request waits (`pendingLb` is 1) however far the manual clock advances; when the client gives up, `pendingLb` returns to 0. |
| `test_lb_sse_passes_through` | A `text/event-stream` response arrives with its events. |
| `test_lb_websocket_echo` | A WebSocket through the endpoint (with the `Authorization` header) echoes a message. |

## Example worker images

The Testcontainers module's `deploy_endpoint` tests (`clients/python/tests/test_deploy.py`)
deploy both images.

- `qb_worker/` is a queue-based Runpod SDK worker (`runpod==2.4.1`). Its handler returns
  `{"input": ..., "worker": $RUNPOD_POD_ID}`, sleeping `input.sleep_s` seconds first when
  given. It sets `RUNPOD_SKIP_AUTO_SYSTEM_CHECKS=1`, since it is a CPU test image.
- `lb_worker/` listens on `$PORT` (8000 when unset). `GET /sleep?s=<seconds>` waits, then
  returns `{"worker": $RUNPOD_POD_ID}`.
- Both wait `INIT_SECONDS` (default 0) before they are ready, standing in for a model
  load: the queue worker before its first poll, the load-balanced worker by answering
  `/ping` with 204 (initializing) until then.

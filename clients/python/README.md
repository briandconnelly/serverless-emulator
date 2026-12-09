# testcontainers-runpod-serverless

A [Testcontainers](https://testcontainers-python.readthedocs.io/) module that runs the
serverless emulator in Docker and drives its control API (`/_emulator/v1`, port 8001).

```python
from testcontainers_runpod_serverless import RunpodServerlessEmulator

with RunpodServerlessEmulator() as emulator:
    emulator.control.set_default_behavior(endpoint_id, {"outcome": "FAILED"})
    emulator.control.advance(1_000)  # manual clock (the default)
```

`RunpodServerlessEmulator(image=None, *, api_key="test-key", clock="manual", strict=True,
control_token=None, **kwargs)`:

- The image is `DEFAULT_IMAGE` unless `image` or the `SERVERLESS_EMULATOR_IMAGE`
  environment variable says otherwise.
- `clock` is `"manual"` or `"real"`, `strict` toggles strict mode, and `api_key` becomes
  `EMULATOR_API_KEY`.
- A control token is always set: `None` generates a random one, an empty string raises
  `ValueError`.
- `management_url` (`http://<host>:<port>`), `jobs_url` (`management_url + "/v2"`),
  `control_url` and `control` (an `EmulatorControl`) are available once started.
  `start()` waits up to 30 s for the control health check.
- A non-2xx control answer raises `EmulatorControlError(status, problem)`.

## Control port

The control port (8001) is published to `127.0.0.1` only, on a Docker-assigned port. With a
remote Docker host it is therefore unreachable by design; use a local Docker daemon.

## Load-balanced endpoints

`emulator.lb_url(endpoint_id)` is the endpoint's base URL (`<api origin>/_lb/v1/<id>`);
call paths under it with `Authorization: Bearer <api_key>`. For a WebSocket, use the same
URL with the `ws://` scheme and send the `Authorization` header in the handshake.

```python
import httpx

auth = {"Authorization": f"Bearer {emulator.api_key}"}
control = emulator.control
worker_id = control.register_lb_worker(endpoint_id, "http://worker:80")
control.wait_lb_worker_ready(endpoint_id, worker_id)
response = httpx.get(emulator.lb_url(endpoint_id) + "/hello", headers=auth)

# Or script the responses instead of running a worker:
control.queue_lb_behaviors(endpoint_id, [{"status": 200, "body": {"ok": True}}])
```

- Register a worker by its Docker network alias (put both containers on one network) or by
  `host.docker.internal` for a server on the host. The emulator, not your test process,
  connects to the URL.
- A worker URL is an origin (scheme, host and port). `lb_url` addresses an endpoint by path
  prefix, not by host, so all endpoints share one origin: root-relative links and redirects
  in responses leave the prefix, and cookies with `Path=/` are shared. Build URLs as
  `lb_url(id) + path`.
- The LB control routes require the control token. The container generates one by default,
  and `emulator.control` sends it.
- The LB routes need an image built from this repository until a release includes them.
  Build it (`docker build -t serverless-emulator:dev .`) and pass `image=` or set
  `SERVERLESS_EMULATOR_IMAGE`.

## Using the Runpod SDK

Install the `sdk` extra (`testcontainers-runpod-serverless[sdk]`), then call
`emulator.configure_sdk()` before constructing any `runpod.Endpoint`. It sets
`RUNPOD_API_KEY`, `RUNPOD_API_BASE_URL` and `RUNPOD_ENDPOINT_BASE_URL` in `os.environ` and
the `runpod.api_key` and `runpod.endpoint_url_base` module globals. An `Endpoint` built
earlier keeps its old URL. `configure_sdk()` changes process-wide state and does not undo
it; restore it yourself in test teardown if you need to.

### Running a worker

No published image supports workers yet: build one from this repository
(`docker build -t serverless-emulator:dev .`) and pass it as `image`, or set
`SERVERLESS_EMULATOR_IMAGE`. For an existing queue-based endpoint, set its default behavior
to `external` and pass `worker_env()` to the worker process before it imports `runpod`.

```python
with RunpodServerlessEmulator(image="serverless-emulator:dev", clock="real") as emulator:
    # Create the endpoint and use its ID here.
    emulator.control.set_default_behavior(endpoint_id, {"worker": "external"})
    env = emulator.worker_env(endpoint_id)
    # Pass env along with the worker's usual environment when launching it.
```

For a worker in another container, pass an `api_origin` it can reach: with Docker
Desktop, `http://host.docker.internal:<mapped-api-port>`; elsewhere, put both containers
on one Docker network and use the emulator's name and port 8000. Call `worker_env()` once per worker
to give each worker its own ID. Run the worker in a container without
`~/.runpod/config.toml` or set `HOME` to an empty directory. The SDK uses a configured
profile's key in preference to `RUNPOD_AI_API_KEY`.

## Waiting on the manual clock

The SDK polls on wall-clock time, so a call that blocks on the emulator's clock
(`Endpoint.run_sync`) needs a thread: start it, wait (bounded) until
`emulator.control.pending_runsync() == 1`, then `emulator.control.advance(ms)`. For
`Job.output`, advance first; the SDK's next poll sees the result. The
[sample app](../../examples/sample_app/README.md) tests show both patterns, plus retry,
timeout and cancel.

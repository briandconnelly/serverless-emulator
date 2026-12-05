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

## Using the Runpod SDK

Install the `sdk` extra (`testcontainers-runpod-serverless[sdk]`), then call
`emulator.configure_sdk()` before constructing any `runpod.Endpoint`. It sets
`RUNPOD_API_KEY`, `RUNPOD_API_BASE_URL` and `RUNPOD_ENDPOINT_BASE_URL` in `os.environ` and
the `runpod.api_key` and `runpod.endpoint_url_base` module globals. An `Endpoint` built
earlier keeps its old URL. `configure_sdk()` changes process-wide state and does not undo
it; restore it yourself in test teardown if you need to.

## Waiting on the manual clock

The SDK polls on wall-clock time, so a call that blocks on the emulator's clock
(`Endpoint.run_sync`) needs a thread: start it, wait (bounded) until
`emulator.control.pending_runsync() == 1`, then `emulator.control.advance(ms)`. For
`Job.output`, advance first; the SDK's next poll sees the result. The
[sample app](../../examples/sample_app/README.md) tests show both patterns, plus retry,
timeout and cancel.

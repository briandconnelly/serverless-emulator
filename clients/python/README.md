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
  `control_url`, `control` (an `EmulatorControl`), `network` and `internal_api_origin`
  are available once started.
  `start()` waits up to 30 s for the control health check.
- A non-2xx control answer raises `EmulatorControlError(status, problem)`.

## Control port

The control port (8001) is published to `127.0.0.1` only, on a Docker-assigned port. With a
remote Docker host it is therefore unreachable by design; use a local Docker daemon.

## Deploying an endpoint

`deploy_endpoint` creates an endpoint and starts its workers as real containers, so a test
talks only to the endpoint, as on Runpod. It needs an emulator image built from this
repository until a release includes the route it uses: build one
(`docker build -t serverless-emulator:dev .`) and pass it as `image=`, or set
`SERVERLESS_EMULATOR_IMAGE`. With an older image, `deploy_endpoint` says so before it
starts any container.

```python
import httpx
from testcontainers_runpod_serverless import RunpodServerlessEmulator

body = {
    "name": "my-endpoint",
    "image": "my-worker:dev",  # a tag Docker can run; build it first
    "type": "QUEUE",
    "cpu": [{"id": "cpu3c", "vcpuCount": 2}],
    "scaling": {"type": "QUEUE_DELAY", "queueDelay": 4},
    "workers": {"max": 1},
}
with RunpodServerlessEmulator(image="serverless-emulator:dev") as emulator:
    with emulator.deploy_endpoint(body) as deployment:
        auth = {"Authorization": f"Bearer {emulator.api_key}"}
        job = httpx.post(f"{deployment.url}/run", json={"input": {}}, headers=auth).json()
```

`deploy_endpoint(body, *, volumes=(), gpu=False, wait=True, ready_timeout=300.0)`:

- `body` is a management create body, sent unchanged. A queue-based endpoint's default
  behavior becomes `{"worker": "external"}`, so its jobs go to the fleet. The workers launch from the
  **created endpoint**: its `image`, `env`, `entrypoint` and `cmd`, including what a
  `templateId` supplies. Platform variables win over the endpoint's `env`: `RUNPOD_POD_ID`,
  `RUNPOD_ENDPOINT_ID` and, on a queue-based endpoint, the worker variables
  `worker_env()` returns. A load-balanced worker gets `PORT` and `PORT_HEALTH` (each
  defaulting to 80) and is health-checked at `/ping` on `PORT_HEALTH`, as on Runpod,
  whatever `HEALTH_CHECK_PATH` says.
- The fleet is `workers.max` containers (the spec default is 3), fixed at deploy time.
  Every worker loads its own copy of a model, so set `{"max": 1}` for GPU images.
- With `wait=True` it returns once every worker is ready. A queue-based worker is ready
  once it has begun polling for jobs (`control.workers(id)`), not when its handler is warm
  or while it stays alive; load models before `runpod.serverless.start()`, since the SDK
  runs its own startup work concurrently with polling. A load-balanced worker is ready
  when its health check answers 200.
- With `wait=False` it returns at once, so requests see the real cold start. Under the
  manual clock the emulator does not poll load-balanced health in the background: a
  request sent before readiness waits until `deployment.wait_ready()`, whose checks make
  the worker ready.
- `volumes` is a list of `(host path or volume, container path, mode)` mounted into every
  worker, for example `[("/home/me/.cache/huggingface", "/root/.cache/huggingface", "rw")]`
  for a model cache. `gpu=True` gives every worker all GPUs and needs Docker's nvidia
  runtime.
- Worker images must not contain `~/.runpod/config.toml`: the SDK prefers its key over
  `RUNPOD_AI_API_KEY`.
- If any step fails, `deploy_endpoint` removes the containers and deletes the endpoint,
  then re-raises. A `TimeoutError` names the workers that weren't ready and ends with
  their last log lines.

The returned `Deployment` has `id`, `type`, `endpoint` (the create response), `url`
(`<jobs_url>/<id>` for queue-based, `lb_url(id)` for load-balanced), `worker_ids`,
`wait_ready(timeout=None)`, `logs(worker_id)` and `delete()`. `delete()` is idempotent, and
the context manager calls it; `emulator.stop()` deletes any deployment still live. A
deleted endpoint's name stays reserved for the emulator's lifetime, so give each
deployment a unique `name`. Worker containers carry the labels `LABEL_ENDPOINT` and
`LABEL_WORKER`, and worker ids are `<endpoint id>-w<n>`.

Workers reach the emulator on its Docker network: `emulator.network` is the caller's
network (`with_network(...)`) or one the emulator creates and removes, and
`emulator.internal_api_origin` is `http://serverless-emulator:8000` unless you set your
own network alias. To run two emulators on one network of yours, give each its own alias
(`with_network_aliases(...)`), or their workers can reach the wrong one.

Not emulated: autoscaling (`workers.min`, scale-up and idle scale-down), and resizing the
fleet after a `PATCH` changes `workers.max`.

## Load-balanced endpoints

`emulator.lb_url(endpoint_id)` is the endpoint's base URL (`<api origin>/_lb/v1/<id>`);
call paths under it with `Authorization: Bearer <api_key>`. For a WebSocket, use the same
URL with the `ws://` scheme and send the `Authorization` header in the handshake.

`deploy_endpoint` starts and registers workers for you. To wire a worker yourself:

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

### Wiring workers yourself

[`deploy_endpoint`](#deploying-an-endpoint) starts worker containers for you. To run a
worker another way (a local process, or a container you manage), set the endpoint's default
behavior to `external` and pass `worker_env()` to the worker process before it imports
`runpod`. No published image supports workers yet: build one from this repository
(`docker build -t serverless-emulator:dev .`) and pass it as `image`, or set
`SERVERLESS_EMULATOR_IMAGE`.

```python
with RunpodServerlessEmulator(image="serverless-emulator:dev", clock="real") as emulator:
    # Create the endpoint and use its ID here.
    emulator.control.set_default_behavior(endpoint_id, {"worker": "external"})
    env = emulator.worker_env(endpoint_id)
    # Pass env along with the worker's usual environment when launching it.
```

For a worker in another container, pass an `api_origin` it can reach: with Docker
Desktop, `http://host.docker.internal:<mapped-api-port>`; elsewhere, put both containers
on the emulator's `network` and use `internal_api_origin`. Call `worker_env()` once per worker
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

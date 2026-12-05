# serverless-emulator

A local emulator of Runpod Serverless's REST APIs, so test suites can deploy endpoints and
submit jobs without a Runpod account, GPUs or spend.

This is an exploration, not an official Runpod project. See [docs/design.md](docs/design.md).

## Status

Early. The management API for templates and queue-based endpoints works. The job API
works for queue endpoints; see the matrix.

## Quickstart

```sh
docker run --rm -p 8000:8000 -p 8001:8001 serverless-emulator:dev
curl localhost:8001/_emulator/v1/health
```

The image is not published yet; build it locally with `docker build -t serverless-emulator:dev .`.
The build fetches the pinned OpenAPI document and checks its SHA-256. To build from a copy
you already have, fetch it once and pass its directory as the `spec` build context:

```sh
uv run python scripts/fetch_spec.py --dest .cache/spec/openapi.json
docker build --build-context spec=.cache/spec -t serverless-emulator:dev .
```

## Configuration

Environment variables, all optional:

| Variable | Default | Meaning |
| --- | --- | --- |
| `EMULATOR_API_KEY` | unset | If set, the key must equal it: as `Authorization: Bearer <key>` on every API route, or also as the bare `Authorization: <key>` on job routes (management is bearer-only). Unset: any well-formed `Authorization: Bearer <token>` is accepted. |
| `EMULATOR_PUBLIC_URL` | unset | Base of the `requestUrls` the emulator returns (trailing `/` stripped). Unset: built from the request's `Host` header. |
| `EMULATOR_STRICT` | on | Strict mode. Only `0` or `false` (any case) turn it off. |
| `EMULATOR_CLOCK` | `real` | `real` or `manual`; any other value exits at startup. `manual`: time moves only via the control API's `clock/advance`. |
| `EMULATOR_CONTROL_TOKEN` | unset | If set, control API calls (port 8001) must send it in `X-Emulator-Control-Token`. |
| `EMULATOR_SPEC_PATH` | unset (the image sets `/opt/spec/openapi.json`) | Read the OpenAPI document from this file instead of the cache; its digest is still checked. |
| `EMULATOR_CACHE_DIR` | `~/.cache/serverless-emulator` | Where the verified OpenAPI document is cached when `EMULATOR_SPEC_PATH` is unset. |

## Control API

On the control port (8001), under `/_emulator/v1`. Errors are `application/problem+json`;
an unknown endpoint or job id is 404, an invalid body is 422.

| Route | Effect |
| --- | --- |
| `PUT /endpoints/{id}/default-behavior` | Set the behavior every new job gets (body: a behavior). |
| `POST /endpoints/{id}/behaviors` | Queue behaviors (body: a non-empty list); each new job takes the next one first. |
| `POST /jobs/{job_id}/retry-behavior` | The behavior for that job's next retry. |
| `GET /endpoints/{id}/jobs` | `{"jobs": [...]}`: request (`s3Config` redacted), history, attempt, removal. |
| `GET /clock` | `{"mode", "nowMs", "pendingRunsync"}`; wait for `pendingRunsync` before advancing. |
| `POST /clock/advance` | Body `{"ms": n}`; manual clock only (409 otherwise). |
| `POST /reset` | Clear templates, endpoints, jobs and scripted behaviors (204). |

A behavior is `{"queueDelayMs", "executionMs", "outcome": "COMPLETED"|"FAILED", "output",
"error"}`, every key optional. With nothing scripted, a job completes at once and echoes its
`input`.

## Compatibility

Unsupported management features return `501` in strict mode (and always for the blocking
rows) and otherwise succeed with an `X-Emulator-Warning` header. The job API works for queue
endpoints, except `stream` and `status-sync`, which return `501` whatever the strict
setting. Regenerate the table with `uv run python scripts/render_matrix.py`.

`management.rule.*` rows are request rules the Runpod API states in prose (listed with
their spec sentences in [docs/design.md](docs/design.md#management-prose-rules)). The
`ignored` ones need Runpod's GPU/CPU catalog or account state (GPU type and vCPU validity,
CPU disk limits, network volumes per data center, ECR delegations, FlashBoot tier limits),
so the emulator accepts requests that Runpod may reject with 400 or 409 and says so in
`X-Emulator-Warning`.

<!-- matrix:start -->
| Feature | Surface | Status |
| --- | --- | --- |
| `jobs.cancel` | jobs | supported |
| `jobs.field.lowPriority` | jobs | unsupported |
| `jobs.field.s3Config` | jobs | unsupported |
| `jobs.field.webhook` | jobs | unsupported |
| `jobs.health` | jobs | supported |
| `jobs.policy.executionTimeout` | jobs | supported (assumed) |
| `jobs.policy.ttl` | jobs | supported (assumed) |
| `jobs.purge-queue` | jobs | supported |
| `jobs.retention` | jobs | supported (assumed) |
| `jobs.retry` | jobs | supported (assumed) |
| `jobs.run` | jobs | supported |
| `jobs.runsync` | jobs | supported |
| `jobs.status` | jobs | supported |
| `jobs.status-sync` | jobs | unsupported |
| `jobs.stream` | jobs | unsupported |
| `management.endpoints.catalog-ids` | management | ignored |
| `management.endpoints.create` | management | supported |
| `management.endpoints.delete` | management | supported |
| `management.endpoints.get` | management | supported |
| `management.endpoints.list` | management | supported |
| `management.endpoints.list.filters` | management | unsupported |
| `management.endpoints.type.LOAD_BALANCER` | management | unsupported |
| `management.endpoints.update` | management | supported |
| `management.rule.args-command-agree` | management | supported |
| `management.rule.compute-exactly-one` | management | supported |
| `management.rule.compute-family-immutable` | management | supported |
| `management.rule.cpu-disk-limit` | management | ignored |
| `management.rule.cpu-vcpu-flavor` | management | ignored |
| `management.rule.cpu-vcpu-power-of-two` | management | supported |
| `management.rule.cuda-exclusive` | management | supported |
| `management.rule.ecr-delegation` | management | ignored |
| `management.rule.endpoint-name-reserved` | management | supported |
| `management.rule.flashboot-tier-limit` | management | ignored |
| `management.rule.gpu-excluded-types-catalog` | management | ignored |
| `management.rule.idle-timeout-request-count` | management | supported |
| `management.rule.mounts-one-kind` | management | supported |
| `management.rule.network-volume-per-data-center` | management | ignored |
| `management.rule.network-volumes-agree` | management | supported |
| `management.templates.create` | management | supported |
| `management.templates.delete` | management | supported |
| `management.templates.get` | management | supported |
| `management.templates.list` | management | supported |
| `management.templates.update` | management | supported |

*(assumed)*: supported by a rule the live probe did not settle; see [Probed rules](docs/design.md#probed-rules).
<!-- matrix:end -->

## License

MIT

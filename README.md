# serverless-emulator

A local emulator of Runpod Serverless's REST APIs, so test suites can deploy endpoints and
submit jobs without a Runpod account, GPUs or spend.

This is an exploration, not an official Runpod project. See [docs/design.md](docs/design.md).

## Status

Early scaffold. The API app (port 8000) and the control app (port 8001) start; the
management and job APIs are not implemented yet.

## Quickstart

```sh
docker run --rm -p 8000:8000 -p 8001:8001 serverless-emulator:dev
curl localhost:8001/_emulator/v1/health
```

The image is not published yet; build it locally with `docker build -t serverless-emulator:dev .`.

## Compatibility

Unsupported features return `501` in strict mode (and always for the blocking rows) and
otherwise succeed with an `X-Emulator-Warning` header. Regenerate the table with
`uv run python scripts/render_matrix.py`.

`management.rule.*` rows are request rules the Runpod API states in prose (listed with
their spec sentences in [docs/design.md](docs/design.md#management-prose-rules)). The
`ignored` ones need Runpod's GPU/CPU catalog or account state (GPU type and vCPU validity,
CPU disk limits, network volumes per data center, ECR delegations, FlashBoot tier limits),
so the emulator accepts requests that Runpod may reject with 400 or 409 and says so in
`X-Emulator-Warning`.

<!-- matrix:start -->
| Feature | Surface | Status |
| --- | --- | --- |
| `jobs.cancel` | jobs | unsupported |
| `jobs.field.lowPriority` | jobs | unsupported |
| `jobs.field.s3Config` | jobs | unsupported |
| `jobs.field.webhook` | jobs | unsupported |
| `jobs.health` | jobs | unsupported |
| `jobs.purge-queue` | jobs | unsupported |
| `jobs.retry` | jobs | unsupported |
| `jobs.run` | jobs | unsupported |
| `jobs.runsync` | jobs | unsupported |
| `jobs.status` | jobs | unsupported |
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
| `management.rule.args-shape` | management | supported |
| `management.rule.compute-exactly-one` | management | supported |
| `management.rule.compute-family-immutable` | management | supported |
| `management.rule.cpu-disk-limit` | management | ignored |
| `management.rule.cpu-vcpu-flavor` | management | ignored |
| `management.rule.cpu-vcpu-power-of-two` | management | supported |
| `management.rule.cuda-exclusive` | management | supported |
| `management.rule.ecr-delegation` | management | ignored |
| `management.rule.flashboot-tier-limit` | management | ignored |
| `management.rule.gpu-excluded-types-catalog` | management | ignored |
| `management.rule.idle-timeout-request-count` | management | supported |
| `management.rule.mounts-one-kind` | management | supported |
| `management.rule.network-volume-per-data-center` | management | ignored |
| `management.rule.network-volumes-agree` | management | supported |
| `management.rule.template-delete-bound` | management | supported |
| `management.templates.create` | management | supported |
| `management.templates.delete` | management | supported |
| `management.templates.get` | management | supported |
| `management.templates.list` | management | supported |
| `management.templates.update` | management | supported |
<!-- matrix:end -->

## License

MIT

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
| `management.endpoints.create` | management | unsupported |
| `management.endpoints.delete` | management | unsupported |
| `management.endpoints.get` | management | unsupported |
| `management.endpoints.list` | management | unsupported |
| `management.endpoints.list.filters` | management | unsupported |
| `management.endpoints.type.LOAD_BALANCER` | management | unsupported |
| `management.endpoints.update` | management | unsupported |
| `management.templates.create` | management | unsupported |
| `management.templates.delete` | management | unsupported |
| `management.templates.get` | management | unsupported |
| `management.templates.list` | management | unsupported |
| `management.templates.update` | management | unsupported |
<!-- matrix:end -->

## License

MIT

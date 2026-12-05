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

## License

MIT

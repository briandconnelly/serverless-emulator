"""Run the conformance LB handler the way a load-balanced worker runs.

Environment (Runpod's documented LB worker variables, plus two probe switches):

- `PORT` (default 80): the data port, serving every route.
- `PORT_HEALTH` (default 80): the health port. When it differs from `PORT`, a second
  server there serves only the health route.
- `HEALTH_CHECK_PATH` (default `/ping`): the health route's path.
- `INIT_SECONDS` (default 0): the health route answers 204 for this long after start.
- `DATA_PORT_DISABLED` (`1`): serve only the health listener, so the worker looks
  healthy while requests to the data port fail.
"""

import asyncio
import os
from collections.abc import Mapping

import uvicorn
from fastapi import FastAPI

from .app import create_app


def _health_only(app: FastAPI, health_path: str) -> FastAPI:
    """An app serving `app`'s health route alone, sharing its state."""
    health = FastAPI()
    for route in app.router.routes:
        if getattr(route, "path", None) == health_path:
            health.router.routes.append(route)
    return health


def serve(env: Mapping[str, str]) -> None:
    """Serve until interrupted, per the environment described in the module docstring."""
    port = int(env.get("PORT", "80"))
    health_port = int(env.get("PORT_HEALTH", "80"))
    health_path = env.get("HEALTH_CHECK_PATH", "/ping")
    app = create_app(health_path=health_path, init_seconds=float(env.get("INIT_SECONDS", "0")))
    data_enabled = env.get("DATA_PORT_DISABLED") != "1"

    apps: list[tuple[FastAPI, int]] = []
    if data_enabled:
        apps.append((app, port))
    if health_port != port or not data_enabled:
        apps.append((_health_only(app, health_path), health_port))
    # All interfaces: the platform reaches the container's ports from outside it.
    servers = [
        uvicorn.Server(uvicorn.Config(served, host="0.0.0.0", port=listen, log_level="info"))
        for served, listen in apps
    ]

    async def run() -> None:
        await asyncio.gather(*(server.serve() for server in servers))

    asyncio.run(run())


def main() -> None:
    serve(os.environ)


if __name__ == "__main__":
    main()

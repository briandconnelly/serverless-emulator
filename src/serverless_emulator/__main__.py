import asyncio
import sys

import uvicorn

from serverless_emulator.app import EmulatorState, create_api_app, create_control_app
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.spec import Spec, SpecError, load_spec

API_PORT = 8000
CONTROL_PORT = 8001


async def serve(config: EmulatorConfig, spec: Spec) -> None:
    state = EmulatorState(spec=spec)
    servers = [
        uvicorn.Server(
            uvicorn.Config(create_api_app(config, state), host="0.0.0.0", port=API_PORT)
        ),
        uvicorn.Server(
            uvicorn.Config(create_control_app(config, state), host="0.0.0.0", port=CONTROL_PORT)
        ),
    ]
    await asyncio.gather(*(server.serve() for server in servers))


def main() -> None:
    try:
        config = EmulatorConfig.from_env()
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        sys.exit(2)
    try:
        spec = load_spec(path=config.spec_path)
    except SpecError as exc:
        print(f"error: {exc}", file=sys.stderr)
        sys.exit(2)
    asyncio.run(serve(config, spec))


if __name__ == "__main__":
    main()

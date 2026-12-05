import asyncio

import uvicorn

from serverless_emulator.app import EmulatorState, create_api_app, create_control_app
from serverless_emulator.config import EmulatorConfig

API_PORT = 8000
CONTROL_PORT = 8001


async def serve() -> None:
    config = EmulatorConfig.from_env()
    state = EmulatorState()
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
    asyncio.run(serve())


if __name__ == "__main__":
    main()

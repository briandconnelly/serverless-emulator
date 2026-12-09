import asyncio
import logging
import signal
import socket
import sys
from collections.abc import Callable
from types import FrameType

import uvicorn

from serverless_emulator.app import EmulatorState, create_api_app, create_control_app
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.lb.health import HealthPoller
from serverless_emulator.lb.log import LbAccessFilter
from serverless_emulator.spec import Spec, SpecError, load_spec

API_PORT = 8000
CONTROL_PORT = 8001


class EmulatorServer(uvicorn.Server):
    """A uvicorn server whose exit request runs `on_exit` on its serving loop.

    `handle_exit` runs in a signal handler, so it does no work itself: it schedules one
    callback on the loop (plan, Concurrency contract, "Shutdown").
    """

    def __init__(self, config: uvicorn.Config, on_exit: Callable[[int], None]) -> None:
        super().__init__(config)
        self._on_exit = on_exit
        self._loop: asyncio.AbstractEventLoop | None = None

    async def serve(self, sockets: list[socket.socket] | None = None) -> None:
        self._loop = asyncio.get_running_loop()
        await super().serve(sockets)

    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        if self._loop is None:  # not serving yet: nothing to drain
            self.should_exit = True
            return
        self._loop.call_soon_threadsafe(self._on_exit, sig)


class Emulator:
    """Both servers and the scheduler they share; `serve` runs them until an exit signal."""

    def __init__(
        self,
        config: EmulatorConfig,
        spec: Spec,
        *,
        host: str = "0.0.0.0",
        api_port: int = API_PORT,
        control_port: int = CONTROL_PORT,
    ) -> None:
        access_logger = logging.getLogger("uvicorn.access")
        if not any(isinstance(item, LbAccessFilter) for item in access_logger.filters):
            access_logger.addFilter(LbAccessFilter())
        self.state = EmulatorState.create(config, spec)
        self.health_poller = HealthPoller(self.state.lb, self.state.lb_timings)
        self.api_server = EmulatorServer(
            uvicorn.Config(create_api_app(config, self.state), host=host, port=api_port),
            self._request_exit,
        )
        self.control_server = EmulatorServer(
            uvicorn.Config(create_control_app(config, self.state), host=host, port=control_port),
            self._request_exit,
        )
        self._exiting = False

    def _request_exit(self, sig: int) -> None:
        """On the serving loop: stop the scheduler, then let both servers drain and exit.

        Shutting the scheduler down first answers every pending /runsync with 503, so a
        waiter on the manual clock cannot hold uvicorn's drain.
        """
        servers = (self.api_server, self.control_server)
        if self._exiting:
            if sig == signal.SIGINT:  # a second Ctrl-C skips the drain, as in uvicorn
                for server in servers:
                    server.force_exit = True
            return
        self._exiting = True
        self.state.lb.shutdown()
        self.state.scheduler.shutdown()
        for server in servers:
            server.should_exit = True

    async def serve(self) -> None:
        self.state.scheduler.start()
        if not self.state.scheduler.is_manual:
            self.health_poller.start()
        try:
            await asyncio.gather(self.api_server.serve(), self.control_server.serve())
        finally:
            # Off the loop: stop joins the polling thread, with a bounded timeout.
            await asyncio.to_thread(self.health_poller.stop)
            self.state.scheduler.shutdown()
            await self.state.relay.aclose()


async def serve(config: EmulatorConfig, spec: Spec) -> None:
    await Emulator(config, spec).serve()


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

from dataclasses import dataclass, field

from fastapi import Depends, FastAPI

from serverless_emulator.auth import require_bearer, require_control_token, require_job_auth
from serverless_emulator.clock import Clock, ManualClock, make_clock
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.control import routes as control_routes
from serverless_emulator.errors import install_error_handlers
from serverless_emulator.jobs import openai as openai_routes
from serverless_emulator.jobs import routes as job_routes
from serverless_emulator.jobs.behaviors import BehaviorSelector, ScriptedBehaviors
from serverless_emulator.jobs.scheduler import Scheduler
from serverless_emulator.kinds import LB_PREFIX
from serverless_emulator.lb import control as lb_control_routes
from serverless_emulator.lb.dispatch import LbPlatform
from serverless_emulator.lb.health import LbTimings
from serverless_emulator.lb.ingress import create_lb_ingress
from serverless_emulator.lb.relay import Relay
from serverless_emulator.management import endpoints, templates
from serverless_emulator.spec import Spec
from serverless_emulator.store import Store
from serverless_emulator.worker import routes as worker_routes


@dataclass
class EmulatorState:
    """Mutable server state. Every init field must have a default; the scheduler is built
    over this state's clock, store and behaviors."""

    spec: Spec | None = None
    store: Store = field(default_factory=Store)
    clock: Clock = field(default_factory=ManualClock)
    behaviors: BehaviorSelector = field(default_factory=ScriptedBehaviors)
    lb_timings: LbTimings = field(default_factory=LbTimings)
    relay: Relay = field(default_factory=Relay)
    scheduler: Scheduler = field(init=False)
    lb: LbPlatform = field(init=False)

    def __post_init__(self) -> None:
        self.scheduler = Scheduler(self.clock, self.store, self.behaviors)
        self.lb = LbPlatform(self.scheduler, self.store, self.lb_timings)

    @classmethod
    def create(
        cls,
        config: EmulatorConfig,
        spec: Spec | None,
        *,
        behaviors: BehaviorSelector | None = None,
    ) -> "EmulatorState":
        """State for a server: the clock `config.clock` names, the given behavior selector
        (scripted behaviors by default)."""
        return cls(
            spec=spec,
            clock=make_clock(config.clock),
            behaviors=ScriptedBehaviors() if behaviors is None else behaviors,
        )


def create_api_app(config: EmulatorConfig, state: EmulatorState) -> FastAPI:
    # Auth is per router: management is bearer-only, the job API also takes the bare key.
    # Unknown paths match no route and 404 before any dependency runs.
    app = FastAPI(
        title="serverless-emulator API",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    app.state.config = config
    app.state.emulator = state
    install_error_handlers(app)
    # The raw ASGI mount preserves LB paths and streams; it cannot shadow any `/v2` route.
    app.mount(LB_PREFIX, create_lb_ingress(config, state))
    bearer = [Depends(require_bearer(config))]
    app.include_router(templates.router, dependencies=bearer)
    # Management routes first, so `/v2/serverless/...` never matches a job route.
    app.include_router(endpoints.router, dependencies=bearer)
    job_auth = [Depends(require_job_auth(config))]
    app.include_router(job_routes.router, dependencies=job_auth)
    app.include_router(openai_routes.router, dependencies=job_auth)
    # Workers authenticate as job clients do: anyone with the key can act as a worker.
    app.include_router(worker_routes.router, dependencies=job_auth)
    return app


def create_control_app(config: EmulatorConfig, state: EmulatorState) -> FastAPI:
    app = FastAPI(
        title="serverless-emulator control",
        docs_url=None,
        redoc_url=None,
        dependencies=[Depends(require_control_token(config))],
    )
    app.state.config = config
    app.state.emulator = state
    install_error_handlers(app)

    @app.get("/_emulator/v1/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    app.include_router(control_routes.router)
    app.include_router(lb_control_routes.router)
    return app

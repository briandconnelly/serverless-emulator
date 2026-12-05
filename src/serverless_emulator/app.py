from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field

from fastapi import APIRouter, Depends, FastAPI

from serverless_emulator.auth import require_bearer, require_control_token
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.errors import install_error_handlers
from serverless_emulator.management import endpoints, templates
from serverless_emulator.registry import check_feature
from serverless_emulator.spec import Spec
from serverless_emulator.store import Store


@dataclass
class EmulatorState:
    """Mutable server state. Every field must have a default."""

    spec: Spec | None = None
    store: Store = field(default_factory=Store)


def create_api_app(config: EmulatorConfig, state: EmulatorState) -> FastAPI:
    # App-level dependencies attach to every route registered afterwards, so future
    # routers get bearer auth automatically. Unknown paths match no route and 404
    # before any dependency runs.
    app = FastAPI(
        title="serverless-emulator API",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        dependencies=[Depends(require_bearer(config))],
    )
    app.state.config = config
    app.state.emulator = state
    install_error_handlers(app)
    app.include_router(templates.router)
    # Management routes first, so `/v2/serverless/...` never matches a job route.
    app.include_router(endpoints.router)
    app.include_router(_job_stub_router())
    return app


# (method, path under /v2/{endpoint_id}, registry row) for each documented job operation.
_JOB_ROUTES = (
    ("POST", "run", "jobs.run"),
    ("POST", "runsync", "jobs.runsync"),
    ("GET", "status/{job_id}", "jobs.status"),
    ("GET", "status-sync/{job_id}", "jobs.status-sync"),
    ("GET", "stream/{job_id}", "jobs.stream"),
    ("POST", "cancel/{job_id}", "jobs.cancel"),
    ("POST", "retry/{job_id}", "jobs.retry"),
    ("POST", "purge-queue", "jobs.purge-queue"),
    ("GET", "health", "jobs.health"),
)


def _job_stub_router() -> APIRouter:
    """Answer each documented job operation with 501 until the job API exists."""
    router = APIRouter()
    for method, path, feature_id in _JOB_ROUTES:
        router.add_api_route(f"/v2/{{endpoint_id}}/{path}", _job_stub(feature_id), methods=[method])
    return router


def _job_stub(feature_id: str) -> Callable[[], Awaitable[None]]:
    async def stub() -> None:
        # Strict regardless of config: the operation cannot run at all yet.
        check_feature(feature_id, strict=True)
        raise RuntimeError(f"{feature_id} is supported but has no route")

    return stub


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

    return app

from dataclasses import dataclass, field

from fastapi import Depends, FastAPI

from serverless_emulator.auth import require_bearer, require_control_token
from serverless_emulator.config import EmulatorConfig
from serverless_emulator.errors import install_error_handlers
from serverless_emulator.management import templates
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

    return app

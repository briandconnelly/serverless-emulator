from dataclasses import dataclass
from http import HTTPStatus

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from serverless_emulator.config import EmulatorConfig
from serverless_emulator.spec import Spec

PROBLEM_JSON = "application/problem+json"


@dataclass
class EmulatorState:
    """Mutable server state. Every field must have a default."""

    spec: Spec | None = None


async def _problem(request: Request, exc: StarletteHTTPException) -> JSONResponse:
    # Task 4 generalizes this into a shared problem+json error handler.
    return JSONResponse(
        {
            "title": HTTPStatus(exc.status_code).phrase,
            "status": exc.status_code,
            "detail": str(exc.detail),
        },
        status_code=exc.status_code,
        media_type=PROBLEM_JSON,
    )


def create_api_app(config: EmulatorConfig, state: EmulatorState) -> FastAPI:
    app = FastAPI(title="serverless-emulator API", docs_url=None, redoc_url=None, openapi_url=None)
    app.state.config = config
    app.state.emulator = state
    # Starlette's handler type takes `Exception`; ty rejects a handler typed with a subclass.
    app.add_exception_handler(StarletteHTTPException, _problem)  # ty: ignore[invalid-argument-type]
    return app


def create_control_app(config: EmulatorConfig, state: EmulatorState) -> FastAPI:
    app = FastAPI(title="serverless-emulator control", docs_url=None, redoc_url=None)
    app.state.config = config
    app.state.emulator = state

    @app.get("/_emulator/v1/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    return app

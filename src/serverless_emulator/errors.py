from http import HTTPStatus

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

PROBLEM_JSON = "application/problem+json"


class ProblemError(Exception):
    """An error rendered as an `application/problem+json` response."""

    def __init__(
        self,
        status: int,
        title: str,
        detail: str,
        errors: list[str] | None = None,
        code: str | None = None,
    ) -> None:
        super().__init__(detail)
        self.status = status
        self.title = title
        self.detail = detail
        self.errors = errors
        self.code = code


def problem_response(
    status: int,
    title: str,
    detail: str,
    errors: list[str] | None = None,
    code: str | None = None,
) -> JSONResponse:
    body: dict[str, object] = {"title": title, "status": status, "detail": detail}
    if errors is not None:
        body["errors"] = errors
    if code is not None:
        body["code"] = code
    return JSONResponse(body, status_code=status, media_type=PROBLEM_JSON)


def _reason_phrase(status: int) -> str:
    try:
        return HTTPStatus(status).phrase
    except ValueError:
        return "Error"


async def _handle_problem_error(request: Request, exc: ProblemError) -> JSONResponse:
    return problem_response(exc.status, exc.title, exc.detail, exc.errors, exc.code)


async def _handle_http_exception(request: Request, exc: StarletteHTTPException) -> JSONResponse:
    response = problem_response(exc.status_code, _reason_phrase(exc.status_code), str(exc.detail))
    if exc.headers:
        response.headers.update(exc.headers)
    return response


async def _handle_validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
    errors = [f"{'.'.join(str(part) for part in err['loc'])}: {err['msg']}" for err in exc.errors()]
    return problem_response(
        422, "Unprocessable Entity", "Request failed schema validation.", errors=errors
    )


async def _handle_unexpected(request: Request, exc: Exception) -> JSONResponse:
    # Deliberately generic: never put exception text or a traceback in the body.
    return problem_response(500, "Internal Server Error", "An unexpected error occurred.")


def install_error_handlers(app: FastAPI) -> None:
    """Render every error from `app` as `application/problem+json`."""
    # Starlette's handler type takes `Exception`; ty rejects handlers typed with a subclass.
    app.add_exception_handler(ProblemError, _handle_problem_error)  # ty: ignore[invalid-argument-type]
    app.add_exception_handler(StarletteHTTPException, _handle_http_exception)  # ty: ignore[invalid-argument-type]
    app.add_exception_handler(RequestValidationError, _handle_validation_error)  # ty: ignore[invalid-argument-type]
    app.add_exception_handler(Exception, _handle_unexpected)

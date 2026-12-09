import secrets
from collections.abc import Awaitable, Callable

from fastapi import Request

from serverless_emulator.config import EmulatorConfig
from serverless_emulator.errors import ProblemError

CONTROL_TOKEN_HEADER = "X-Emulator-Control-Token"


def _unauthorized() -> ProblemError:
    return ProblemError(401, "Unauthorized", "Missing or malformed bearer token.")


def _matches(given: str, expected: str) -> bool:
    return secrets.compare_digest(given.encode(), expected.encode())


def require_bearer(config: EmulatorConfig) -> Callable[[Request], Awaitable[None]]:
    """Dependency: `Authorization: Bearer <token>`; token must equal `api_key` if one is set."""

    async def dependency(request: Request) -> None:
        scheme, _, token = request.headers.get("authorization", "").partition(" ")
        if scheme.lower() != "bearer" or not token or token != token.strip() or " " in token:
            raise _unauthorized()
        if config.api_key is not None and not _matches(token, config.api_key):
            raise _unauthorized()

    return dependency


def job_key_ok(value: str, config: EmulatorConfig) -> bool:
    """Whether a raw job `Authorization` value is a valid Bearer or bare API key.

    Both forms are probed (fixture `job_auth_forms`). A value with a space must be the
    bearer form; the key must equal `api_key` if one is set.
    """
    scheme, space, token = value.partition(" ")
    if not space:
        token = value  # the bare key
    elif scheme.lower() != "bearer":
        return False
    if not token or token != token.strip() or " " in token:
        return False
    return config.api_key is None or _matches(token, config.api_key)


def require_job_auth(config: EmulatorConfig) -> Callable[[Request], Awaitable[None]]:
    """Dependency for job routes: `Authorization: Bearer <key>` or the bare key."""

    async def dependency(request: Request) -> None:
        if not job_key_ok(request.headers.get("authorization", ""), config):
            raise _job_unauthorized()

    return dependency


def _job_unauthorized() -> ProblemError:
    return ProblemError(401, "Unauthorized", "Missing or malformed API key.")


def require_control_token(config: EmulatorConfig) -> Callable[[Request], Awaitable[None]]:
    """Dependency: if `control_token` is set, `X-Emulator-Control-Token` must match it."""

    async def dependency(request: Request) -> None:
        if config.control_token is None:
            return
        given = request.headers.get(CONTROL_TOKEN_HEADER, "")
        if not _matches(given, config.control_token):
            raise ProblemError(401, "Unauthorized", "Missing or invalid control token.")

    return dependency

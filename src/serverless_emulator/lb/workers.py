"""Registered load-balancer workers and validation of their upstream URLs."""

from dataclasses import dataclass
from typing import Literal
from urllib.parse import SplitResult, urlsplit, urlunsplit

import httpx

from serverless_emulator.errors import ProblemError

Health = Literal["ready", "initializing", "unhealthy"]

_RUNPOD_HOSTS = ("runpod.ai", "runpod.io", "runpod.net")


@dataclass
class LbWorker:
    endpoint_id: str
    worker_id: str
    url: str
    health_url: str
    max_concurrency: int | None
    generation: int
    order: int
    health: Health
    ever_ready: bool
    in_flight: int


def _invalid(detail: str) -> ProblemError:
    return ProblemError(422, "Unprocessable Entity", detail)


def _split_http_url(url: str) -> SplitResult:
    try:
        parsed = urlsplit(url)
        host = parsed.hostname
        # Accessing port validates it even though validation does not otherwise need it.
        _ = parsed.port
        if (
            parsed.scheme not in ("http", "https")
            or not host
            or parsed.username is not None
            or parsed.password is not None
            or parsed.fragment
        ):
            raise _invalid("Worker URLs must be HTTP(S) URLs without userinfo or a fragment.")
        # Check every host the URL can reach: the `urlsplit` host, and the host httpx
        # connects to for both the URL as given and the form `urlsplit` normalizes it to
        # (an origin is stored that way). httpx applies IDNA, which folds case and Unicode
        # dots (U+3002, U+FF0E, U+FF61) that `urlsplit` keeps, while `urlsplit` strips
        # leading whitespace that leaves httpx with no host at all.
        hosts = [host]
        for form in (url, urlunsplit(parsed)):
            try:
                client_host = httpx.URL(form).host
            except (httpx.InvalidURL, UnicodeError):
                raise _invalid("Worker URL host is not a valid hostname.") from None
            if not client_host:
                raise _invalid("Worker URL host is not a valid hostname.")
            hosts.append(client_host)
        # A percent sign (including httpx's escape of a space) never makes a valid host.
        if any("%" in candidate for candidate in hosts):
            raise _invalid("Worker URL host is not a valid hostname.")
        for candidate in hosts:
            normalized_host = candidate.rstrip(".").lower()
            if any(
                normalized_host == domain or normalized_host.endswith(f".{domain}")
                for domain in _RUNPOD_HOSTS
            ):
                raise _invalid("Worker URLs must not target Runpod hosts.")
        return parsed
    except ValueError:
        raise _invalid("Worker URL is not a valid HTTP(S) URL.") from None


def validate_origin(url: str) -> str:
    """Validate and normalize an HTTP(S) origin, dropping a lone trailing slash."""
    parsed = _split_http_url(url)
    if parsed.path not in ("", "/") or parsed.query:
        raise _invalid("Worker URL must be an origin without a path, query or fragment.")
    return urlunsplit((parsed.scheme, parsed.netloc, "", "", ""))


def validate_health_url(url: str) -> str:
    """Validate a health URL; unlike a worker origin, its path and query are allowed."""
    _split_http_url(url)
    return url


def default_health_url(url: str) -> str:
    return url.rstrip("/") + "/ping"


def health_from_status(status: int | None, ever_ready: bool) -> Health:
    """Map a probe outcome (HTTP status, or None for a connection error or timeout) to health.

    Probed: once a worker has been ready in its generation, any HTTP answer keeps it ready;
    only a connection error or timeout makes it unhealthy.
    """
    if status is None:
        return "unhealthy"
    if ever_ready or status == 200:
        return "ready"
    return "initializing" if status == 204 else "unhealthy"

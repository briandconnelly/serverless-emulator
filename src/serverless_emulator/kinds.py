"""Endpoint kinds: per endpoint `type`, the strategy that builds `requestUrls`."""

from typing import Protocol

from fastapi import Request

from serverless_emulator.config import EmulatorConfig


class EndpointKind(Protocol):
    type: str
    # Registry row gating creation of endpoints of this kind.
    feature_id: str

    def request_urls(self, base_url: str, endpoint_id: str) -> dict[str, str]: ...


class QueueKind:
    type = "QUEUE"
    feature_id = "management.endpoints.create"

    def request_urls(self, base_url: str, endpoint_id: str) -> dict[str, str]:
        base = f"{base_url}/v2/{endpoint_id}"
        # `{job_id}` is a literal placeholder, as in the spec's examples.
        return {
            "run": f"{base}/run",
            "runSync": f"{base}/runsync",
            "status": f"{base}/status/{{job_id}}",
            "stream": f"{base}/stream/{{job_id}}",
            "cancel": f"{base}/cancel/{{job_id}}",
            "retry": f"{base}/retry/{{job_id}}",
            "purgeQueue": f"{base}/purge-queue",
            "health": f"{base}/health",
        }


KINDS: dict[str, EndpointKind] = {"QUEUE": QueueKind()}


def base_url_for(request: Request, config: EmulatorConfig) -> str:
    """The base URL clients reach the emulator on, for `requestUrls`.

    Without `EMULATOR_PUBLIC_URL`, the request's own `Host` header, so URLs work behind
    Docker's randomly mapped ports.
    """
    if config.public_url:
        return config.public_url.rstrip("/")
    return f"{request.url.scheme}://{request.headers['host']}"

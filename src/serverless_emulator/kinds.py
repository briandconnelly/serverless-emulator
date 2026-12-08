"""Endpoint kinds: per endpoint `type`, the strategy that builds `requestUrls` and the job
operations it serves."""

from typing import Protocol

from fastapi import Request

from serverless_emulator.config import EmulatorConfig

LB_PREFIX = "/_lb/v1"


class EndpointKind(Protocol):
    type: str
    # Registry row gating creation of endpoints of this kind.
    feature_id: str
    # Job operations (path segments under `/v2/{endpoint_id}/`) endpoints of this kind serve.
    job_operations: frozenset[str]

    def request_urls(self, base_url: str, record: dict) -> dict[str, str]: ...


class QueueKind:
    type = "QUEUE"
    feature_id = "management.endpoints.create"
    job_operations = frozenset(
        {
            "run",
            "runsync",
            "status",
            "stream",
            "cancel",
            "retry",
            "purge-queue",
            "health",
            "openai",
        }
    )

    def request_urls(self, base_url: str, record: dict) -> dict[str, str]:
        base = f"{base_url}/v2/{record['id']}"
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


def lb_health_path(record: dict) -> str:
    path = record.get("env", {}).get("HEALTH_CHECK_PATH", "/ping")
    return path if path.startswith("/") else f"/{path}"


class LoadBalancerKind:
    type = "LOAD_BALANCER"
    feature_id = "management.endpoints.type.LOAD_BALANCER"
    job_operations = frozenset({"health"})

    def request_urls(self, base_url: str, record: dict) -> dict[str, str]:
        base = f"{base_url}{LB_PREFIX}/{record['id']}"
        return {"base": base, "health": base + lb_health_path(record)}


KINDS: dict[str, EndpointKind] = {
    "QUEUE": QueueKind(),
    "LOAD_BALANCER": LoadBalancerKind(),
}


def base_url_for(request: Request, config: EmulatorConfig) -> str:
    """The base URL clients reach the emulator on, for `requestUrls`.

    Without `EMULATOR_PUBLIC_URL`, the request's own `Host` header, so URLs work behind
    Docker's randomly mapped ports. A missing or empty `Host` (HTTP/1.0 clients) falls back
    to the address the server is listening on.
    """
    if config.public_url:
        return config.public_url.rstrip("/")
    scheme = request.scope.get("scheme", "http")
    host = request.headers.get("host")
    if host:
        return f"{scheme}://{host}"
    server = request.scope.get("server")
    # No server address, or a unix socket (path, None): there is no URL host to use.
    if not server or server[1] is None:
        return f"{scheme}://localhost"
    address, port = server
    if ":" in address:
        address = f"[{address}]"  # IPv6 literal
    return f"{scheme}://{address}:{port}"

"""Helpers shared by the management routers."""

import json
import shlex

from fastapi import Request, Response

from serverless_emulator.errors import ProblemError
from serverless_emulator.registry import check_feature
from serverless_emulator.spec import Spec
from serverless_emulator.store import Store

WARNING_HEADER = "X-Emulator-Warning"


def get_spec(request: Request) -> Spec:
    spec = request.app.state.emulator.spec
    assert spec is not None, "the OpenAPI document is loaded before the app serves requests"
    return spec


def get_store(request: Request) -> Store:
    return request.app.state.emulator.store


def add_warning(response: Response, warning: str) -> None:
    """Append `warning` to the response's `X-Emulator-Warning`, joined with `; `."""
    current = response.headers.get(WARNING_HEADER)
    response.headers[WARNING_HEADER] = f"{current}; {warning}" if current else warning


def gate(request: Request, response: Response, feature_id: str) -> None:
    """Apply strict mode for `feature_id`, turning a returned warning into a header."""
    warning = check_feature(feature_id, request.app.state.config.strict)
    if warning:
        add_warning(response, warning)


def validate_request(spec: Spec, ref: str, body: dict) -> None:
    errors = spec.validate(ref, body)
    if errors:
        raise ProblemError(
            422, "Unprocessable Entity", "Request failed schema validation.", errors=errors
        )


def ensure_valid_resource(spec: Spec, ref: str, resource: dict) -> dict:
    """Return `resource`, or fail with a 500 if the emulator built an invalid one."""
    if spec.validate(ref, resource):
        name = ref.rsplit("/", 1)[-1]
        raise ProblemError(500, "Internal Server Error", f"emulator produced an invalid {name}")
    return resource


def parse_command(args: str) -> tuple[list[str], list[str]]:
    """Deconstruct stored `args` into `(entrypoint, cmd)`."""
    if not args:
        return [], []
    try:
        parsed = json.loads(args)
    except ValueError:
        parsed = None
    if isinstance(parsed, dict) and set(parsed) <= {"entrypoint", "cmd"}:
        parts = [parsed.get("entrypoint", []), parsed.get("cmd", [])]
        if all(isinstance(p, list) and all(isinstance(s, str) for s in p) for p in parts):
            return parts[0], parts[1]
    # A bare shell string is CMD, split into arguments.
    try:
        return [], shlex.split(args)
    except ValueError:
        raise ProblemError(
            400, "Bad Request", "args is not a valid shell command string."
        ) from None


def _encode_command(entrypoint: list[str], cmd: list[str]) -> str:
    command = {key: value for key, value in (("entrypoint", entrypoint), ("cmd", cmd)) if value}
    return json.dumps(command, separators=(",", ":")) if command else ""


def apply_command(record: dict, body: dict) -> None:
    """Fold `entrypoint`/`cmd` from `body` into `record["args"]`, the stored form."""
    entrypoint = record.pop("entrypoint", None)
    cmd = record.pop("cmd", None)
    if "args" in body or (entrypoint is None and cmd is None):
        # `args` wins. Rejecting a conflicting entrypoint/cmd is a prose rule (Task 8).
        return
    current_entrypoint, current_cmd = parse_command(record.get("args", ""))
    record["args"] = _encode_command(
        current_entrypoint if entrypoint is None else entrypoint,
        current_cmd if cmd is None else cmd,
    )

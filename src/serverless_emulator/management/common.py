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


def no_content(response: Response) -> Response:
    """A 204 with no body and no content type, keeping `response`'s warning header.

    Returning None from a `status_code=204` route still gets `application/json`.
    """
    no_body = Response(status_code=204)
    if WARNING_HEADER in response.headers:
        no_body.headers[WARNING_HEADER] = response.headers[WARNING_HEADER]
    return no_body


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


ARGS_OBJECT_DETAIL = (
    "args must be a shell command string or a JSON object of the form "
    '{"entrypoint":[...],"cmd":[...]} holding lists of strings.'
)
ARGS_SHELL_DETAIL = "args is not a valid shell command string."


def _is_string_list(value: object) -> bool:
    return isinstance(value, list) and all(isinstance(item, str) for item in value)


def _parse_command(args: str) -> tuple[list[str], list[str]] | str:
    """`(entrypoint, cmd)` for `args`, or the 400 detail if `args` has neither accepted
    shape (`BaseContainerConfig.args`: "Two shapes are accepted")."""
    if not args:
        return [], []
    try:
        parsed = json.loads(args)
    except ValueError:
        parsed = None
    if isinstance(parsed, dict):
        # Any JSON object is meant as the object shape, never as a shell string (assumed).
        parts = [parsed.get("entrypoint", []), parsed.get("cmd", [])]
        if set(parsed) <= {"entrypoint", "cmd"} and all(map(_is_string_list, parts)):
            return parts[0], parts[1]
        return ARGS_OBJECT_DETAIL
    # A bare shell string is CMD, split into arguments.
    try:
        return [], shlex.split(args)
    except ValueError:
        return ARGS_SHELL_DETAIL


def command_error(args: str) -> str | None:
    """The 400 detail for `args` of neither accepted shape, else None."""
    parsed = _parse_command(args)
    return parsed if isinstance(parsed, str) else None


def parse_command(args: str) -> tuple[list[str], list[str]]:
    """Deconstruct stored `args` into `(entrypoint, cmd)`."""
    parsed = _parse_command(args)
    if isinstance(parsed, str):
        raise ProblemError(400, "Bad Request", parsed)
    return parsed


def _encode_command(entrypoint: list[str], cmd: list[str]) -> str:
    command = {key: value for key, value in (("entrypoint", entrypoint), ("cmd", cmd)) if value}
    return json.dumps(command, separators=(",", ":")) if command else ""


def apply_command(record: dict, body: dict) -> None:
    """Fold `entrypoint`/`cmd` from `body` into `record["args"]`, the stored form.

    Reads them from `body` rather than `record`, where a PATCH clear (`[]`) has already
    removed them.
    """
    record.pop("entrypoint", None)
    record.pop("cmd", None)
    entrypoint = body.get("entrypoint")
    cmd = body.get("cmd")
    if "args" in body or (entrypoint is None and cmd is None):
        # `args` wins; the args-command-agree rule rejects a different entrypoint/cmd.
        return
    current_entrypoint, current_cmd = parse_command(record.get("args", ""))
    record["args"] = _encode_command(
        current_entrypoint if entrypoint is None else entrypoint,
        current_cmd if cmd is None else cmd,
    )

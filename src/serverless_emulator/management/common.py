"""Helpers shared by the management routers."""

import json
import shlex

from fastapi import Request, Response

from serverless_emulator.bodies import json_body
from serverless_emulator.errors import ProblemError
from serverless_emulator.jobs.scheduler import Scheduler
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


def get_scheduler(request: Request) -> Scheduler:
    return request.app.state.emulator.scheduler


def _header_safe(text: str) -> str:
    """`text` as printable ASCII, so a client value can't 500 the encoder or split headers.

    Any other character, including CR and LF, becomes its Python escape (`\\n`, `\\xe9`).
    """
    return "".join(c if " " <= c <= "~" else ascii(c)[1:-1] for c in text)


def add_warning(response: Response, warning: str) -> None:
    """Append `warning` to the response's `X-Emulator-Warning`, joined with `; `."""
    warning = _header_safe(warning)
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


async def request_body(request: Request, spec: Spec, ref: str) -> dict:
    """The request's JSON body, validated against `ref` (an object schema); else a 422.

    A non-object body fails the schema like any other invalid body, which gives the error
    count the live API shows for `[]` (fixture `management_errors`).
    """
    body = await json_body(request)
    errors = spec.validate(ref, body)
    if errors:
        raise ProblemError(
            422, "Unprocessable Entity", "Request failed schema validation.", errors=errors
        )
    assert isinstance(body, dict), f"{ref} admits only objects"
    return body


def ensure_valid_resource(
    spec: Spec, ref: str, resource: dict, tolerated: frozenset[str] = frozenset()
) -> dict:
    """Return `resource`, or fail with a 500 if the emulator built an invalid one.

    `tolerated` lists validation errors the live API itself produces (probed rules).
    """
    if set(spec.validate(ref, resource)) - tolerated:
        name = ref.rsplit("/", 1)[-1]
        raise ProblemError(500, "Internal Server Error", f"emulator produced an invalid {name}")
    return resource


def _string_list(value: object) -> list[str]:
    if isinstance(value, list) and all(isinstance(item, str) for item in value):
        return value
    return []


def parse_command(args: str) -> tuple[list[str], list[str]]:
    """Deconstruct stored `args` into `(entrypoint, cmd)`. Never rejects (see the
    Template mapping table): the live API stores args of any shape."""
    if not args:
        return [], []
    try:
        parsed = json.loads(args)
    except ValueError:
        parsed = None
    if isinstance(parsed, dict):
        # Any JSON object is the object shape. Observed live: `{"foo": 1}` is accepted
        # and shows neither entrypoint nor cmd (fixture `management_rules`).
        return _string_list(parsed.get("entrypoint")), _string_list(parsed.get("cmd"))
    # A bare shell string is CMD, split into arguments (observed live).
    try:
        return [], shlex.split(args)
    except ValueError:
        return [], args.split()  # unsplittable (e.g. an open quote): inferred, not probed


def command_fields(args: str) -> dict[str, list[str]]:
    """`entrypoint` and `cmd` as a resource shows them: each omitted when empty
    (observed live, fixture `template_crud`)."""
    entrypoint, cmd = parse_command(args)
    return {key: value for key, value in (("entrypoint", entrypoint), ("cmd", cmd)) if value}


def _encode_command(entrypoint: list[str], cmd: list[str]) -> str:
    # A JSON object, but not compact JSON (observed live); the exact separators are
    # masked in the fixture, so Python's defaults are inferred.
    command = {key: value for key, value in (("entrypoint", entrypoint), ("cmd", cmd)) if value}
    return json.dumps(command) if command else ""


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

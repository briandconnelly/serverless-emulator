import json
import math

from fastapi import Request

from serverless_emulator.errors import ProblemError

# Observed live (fixture `management_errors`): malformed JSON is a 422 with one entry in
# `errors`; a JSON array is a 422 with schema errors. Other non-object bodies (a string,
# `null`, an empty body) are inferred to match.
_UNPROCESSABLE = "Unprocessable Entity"


def _reject_constant(name: str) -> object:
    raise ValueError(f"non-finite number: {name}")


def _parse_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise ValueError(f"non-finite number: {text}")
    return value


def parse_json(raw: bytes) -> object:
    """Parse `raw` as JSON of any type; malformed JSON is a 422.

    Non-finite numbers (`NaN`, `Infinity`, `-Infinity`, or a float that overflows to `inf`)
    are not JSON and are treated as malformed.
    """
    try:
        return json.loads(raw, parse_constant=_reject_constant, parse_float=_parse_float)
    except (ValueError, RecursionError):  # ValueError covers JSONDecodeError, UnicodeDecodeError
        raise ProblemError(
            422,
            _UNPROCESSABLE,
            "Request body is not valid JSON.",
            errors=["$: request body is not valid JSON"],
        ) from None


def parse_json_object(raw: bytes) -> dict:
    """Parse `raw` as a JSON object; anything else is a 422."""
    body = parse_json(raw)
    if not isinstance(body, dict):
        raise ProblemError(
            422,
            _UNPROCESSABLE,
            "Request body must be a JSON object.",
            errors=["$: request body is not a JSON object"],
        )
    return body


async def json_body(request: Request) -> object:
    """The request body as JSON of any type (see `parse_json`)."""
    return parse_json(await request.body())


async def json_object_body(request: Request) -> dict:
    """The request body as a JSON object (see `parse_json_object`)."""
    return parse_json_object(await request.body())

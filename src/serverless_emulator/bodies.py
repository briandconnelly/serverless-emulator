import json

from fastapi import Request

from serverless_emulator.errors import ProblemError

# Observed live (fixture `management_errors`): malformed JSON is a 422 with one entry in
# `errors`; a JSON array is a 422 with schema errors. Other non-object bodies (a string,
# `null`, an empty body) are inferred to match.
_UNPROCESSABLE = "Unprocessable Entity"


async def json_body(request: Request) -> object:
    """Parse the request body as JSON of any type; malformed JSON is a 422."""
    try:
        return json.loads(await request.body())
    except (ValueError, RecursionError):  # ValueError covers JSONDecodeError, UnicodeDecodeError
        raise ProblemError(
            422,
            _UNPROCESSABLE,
            "Request body is not valid JSON.",
            errors=["$: request body is not valid JSON"],
        ) from None


async def json_object_body(request: Request) -> dict:
    """Parse the request body as a JSON object; anything else is a 422."""
    body = await json_body(request)
    if not isinstance(body, dict):
        raise ProblemError(
            422,
            _UNPROCESSABLE,
            "Request body must be a JSON object.",
            errors=["$: request body is not a JSON object"],
        )
    return body

import json

from fastapi import Request

from serverless_emulator.errors import ProblemError


async def json_object_body(request: Request) -> dict:
    """Parse the request body as a JSON object; anything else is a 400."""
    try:
        body = json.loads(await request.body())
    except (ValueError, RecursionError):  # ValueError covers JSONDecodeError, UnicodeDecodeError
        body = None
    if not isinstance(body, dict):
        raise ProblemError(400, "Bad Request", "Request body must be a JSON object.")
    return body

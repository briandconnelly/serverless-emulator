import base64
import binascii
import json
from collections.abc import Mapping

from serverless_emulator.errors import ProblemError

MAX_LIMIT = 1000


def _invalid_cursor() -> ProblemError:
    return ProblemError(422, "Unprocessable Entity", "Invalid pagination cursor.")


def _canonical(params: Mapping[str, str]) -> dict[str, str]:
    return {str(k): str(v) for k, v in sorted(params.items())}


def _encode(op_key: str, params: Mapping[str, str], after: int) -> str:
    payload = {"op": op_key, "params": _canonical(params), "after": after}
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode()
    return base64.urlsafe_b64encode(raw).decode()


def _decode(cursor: str, op_key: str, params: Mapping[str, str]) -> int:
    """Return the `seq` after which the next page starts, or raise a 422."""
    try:
        payload = json.loads(base64.urlsafe_b64decode(cursor.encode("ascii")))
    except (ValueError, binascii.Error, RecursionError):
        raise _invalid_cursor() from None
    if not isinstance(payload, dict):
        raise _invalid_cursor()
    after = payload.get("after")
    cursor_params = payload.get("params")
    if (
        payload.get("op") != op_key
        or not isinstance(after, int)
        or isinstance(after, bool)
        or not isinstance(cursor_params, dict)
        or cursor_params != _canonical(params)
    ):
        raise _invalid_cursor()
    return after


def paginate(
    items: list[dict],
    seq: Mapping[str, int],
    cursor: str | None,
    limit: int | None,
    op_key: str,
    params: Mapping[str, str],
) -> tuple[list[dict], dict]:
    """Return one newest-first page of `items` and its pagination info.

    `params` is every query parameter that shapes the result, including the effective
    `limit`; a cursor is only valid when replayed with identical `op_key` and `params`.
    The cursor records the `seq` of the last item returned, so the next page is the
    items with a strictly lower `seq` and deletions never skip or repeat items.
    """
    if limit is not None and not 1 <= limit <= MAX_LIMIT:
        raise ProblemError(422, "Unprocessable Entity", f"limit must be between 1 and {MAX_LIMIT}.")
    effective_limit = MAX_LIMIT if limit is None else limit
    ordered = sorted(items, key=lambda item: seq[item["id"]], reverse=True)
    if cursor is not None:
        after = _decode(cursor, op_key, params)
        ordered = [item for item in ordered if seq[item["id"]] < after]
    page = ordered[:effective_limit]
    has_next = len(ordered) > effective_limit
    next_cursor = _encode(op_key, params, seq[page[-1]["id"]]) if has_next else None
    return page, {"nextCursor": next_cursor, "hasNextPage": has_next}

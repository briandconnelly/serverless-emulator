import base64
import json
import re

import pytest

from serverless_emulator.app import EmulatorState
from serverless_emulator.errors import ProblemError
from serverless_emulator.ids import new_id
from serverless_emulator.pagination import paginate
from serverless_emulator.store import Store

OP = "list_endpoints"


def _items(n: int) -> tuple[list[dict], dict[str, int]]:
    items = [{"id": f"i{k}"} for k in range(1, n + 1)]
    seq = {f"i{k}": k for k in range(1, n + 1)}
    return items, seq


def _page(items, seq, cursor=None, limit=None, op_key=OP, params=None):
    effective = {"limit": str(limit if limit is not None else 1000)}
    effective.update(params or {})
    return paginate(items, seq, cursor, limit, op_key, effective)


def _assert_422(exc_info: pytest.ExceptionInfo[ProblemError]) -> None:
    assert exc_info.value.status == 422
    assert exc_info.value.title == "Unprocessable Entity"
    assert exc_info.value.detail == "Invalid pagination cursor."


def test_ids_format() -> None:
    ids = {new_id() for _ in range(200)}
    assert len(ids) > 190
    assert all(re.fullmatch(r"[a-z0-9]{8}", i) for i in ids)


def test_paginate_walks_all() -> None:
    items, seq = _items(2500)
    cursor = None
    pages = 0
    seen: list[str] = []
    while True:
        page, info = _page(items, seq, cursor, 1000)
        pages += 1
        seen.extend(i["id"] for i in page)
        if info["nextCursor"] is None:
            assert info["hasNextPage"] is False
            break
        assert info["hasNextPage"] is True
        cursor = info["nextCursor"]
    assert pages == 3
    assert len(seen) == 2500
    assert len(set(seen)) == 2500


def test_exact_multiple_has_no_next_page() -> None:
    items, seq = _items(6)
    _, info = _page(items, seq, None, 3)
    page, info = _page(items, seq, info["nextCursor"], 3)
    assert [i["id"] for i in page] == ["i3", "i2", "i1"]
    assert info == {"nextCursor": None, "hasNextPage": False}


def test_newest_first() -> None:
    items, seq = _items(5)
    page, _ = _page(items, seq)
    assert [i["id"] for i in page] == ["i5", "i4", "i3", "i2", "i1"]


def test_foreign_cursor_422() -> None:
    items, seq = _items(5)
    _, info = _page(items, seq, None, 2)
    with pytest.raises(ProblemError) as exc_info:
        _page(items, seq, info["nextCursor"], 2, op_key="list_templates")
    _assert_422(exc_info)


def test_cursor_with_changed_params_422() -> None:
    items, seq = _items(5)
    _, info = _page(items, seq, None, 2, params={"name": "a"})
    with pytest.raises(ProblemError) as exc_info:
        _page(items, seq, info["nextCursor"], 2, params={"name": "b"})
    _assert_422(exc_info)


def test_cursor_with_changed_limit_422() -> None:
    items, seq = _items(5)
    _, info = _page(items, seq, None, 2)
    with pytest.raises(ProblemError) as exc_info:
        _page(items, seq, info["nextCursor"], 3)
    _assert_422(exc_info)


def _b64(obj: object) -> str:
    raw = json.dumps(obj).encode()
    return base64.urlsafe_b64encode(raw).decode()


@pytest.mark.parametrize(
    "cursor",
    [
        "!!!not-base64",
        "",
        "YWJj",  # valid base64, not JSON
        _b64([1, 2]),
        _b64({"op": OP}),
        _b64({"op": OP, "params": {"limit": "2"}, "after": "x"}),
        _b64({"op": OP, "params": {"limit": "2"}, "after": True}),
        _b64({"op": OP, "params": ["limit"], "after": 1}),
        _b64({"op": 5, "params": {"limit": "2"}, "after": 1}),
        base64.urlsafe_b64encode(b"\xff\xfe").decode(),
    ],
)
def test_malformed_cursor_422(cursor: str) -> None:
    items, seq = _items(5)
    with pytest.raises(ProblemError) as exc_info:
        _page(items, seq, cursor, 2)
    _assert_422(exc_info)


@pytest.mark.parametrize("limit", [0, 1001, -1])
def test_limit_bounds_422(limit: int) -> None:
    items, seq = _items(5)
    with pytest.raises(ProblemError) as exc_info:
        _page(items, seq, None, limit)
    assert exc_info.value.status == 422


def test_delete_anchor_and_predecessor() -> None:
    items, seq = _items(10)
    page, info = _page(items, seq, None, 3)
    assert [seq[i["id"]] for i in page] == [10, 9, 8]
    items = [i for i in items if i["id"] not in {"i8", "i7"}]
    page, info = _page(items, seq, info["nextCursor"], 3)
    assert [seq[i["id"]] for i in page] == [6, 5, 4]
    page, info = _page(items, seq, info["nextCursor"], 3)
    assert [seq[i["id"]] for i in page] == [3, 2, 1]
    assert info["nextCursor"] is None


def test_store_seq_monotonic_and_reset() -> None:
    store = Store()
    store.add("endpoints", "a", {"id": "a"})
    store.add("templates", "b", {"id": "b"})
    store.add("endpoints", "c", {"id": "c"})
    assert store.seq["a"] < store.seq["b"] < store.seq["c"]
    store.remove("endpoints", "a")
    assert "a" not in store.endpoints
    assert "a" not in store.seq
    store.add("endpoints", "d", {"id": "d"})
    assert store.seq["d"] > store.seq["c"]
    store.reset()
    assert store.endpoints == {} and store.templates == {} and store.seq == {}
    store.add("endpoints", "e", {"id": "e"})
    assert store.seq["e"] == 1


def test_state_has_store() -> None:
    assert isinstance(EmulatorState().store, Store)

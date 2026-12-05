import pytest

from conformance.normalize import RedactionError, normalize, normalize_path, redact_check

ALLOWED = frozenset({"id", "status", "title", "name", "items", "requestUrls", "run", "count"})
LITERALS = {"status": frozenset({"IN_QUEUE", "COMPLETED"}), "title": frozenset({"Not Found"})}


def test_normalize_keeps_closed_set_literal() -> None:
    assert normalize({"status": "COMPLETED", "title": "Not Found"}, ALLOWED, LITERALS) == {
        "status": "COMPLETED",
        "title": "Not Found",
    }


def test_normalize_masks_open_literal() -> None:
    body = {"status": "SOMETHING_NEW", "name": "COMPLETED", "count": 3}
    assert normalize(body, ALLOWED, LITERALS) == {
        "status": "<str>",
        "name": "<str>",  # COMPLETED is a literal only under `status`
        "count": "<int>",
    }
    assert normalize([True, 1.5, None], ALLOWED, LITERALS) == ["<bool>", "<float>", None]


def test_normalize_drops_unlisted_keys() -> None:
    body = {"id": "x", "secretThing": "s", "nested": {"a": 1}}
    assert normalize(body, ALLOWED, LITERALS) == {"id": "<str>", "_droppedKeys": 2}
    assert normalize({"items": [{"other": 1}]}, ALLOWED, LITERALS) == {
        "items": [{"_droppedKeys": 1}]
    }


def test_normalize_preserves_list_length() -> None:
    assert normalize({"items": ["a", "b", "c"]}, ALLOWED, LITERALS) == {
        "items": ["<str>", "<str>", "<str>"]
    }
    assert normalize({"items": []}, ALLOWED, LITERALS) == {"items": []}


def test_normalize_replaces_ids_and_hosts() -> None:
    ids = {"abc123xyz", "job-77"}
    body = {
        "id": "abc123xyz",
        "requestUrls": {"run": "https://api.example-host.test/v2/abc123xyz/run"},
        "name": "conformance-template_crud",
    }
    assert normalize(body, ALLOWED, LITERALS, ids=ids) == {
        "id": "<id>",
        "requestUrls": {"run": "<base>/v2/<id>/run"},
        "name": "<str>",
    }
    # Segments that are neither created ids nor API path words are masked.
    assert normalize_path("/v2/abc123xyz/status/job-77", ids) == "/v2/<id>/status/<id>"
    assert normalize_path("/v2/someoneelse/status/{job_id}", ids) == "/v2/<str>/status/{job_id}"
    assert normalize_path("/v2/abc123xyz/runsync?wait=2000", ids) == "/v2/<id>/runsync?wait=2000"
    assert normalize_path("/v2/templates?cursor=opaque", ids) == "/v2/templates?cursor=<str>"


def _fixture(value: object) -> dict:
    return {"scenario": "s", "steps": [{"label": "x", "body": {"detail": value}}]}


@pytest.mark.parametrize(
    "value",
    [
        "rpa_ABCDEF",
        "key rpa_abc in text",
        "A" * 16 + "0123456789abcdef",  # 32 alphanumerics
        "https://api.runpod.io/v2/x",
        "see internal.example.com for details",
        "http://localhost:8000/v2",
    ],
)
def test_redact_check_rejects_key_like_strings(value: str) -> None:
    with pytest.raises(RedactionError) as excinfo:
        redact_check(_fixture(value))
    # The message names where, never what.
    assert value not in str(excinfo.value)


def test_redact_check_accepts_normalized_fixture() -> None:
    redact_check(
        {
            "scenario": "template_crud",
            "observedOn": "2026-12-04",
            "source": "public Runpod API",
            "steps": [
                {
                    "label": "create template",
                    "path": "/v2/templates/<id>",
                    "contentType": "application/problem+json",
                    "body": {"run": "<base>/v2/<id>/run", "status": "COMPLETED"},
                }
            ],
        }
    )

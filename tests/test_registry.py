from pathlib import Path

import pytest

from serverless_emulator import registry
from serverless_emulator.errors import ProblemError
from serverless_emulator.registry import (
    FEATURES,
    Feature,
    Status,
    check_feature,
    get_feature,
    render_matrix,
)

README = Path(__file__).parent.parent / "README.md"
START = "<!-- matrix:start -->\n"
END = "\n<!-- matrix:end -->"


def test_supported_returns_none(monkeypatch: pytest.MonkeyPatch) -> None:
    row = Feature("test.supported", "jobs", "a test feature", Status.SUPPORTED)
    monkeypatch.setitem(registry._BY_ID, row.id, row)
    assert check_feature(row.id, strict=True) is None


def test_unsupported_strict_raises_501() -> None:
    with pytest.raises(ProblemError) as exc:
        check_feature("jobs.status-sync", strict=True)
    assert exc.value.status == 501
    assert exc.value.title == "Not Implemented"
    assert exc.value.code == "emulator_unsupported"
    assert exc.value.detail == (
        f"The emulator does not support {get_feature('jobs.status-sync').description} yet. "
        "See the compatibility matrix in the README."
    )


def test_assumed_rows_are_marked_in_the_matrix() -> None:
    matrix = render_matrix()
    assert get_feature("jobs.retention").assumed
    assert "| `jobs.retention` | jobs | supported (assumed) |" in matrix
    assert "| `jobs.run` | jobs | supported |" in matrix
    assert "docs/design.md#probed-rules" in matrix


def test_unsupported_non_strict_returns_warning() -> None:
    warning = check_feature("jobs.field.webhook", strict=False)
    assert warning
    assert get_feature("jobs.field.webhook").description in warning


def test_ignored_returns_warning_even_strict() -> None:
    assert check_feature("management.endpoints.catalog-ids", strict=True)


def test_blocking_raises_even_non_strict() -> None:
    with pytest.raises(ProblemError) as exc:
        check_feature("jobs.status-sync", strict=False)
    assert exc.value.status == 501


def test_load_balancer_is_supported_even_non_strict() -> None:
    feature = get_feature("management.endpoints.type.LOAD_BALANCER")
    assert feature.status is Status.SUPPORTED
    assert not feature.blocking
    assert feature.fixture_steps == ("lb_crud:create endpoint",)
    assert check_feature(feature.id, strict=False) is None


def test_unknown_feature_raises_key_error() -> None:
    with pytest.raises(KeyError):
        get_feature("nope")


def test_ids_unique() -> None:
    ids = [f.id for f in FEATURES]
    assert len(ids) == len(set(ids))


def test_matrix_in_readme_is_current() -> None:
    text = README.read_text()
    start = text.index(START) + len(START)
    end = text.index(END)
    assert text[start:end] == render_matrix()

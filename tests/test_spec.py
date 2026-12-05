import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from serverless_emulator.spec import Spec, SpecError, default_cache_dir, load_spec, read_pin

TEMPLATE = "#/components/schemas/CreateTemplateRequest"
ENDPOINT = "#/components/schemas/CreateEndpointRequest"

MINIMAL_TEMPLATE = {"name": "t", "image": "example/worker:1", "serverless": True}
MINIMAL_ENDPOINT = {
    "name": "e",
    "type": "QUEUE",
    "image": "example/worker:1",
    "scaling": {"type": "QUEUE_DELAY", "queueDelay": 4},
}


def test_valid_template_body_has_no_errors(spec: Spec) -> None:
    assert spec.validate(TEMPLATE, MINIMAL_TEMPLATE) == []


def test_unknown_field_reported(spec: Spec) -> None:
    errors = spec.validate(TEMPLATE, {**MINIMAL_TEMPLATE, "bogus": 1})
    assert len(errors) == 1
    assert errors[0].startswith("$")
    assert "bogus" in errors[0]


def test_nested_error_paths(spec: Spec) -> None:
    body = {**MINIMAL_ENDPOINT, "scaling": {"type": "QUEUE_DELAY", "queueDelay": 0}}
    errors = spec.validate(ENDPOINT, body)
    assert errors
    assert all(e.startswith("$.scaling") for e in errors)


def test_array_index_paths(spec: Spec) -> None:
    errors = spec.validate(ENDPOINT, {**MINIMAL_ENDPOINT, "dataCenterIds": ["ok", 5]})
    assert any(e.startswith("$.dataCenterIds[1]") for e in errors)


def test_digest_mismatch_raises(tmp_path: Path) -> None:
    url = "https://example.invalid/openapi.json"
    pin = tmp_path / "spec-pin.json"
    pin.write_text(json.dumps({"url": url, "sha256": "0" * 64}))
    doc = tmp_path / "openapi.json"
    doc.write_text("{}")
    with pytest.raises(SpecError) as exc:
        load_spec(pin=pin, path=doc)
    assert url in str(exc.value)
    assert "0" * 64 in str(exc.value)
    assert "\n" not in str(exc.value)


def test_missing_path_raises_spec_error(tmp_path: Path) -> None:
    pin = tmp_path / "spec-pin.json"
    pin.write_text(json.dumps({"url": "https://example.invalid/o.json", "sha256": "1" * 64}))
    with pytest.raises(SpecError):
        load_spec(pin=pin, path=tmp_path / "missing.json")


def test_apply_defaults_fills_flashboot(spec: Spec) -> None:
    filled = spec.apply_defaults(ENDPOINT, MINIMAL_ENDPOINT)
    assert filled["flashboot"] == "OFF"
    assert "flashboot" not in MINIMAL_ENDPOINT


def test_apply_defaults_keeps_supplied_values(spec: Spec) -> None:
    filled = spec.apply_defaults(ENDPOINT, {**MINIMAL_ENDPOINT, "flashboot": "FLASHBOOT"})
    assert filled["flashboot"] == "FLASHBOOT"


DEFAULTS_DOC = {
    "components": {
        "schemas": {
            "Root": {
                "allOf": [
                    {"$ref": "#/components/schemas/Base"},
                    {
                        "type": "object",
                        "properties": {
                            "viaRef": {"$ref": "#/components/schemas/Colour"},
                            "viaAllOf": {"allOf": [{"$ref": "#/components/schemas/Colour"}]},
                            "own": {
                                "allOf": [{"$ref": "#/components/schemas/Colour"}],
                                "default": "red",
                            },
                            "nested": {"$ref": "#/components/schemas/Nested"},
                            "absentNested": {"$ref": "#/components/schemas/Nested"},
                            "defaultedNested": {"$ref": "#/components/schemas/DefaultedNested"},
                        },
                    },
                ]
            },
            "Base": {"type": "object", "properties": {"base": {"type": "integer", "default": 1}}},
            "Colour": {"type": "string", "default": "blue"},
            "Nested": {
                "type": "object",
                "properties": {"inner": {"type": "boolean", "default": True}},
            },
            "DefaultedNested": {
                "type": "object",
                "default": {},
                "properties": {"inner": {"type": "boolean", "default": False}},
            },
        }
    }
}


def test_apply_defaults_resolves_ref_and_allof() -> None:
    filled = Spec(DEFAULTS_DOC).apply_defaults("#/components/schemas/Root", {"nested": {}})
    assert filled == {
        "base": 1,
        "viaRef": "blue",
        "viaAllOf": "blue",
        "own": "red",
        "nested": {"inner": True},
        # Absent objects are created only when the spec defaults them.
        "defaultedNested": {"inner": False},
    }


def test_main_exits_cleanly_without_spec() -> None:
    env = {**os.environ, "EMULATOR_SPEC_PATH": "/nonexistent"}
    result = subprocess.run(
        [sys.executable, "-m", "serverless_emulator"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 2
    assert len(result.stderr.strip().splitlines()) == 1
    assert "api.runpod.io/v2/openapi.json" in result.stderr


def test_main_exits_cleanly_outside_repo(tmp_path: Path) -> None:
    # The pin ships in the package, so startup does not depend on the working directory.
    url, digest = read_pin()
    env = {**os.environ, "EMULATOR_SPEC_PATH": str(tmp_path / "missing.json")}
    result = subprocess.run(
        [sys.executable, "-m", "serverless_emulator"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 2, result.stderr
    assert len(result.stderr.strip().splitlines()) == 1
    assert url in result.stderr
    assert digest in result.stderr
    assert list(tmp_path.iterdir()) == []


def test_bad_pin_raises_spec_error(tmp_path: Path) -> None:
    pin = tmp_path / "spec-pin.json"
    for content in (None, "{", '{"url": "https://example.invalid/o.json"}'):
        if content is not None:
            pin.write_text(content)
        with pytest.raises(SpecError):
            load_spec(pin=pin, path=tmp_path / "openapi.json")


def test_default_cache_dir_ignores_cwd(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("EMULATOR_CACHE_DIR", raising=False)
    assert default_cache_dir() == Path.home() / ".cache" / "serverless-emulator"
    monkeypatch.setenv("EMULATOR_CACHE_DIR", str(tmp_path / "cache"))
    assert default_cache_dir() == tmp_path / "cache"


def test_main_exits_cleanly_on_bad_clock() -> None:
    env = {**os.environ, "EMULATOR_CLOCK": "bogus", "EMULATOR_SPEC_PATH": "/nonexistent"}
    result = subprocess.run(
        [sys.executable, "-m", "serverless_emulator"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 2
    assert len(result.stderr.strip().splitlines()) == 1
    assert "EMULATOR_CLOCK" in result.stderr

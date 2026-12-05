"""Load the pinned public Runpod OpenAPI document and validate instances against it."""

import copy
import hashlib
import json
import os
from collections.abc import Iterable
from importlib.resources import files
from importlib.resources.abc import Traversable
from pathlib import Path
from typing import Any

import httpx
from jsonschema import Draft202012Validator, ValidationError
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012

SPEC_URI = "urn:runpod:openapi"
# The single source of truth for the pinned spec's URL and digest, shipped in the package
# so the emulator starts from any directory.
PIN = files("serverless_emulator") / "spec-pin.json"


class SpecError(Exception):
    """The pinned OpenAPI document is unavailable or does not match its pinned digest."""


class Spec:
    def __init__(self, document: dict[str, Any]) -> None:
        self.document = document
        resource = Resource.from_contents(document, default_specification=DRAFT202012)
        self._registry: Registry = Registry().with_resource(SPEC_URI, resource)

    def validate(self, ref: str, instance: object) -> list[str]:
        validator = Draft202012Validator({"$ref": SPEC_URI + ref}, registry=self._registry)
        errors = _flatten(validator.iter_errors(instance))
        # A failed oneOf/anyOf member evaluates no properties, so the enclosing
        # unevaluatedProperties check reports every field as unexpected. Those
        # errors are noise whenever a real error exists.
        if any(e.validator != "unevaluatedProperties" for e in errors):
            errors = [e for e in errors if e.validator != "unevaluatedProperties"]
        errors.sort(key=lambda e: list(map(str, e.absolute_path)))
        return [f"{_format_path(e.absolute_path)}: {e.message}" for e in errors]

    def apply_defaults(self, ref: str, instance: dict[str, Any]) -> dict[str, Any]:
        result = copy.deepcopy(instance)
        self._fill(self._lookup(ref), result)
        return result

    def _lookup(self, ref: str) -> dict[str, Any]:
        """Resolve a document-local `#/a/b` JSON pointer."""
        node: Any = self.document
        for part in ref.removeprefix("#").strip("/").split("/"):
            node = node[part.replace("~1", "/").replace("~0", "~")]
        assert isinstance(node, dict)
        return node

    def _fill(self, schema: dict[str, Any], target: dict[str, Any]) -> None:
        if "$ref" in schema:
            self._fill(self._lookup(schema["$ref"]), target)
        for member in schema.get("allOf", []):
            self._fill(member, target)
        for name, prop in schema.get("properties", {}).items():
            if name not in target:
                # Only the spec's own defaults create values; an absent object without
                # a default stays absent rather than being invented to hold child defaults.
                found, default = self._default(prop)
                if not found:
                    continue
                target[name] = copy.deepcopy(default)
            if isinstance(target[name], dict):
                self._fill(prop, target[name])

    def _default(self, schema: dict[str, Any]) -> tuple[bool, Any]:
        """Return the schema's `default`, looking through `$ref` and `allOf` members."""
        if "default" in schema:
            return True, schema["default"]
        if "$ref" in schema:
            found, default = self._default(self._lookup(schema["$ref"]))
            if found:
                return True, default
        for member in schema.get("allOf", []):
            found, default = self._default(member)
            if found:
                return True, default
        return False, None


def _flatten(errors: Iterable[ValidationError]) -> list[ValidationError]:
    """Replace oneOf/anyOf failures with the errors of the closest-matching branch."""
    flat: list[ValidationError] = []
    for error in errors:
        if error.context:
            branches: dict[object, list[ValidationError]] = {}
            for sub in error.context:
                branches.setdefault(sub.schema_path[0], []).append(sub)
            closest = min(branches.values(), key=len)
            flat.extend(_flatten(closest))
        else:
            flat.append(error)
    return flat


def _format_path(path: Iterable[str | int]) -> str:
    out = "$"
    for part in path:
        out += f"[{part}]" if isinstance(part, int) else f".{part}"
    return out


def default_cache_dir() -> Path:
    """`EMULATOR_CACHE_DIR` if set, else `~/.cache/serverless-emulator`; never cwd-relative."""
    configured = os.environ.get("EMULATOR_CACHE_DIR")
    return Path(configured) if configured else Path.home() / ".cache" / "serverless-emulator"


def read_pin(pin: Traversable = PIN) -> tuple[str, str]:
    """The pinned `(url, sha256)`; an unreadable or malformed pin is a SpecError."""
    try:
        pin_data = json.loads(pin.read_text())
        return pin_data["url"], pin_data["sha256"]
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise SpecError(f"cannot read the OpenAPI pin {pin}: {type(exc).__name__}") from exc


def load_spec(
    pin: Traversable = PIN,
    path: Path | None = None,
    cache_dir: Path | None = None,
) -> Spec:
    url, expected = read_pin(pin)
    where = f"pinned OpenAPI document {url} (expected sha256 {expected})"

    if path is not None:
        try:
            raw = path.read_bytes()
        except OSError as exc:
            raise SpecError(f"cannot read {path} for {where}: {exc.strerror}") from exc
    else:
        cache_dir = default_cache_dir() if cache_dir is None else cache_dir
        cached = cache_dir / f"openapi-{expected}.json"
        if cached.exists():
            raw = cached.read_bytes()
        else:
            try:
                response = httpx.get(url, timeout=30, follow_redirects=True)
                response.raise_for_status()
            except httpx.HTTPError as exc:
                raise SpecError(f"cannot download {where}: {type(exc).__name__}") from exc
            raw = response.content
            if hashlib.sha256(raw).hexdigest() == expected:
                try:
                    cache_dir.mkdir(parents=True, exist_ok=True)
                    cached.write_bytes(raw)
                except OSError as exc:
                    raise SpecError(
                        f"cannot cache {where} at {cached} (set EMULATOR_CACHE_DIR): {exc.strerror}"
                    ) from exc

    actual = hashlib.sha256(raw).hexdigest()
    if actual != expected:
        raise SpecError(f"digest mismatch for {where}: got {actual}")
    return Spec(json.loads(raw))

"""Reduce recorded responses to synthetic, allowlisted fixtures, and check the result.

Normalization is an allowlist export: only property names from the public OpenAPI
document's management resources and the job and OpenAI probes survive. Values become
type placeholders except for closed literal sets and synthetic stream ordinals and markers. Ids the
scenario created become `<id>` and URLs become `<base>/...`. `redact_check` is defense in
depth on the result.
"""

import http
import re
from collections.abc import Collection, Iterator, Mapping
from typing import Any

# Schemas whose property names (at any depth) may appear in fixtures.
_SCHEMAS = (
    "Endpoint",
    "Template",
    "ErrorResponse",
    "ConflictResponse",
    "Pagination",
    "ListEndpointsResponse",
    "ListTemplatesResponse",
)

# Job API fields from docs/design.md "Constraints and facts" (the job API has no spec).
JOB_FIELDS = frozenset(
    {
        "id",
        "status",
        "delayTime",
        "executionTime",
        "output",
        "input",
        "webhook",
        "policy",
        "executionTimeout",
        "ttl",
        "lowPriority",
        "s3Config",
        "removed",
        "jobs",
        "completed",
        "failed",
        "inProgress",
        "inQueue",
        "retried",
        "workers",
        "idle",
        "running",
        "stream",
        "i",
        "marker",
        "inputShape",
    }
)

OPENAI_FIELDS = frozenset(
    {
        "openaiRoute",
        "object",
        "choices",
        "index",
        "message",
        "delta",
        "role",
        "content",
        "text",
        "finish_reason",
        "model",
        "usage",
        "prompt_tokens",
        "completion_tokens",
        "total_tokens",
        "data",
        "created",
        "owned_by",
        "error",
        "type",
        "code",
        "param",
    }
)
# A shape report's keys are the field names Runpod put in the handler's input (the
# mapping the OpenAI probe looks for), not values, so any short lowercase identifier is
# kept; anything else (an id, free text) is dropped and counted.
_INPUT_SHAPE_KEY = re.compile(r"^[a-z][a-z0-9_]{0,39}$")
_JSON_TYPES = frozenset({"null", "boolean", "number", "string", "array", "object"})

# Job statuses from the design, plus `/purge-queue`'s `"completed"`.
JOB_STATUSES = frozenset(
    {"IN_QUEUE", "IN_PROGRESS", "COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT", "completed"}
)
HTTP_TITLES = frozenset(status.phrase for status in http.HTTPStatus)

# Error `code`s the live API answers with that the spec's `ConflictCode` does not list
# (observed 2026-12-05): a job submitted to an endpoint with `workers.max` 0 gets a 409
# with `ENDPOINT_PAUSED`, before the input is validated.
OBSERVED_CODES = frozenset({"ENDPOINT_PAUSED"})

# Path segments of the management and job APIs, kept literally in paths and URLs.
PATH_WORDS = frozenset(
    {
        "v2",
        "serverless",
        "templates",
        "run",
        "runsync",
        "status",
        "status-sync",
        "stream",
        "cancel",
        "retry",
        "purge-queue",
        "health",
        "openai",
        "v1",
        "chat",
        "completions",
        "models",
    }
)

ID = "<id>"
BASE = "<base>"
_URL = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*://[^/?#\s]*(?P<rest>[/?#].*)?$")
_PLACEHOLDER_SEGMENT = re.compile(r"^\{[a-z_]+\}$")
_NUMBER = re.compile(r"^\d+$")


class RedactionError(ValueError):
    """A fixture holds something that must not leave the machine."""


def spec_allowlist(document: Mapping[str, Any]) -> tuple[frozenset[str], dict[str, frozenset[str]]]:
    """`(allowed_keys, literals)` for `normalize`, from the OpenAPI document.

    `allowed_keys` holds every property name reachable from the management resource,
    error, pagination and list schemas, plus the job and OpenAI fields. `literals` maps a key to its
    closed set: the union of the string enums declared for that property name in those
    schemas (for example `type`, `flashboot`, and `code` from `ConflictCode`), the job
    statuses for `status`, and the HTTP reason phrases for `title`.
    """
    keys: set[str] = set(JOB_FIELDS | OPENAI_FIELDS)
    enums: dict[str, set[str]] = {}
    walker = _SchemaWalker(document)
    for name in _SCHEMAS:
        walker.walk({"$ref": f"#/components/schemas/{name}"}, keys, enums)
    enums.setdefault("status", set()).update(JOB_STATUSES)
    enums.setdefault("title", set()).update(HTTP_TITLES)
    enums.setdefault("code", set()).update(OBSERVED_CODES)
    return frozenset(keys), {key: frozenset(values) for key, values in enums.items()}


class _SchemaWalker:
    def __init__(self, document: Mapping[str, Any]) -> None:
        self._document = document
        self._seen: set[str] = set()

    def _lookup(self, ref: str) -> Any:
        node: Any = self._document
        for part in ref.removeprefix("#/").split("/"):
            node = node[part.replace("~1", "/").replace("~0", "~")]
        return node

    def enum_of(self, schema: Any) -> set[str]:
        """String enum values of `schema`, looking through `$ref` and combinators."""
        if not isinstance(schema, dict):
            return set()
        values = {v for v in schema.get("enum", []) if isinstance(v, str)}
        if isinstance(schema.get("const"), str):
            values.add(schema["const"])
        if "$ref" in schema:
            values |= self.enum_of(self._lookup(schema["$ref"]))
        for combinator in ("allOf", "oneOf", "anyOf"):
            for member in schema.get(combinator, []):
                values |= self.enum_of(member)
        return values

    def walk(self, schema: Any, keys: set[str], enums: dict[str, set[str]]) -> None:
        if not isinstance(schema, dict):
            return
        ref = schema.get("$ref")
        if ref is not None:
            if ref not in self._seen:
                self._seen.add(ref)
                self.walk(self._lookup(ref), keys, enums)
        for name, prop in schema.get("properties", {}).items():
            keys.add(name)
            values = self.enum_of(prop)
            if values:
                enums.setdefault(name, set()).update(values)
            self.walk(prop, keys, enums)
        for combinator in ("allOf", "oneOf", "anyOf", "prefixItems"):
            for member in schema.get(combinator, []):
                self.walk(member, keys, enums)
        for child in ("items", "additionalProperties", "if", "then", "else", "not"):
            self.walk(schema.get(child), keys, enums)


def normalize_path(path: str, ids: Collection[str]) -> str:
    """Replace created ids with `<id>` and any other unknown segment with `<str>`.

    Query parameter names are kept; values are kept only when numeric.
    """
    path, _, query = path.partition("?")
    segments = [_path_segment(segment, ids) for segment in path.split("/")]
    out = "/".join(segments)
    if query:
        params = []
        for param in query.split("&"):
            name, sep, value = param.partition("=")
            name = name if name.isidentifier() else "<str>"
            value = value if _NUMBER.match(value) or not value else "<str>"
            params.append(f"{name}{sep}{value}")
        out += "?" + "&".join(params)
    return out


def _path_segment(segment: str, ids: Collection[str]) -> str:
    if segment in ids:
        return ID
    if not segment or segment in PATH_WORDS or _PLACEHOLDER_SEGMENT.match(segment):
        return segment
    return "<str>"


# The conformance handler's echo of the route the OpenAI route puts in job input: a
# lowercase path with no dots, so it can carry no hostname, id or key.
_ROUTE_PATH = re.compile(r"^/?[a-z0-9_]{1,40}(?:/[a-z0-9_]{1,40}){0,4}$")


def _string(
    value: str, key: str | None, literals: Mapping[str, frozenset[str]], ids: Collection[str]
) -> str:
    if value in ids:
        return ID
    url = _URL.match(value)
    if url:
        return BASE + normalize_path(url.group("rest") or "", ids)
    if key == "marker" or (key is not None and value in literals.get(key, frozenset())):
        return value
    if key == "openaiRoute" and _ROUTE_PATH.match(value):
        return value
    return "<str>"


def _input_shape(value: object, allowed_keys: frozenset[str]) -> object:
    """Keep identifier-like field names and fixed JSON type names in shape reports."""
    if isinstance(value, dict):
        out = {
            key: _input_shape(item, allowed_keys)
            for key, item in value.items()
            if key in allowed_keys or _INPUT_SHAPE_KEY.match(key)
        }
        if len(out) != len(value):
            out["_droppedKeys"] = len(value) - len(out)
        return out
    return value if isinstance(value, str) and value in _JSON_TYPES else "<str>"


def normalize(
    value: object,
    allowed_keys: frozenset[str],
    literals: Mapping[str, frozenset[str]],
    *,
    ids: Collection[str] = (),
    key: str | None = None,
) -> object:
    """Allowlist export of a JSON value (see the module docstring).

    Dict keys outside `allowed_keys` are dropped and counted in `"_droppedKeys"`. Lists
    keep every element. `key` is the property the value sits under, for literal lookup.
    """
    if key == "inputShape" and isinstance(value, dict):
        return _input_shape(value, allowed_keys)
    if isinstance(value, dict):
        out: dict[str, object] = {}
        dropped = 0
        for name, item in value.items():
            if name in allowed_keys:
                out[name] = normalize(item, allowed_keys, literals, ids=ids, key=name)
            else:
                dropped += 1
        if dropped:
            out["_droppedKeys"] = dropped
        return out
    if isinstance(value, list):
        return [normalize(item, allowed_keys, literals, ids=ids, key=key) for item in value]
    if isinstance(value, bool):
        return "<bool>"
    if isinstance(value, int):
        return value if key == "i" else "<int>"
    if isinstance(value, float):
        return "<float>"
    if isinstance(value, str):
        return _string(value, key, literals, ids)
    return None


def snapshot(
    value: object,
    allowed_keys: frozenset[str],
    literals: Mapping[str, frozenset[str]],
    *,
    ids: Collection[str] = (),
    key: str | None = None,
) -> object:
    """Like `normalize`, but numbers, booleans and empty strings keep their values.

    For scenario observations of defaults and derived facts, whose values are synthetic
    or defaults. Strings other than `""` are still masked unless literal.
    """
    if key == "inputShape" and isinstance(value, dict):
        return _input_shape(value, allowed_keys)
    if isinstance(value, dict):
        out: dict[str, object] = {}
        dropped = 0
        for name, item in value.items():
            if name in allowed_keys:
                out[name] = snapshot(item, allowed_keys, literals, ids=ids, key=name)
            else:
                dropped += 1
        if dropped:
            out["_droppedKeys"] = dropped
        return out
    if isinstance(value, list):
        return [snapshot(item, allowed_keys, literals, ids=ids, key=key) for item in value]
    if isinstance(value, bool | int | float) or value is None or value == "":
        return value
    if isinstance(value, str):
        return _string(value, key, literals, ids)
    return None


_KEY_LIKE = re.compile(r"[A-Za-z0-9]{32,}")
_HOSTNAME = re.compile(
    r"(?i)(?<![\w.-])(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.)+[a-z]{2,63}(?![\w-])"
    r"|(?<![\w.])\d{1,3}(?:\.\d{1,3}){3}(?![\w.])"
    r"|\blocalhost\b"
    r"|://"
)


def _strings(value: object, where: str) -> Iterator[tuple[str, str]]:
    if isinstance(value, dict):
        for name, item in value.items():
            yield str(name), f"{where}.<key>"
            yield from _strings(item, f"{where}.{name}")
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from _strings(item, f"{where}[{index}]")
    elif isinstance(value, str):
        yield value, where


def redact_check(fixture: dict) -> None:
    """Raise `RedactionError` on an API-key-like string or a hostname other than `<base>`.

    The message names where the string is, never the string itself.
    """
    for text, where in _strings(fixture, "$"):
        if "rpa_" in text.lower() or _KEY_LIKE.search(text):
            raise RedactionError(f"fixture holds an API-key-like string at {where}")
        if _HOSTNAME.search(text.replace(BASE, "")):
            raise RedactionError(f"fixture holds a hostname or URL other than <base> at {where}")

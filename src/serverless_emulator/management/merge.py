"""Field-level PATCH merge, following the "PATCH merge table" in docs/design.md.

A `MergeRule` names how one field path of an update request combines with the stored
record:

- `"replace"`: the sent value replaces the stored one.
- `"merge-object"`: recurse into the object; omitted children are left unchanged.
- `"clear-on:<json>"`: like replace, except that sending the sentinel (`null`, `[]`,
  `""`, ...) the spec names as clearing removes the field, so the resource shows its
  unset value.
- `"group-anchor:<anchor>"`: the field and its sibling `<anchor>` are one selection.
  Sending the anchor without this field clears it; sending only this field replaces it
  and keeps the anchor.
"""

import copy
import json
from collections.abc import Mapping

type MergeRule = str

ENDPOINT_MERGE_TABLE: Mapping[str, MergeRule] = {
    "name": "replace",
    "image": "replace",
    "args": 'clear-on:""',
    "entrypoint": "clear-on:[]",
    "cmd": "clear-on:[]",
    "disk": "replace",
    "ports": "replace",
    "env": "replace",
    "registry": "replace",
    "templateId": "replace",
    "cpu": "replace",
    "dataCenterIds": "clear-on:[]",
    "flashboot": "replace",
    "gpu": "merge-object",
    "gpu.pools": "replace",
    "gpu.excludedTypes": "group-anchor:pools",
    "gpu.count": "replace",
    "gpu.allowedCudaVersions": "clear-on:[]",
    "gpu.minCudaVersion": 'clear-on:""',
    "networkVolumes": "clear-on:[]",
    "mounts": "merge-object",
    "mounts.network": "clear-on:[]",
    "mounts.global": "clear-on:[]",
    "mounts.external": "clear-on:[]",
    "scaling": "replace",
    "timeout": "replace",
    "workers": "merge-object",
    "workers.min": "replace",
    "workers.max": "replace",
    "workers.idleTimeout": "replace",
    "workers.initTimeout": "clear-on:null",
}

TEMPLATE_MERGE_TABLE: Mapping[str, MergeRule] = {
    "name": "replace",
    "image": "replace",
    "args": 'clear-on:""',
    "entrypoint": "clear-on:[]",
    "cmd": "clear-on:[]",
    "disk": "replace",
    "ports": "replace",
    "env": "replace",
    "registry": "replace",
    "allowedCudaVersions": "clear-on:[]",
    "category": "replace",
    "mounts": "merge-object",
    "mounts.persistent": "replace",
    "public": "replace",
    "serverless": "replace",
    "startJupyter": "replace",
    "startSsh": "replace",
}


def _is_sentinel(value: object, sentinel: object) -> bool:
    # Compare types too, so `0` never matches `false` and vice versa.
    return type(value) is type(sentinel) and value == sentinel


def merge_patch(
    current: dict, patch: dict, table: Mapping[str, MergeRule], _prefix: str = ""
) -> dict:
    """Return `current` with `patch` merged in per `table`; neither input is modified.

    Every path in `patch` must have a row in `table`; request validation has already
    rejected unknown fields.
    """
    result = copy.deepcopy(current)
    for key, value in patch.items():
        rule = table[f"{_prefix}{key}"]
        if rule == "merge-object":
            stored = result.get(key)
            result[key] = merge_patch(
                stored if isinstance(stored, dict) else {}, value, table, f"{_prefix}{key}."
            )
        elif rule.startswith("clear-on:") and _is_sentinel(
            value, json.loads(rule.removeprefix("clear-on:"))
        ):
            result.pop(key, None)
        else:
            result[key] = copy.deepcopy(value)
    for path, rule in table.items():
        parent, _, field = path.rpartition(".")
        in_this_object = (f"{parent}." if parent else "") == _prefix
        if in_this_object and rule.startswith("group-anchor:"):
            if rule.removeprefix("group-anchor:") in patch and field not in patch:
                result.pop(field, None)
    return result

"""Versioned logical relation descriptors shared by planning and projection DDL.

These descriptors specify bytes to be hashed; they do not materialize or seal
relations. Physical SQL and full row/closure verification belong to the engines.
"""

from __future__ import annotations

from importlib.resources import files
from typing import Any

from .canonical import canonical_digest, loads
from .errors import V4Error


def relation_bundle() -> dict[str, Any]:
    """Return a fresh copy so callers cannot mutate a later identity calculation."""
    try:
        raw = files("pipeline.v4").joinpath("contracts/relation-schemas-v1.json").read_bytes()
    except OSError:
        raise V4Error("package_resource_missing", "The installed relation contract is unavailable.",
                      "Reinstall the complete, verified V4 package.") from None
    return loads(raw)


def relation_schema(name: str) -> dict[str, Any]:
    try:
        return relation_bundle()["relations"][name]
    except KeyError:
        raise V4Error("schema_mismatch", "Unknown logical relation schema.",
                      "Select a relation from the installed V4 contract bundle.") from None


def schema_digest(name: str) -> str:
    return canonical_digest(relation_schema(name))


def stage_schema_digest(stage: str) -> str:
    """Bind named output descriptors, enums and constraints without clock/labels."""
    bundle = relation_bundle()
    try:
        names = bundle["stage_outputs"][stage]
    except KeyError:
        raise V4Error("schema_mismatch", "Unknown V4 stage output schema.",
                      "Select a material stage from P through L.") from None
    fields = {field["name"] for name in names for field in bundle["relations"][name]["fields"]}
    bindings = {name: bundle["enum_bindings"][name] for name in names
                if name in bundle["enum_bindings"]}
    array_bindings = {name: bundle["array_enum_bindings"][name] for name in names
                      if name in bundle["array_enum_bindings"]}
    enum_names = {enum for mapping in [*bindings.values(), *array_bindings.values()]
                  for enum in mapping.values()}
    constraints = {}
    for key, value in bundle["constraints"].items():
        if isinstance(value, dict):
            constraints[key] = {name: value[name] for name in names if name in value}
        elif key == "foreign_keys":
            constraints[key] = [item for item in value if item["relation"] in names]
        else:
            constraints[key] = [field for field in value if field in fields]
    # Only relevant dictionaries participate: a ranking enum change must not
    # invalidate property support, or silently become an upstream dependency.
    return canonical_digest({
        "schema": "v4.stage-output-schema/1",
        "stage": stage,
        "relations": [bundle["relations"][name] for name in sorted(names)],
        "enum_bindings": bindings,
        "array_enum_bindings": array_bindings,
        "enums": {name: bundle["enums"][name] for name in sorted(enum_names)},
        "constraints": constraints,
    })

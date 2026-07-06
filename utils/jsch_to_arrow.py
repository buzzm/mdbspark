"""
Convert a JSON Schema (draft 2020-12) object schema to a PyArrow schema.

Mirrors jsch_to_spark.py in structure and type coverage.

Supported type mappings:
    string                    -> pa.string()
    string / format:date-time -> pa.timestamp('ms')
    string / format:decimal128-> pa.decimal128(38, 10)
    string / format:objectid  -> pa.string()
    string / format:binary    -> pa.binary()
    integer                   -> pa.int64()
    number                    -> pa.float64()
    boolean                   -> pa.bool_()
    object                    -> pa.struct([...])  (recursive)
    array                     -> pa.list_(...)     (recursive into items)
    anyOf [T, null]           -> T, nullable       (Tier 1: silent)
    anyOf [int, number, ...]  -> widest numeric    (Tier 2: warn)
    anyOf [incompatible, ...] -> ValueError        (Tier 3: fail loudly)

Fields absent from the schema's "required" array are nullable.
"""

from __future__ import annotations

import warnings
import pyarrow as pa

_FORMAT_MAP: dict[str, pa.DataType] = {
    "date-time":  pa.timestamp("ms"),
    "decimal128": pa.decimal128(38, 10),
    "objectid":   pa.string(),
    "binary":     pa.binary(),
}

_NUMERIC_PRECEDENCE = ["integer", "number"]


def _scalar(typ: str, fmt: str | None) -> pa.DataType:
    if typ == "string":
        return _FORMAT_MAP.get(fmt, pa.string())
    if typ == "integer": return pa.int64()
    if typ == "number":  return pa.float64()
    if typ == "boolean": return pa.bool_()
    raise ValueError(f"Unsupported scalar type: {typ!r}")


def _fields(node: dict) -> list[pa.Field]:
    properties = node.get("properties", {})
    required   = set(node.get("required", []))
    return [
        pa.field(name, _convert(prop), nullable=(name not in required))
        for name, prop in properties.items()
    ]


def _convert(node: dict) -> pa.DataType:
    if "anyOf" in node:
        return _resolve_any_of(node["anyOf"])
    typ = node.get("type")
    if typ == "object":
        return pa.struct(_fields(node))
    if typ == "array":
        items = node.get("items", {})
        return pa.list_(_convert(items) if items else pa.string())
    return _scalar(typ, node.get("format"))


def _resolve_any_of(schemas: list[dict]) -> pa.DataType:
    non_null = [s for s in schemas if s.get("type") != "null"]

    if len(non_null) == 1:
        return _convert(non_null[0])

    types = [s.get("type") for s in non_null]
    if all(t in _NUMERIC_PRECEDENCE for t in types):
        widest = max(types, key=lambda t: _NUMERIC_PRECEDENCE.index(t))
        warnings.warn(f"anyOf {types} widened to {widest!r}", stacklevel=3)
        return _scalar(widest, None)

    raise ValueError(
        f"Cannot resolve anyOf to a single Arrow type: {schemas}\n"
        "Resolve the union in the schema or flatten it in the pipeline."
    )


def to_arrow(schema: dict) -> pa.Schema:
    """
    Entry point. Pass the parsed contents of a .bson.jsch file.
    The top-level schema must be type:object.
    Returns a pa.Schema (table-level); nested objects become pa.struct().
    """
    if schema.get("type") != "object":
        raise ValueError("Top-level schema must be type:object")
    return pa.schema(_fields(schema))

"""
Convert a JSON Schema (draft 2020-12) object schema to a PySpark StructType.

Supported type mappings:
    string                    -> StringType
    string / format:date-time -> TimestampType
    string / format:decimal128-> DecimalType(38, 10)
    string / format:objectid  -> StringType
    integer                   -> LongType
    number                    -> DoubleType
    boolean                   -> BooleanType
    object                    -> StructType  (recursive)
    array                     -> ArrayType   (recursive into items)
    anyOf [T, null]           -> T, nullable=True  (Tier 1: silent)
    anyOf [int, number, ...]  -> widest numeric    (Tier 2: warn)
    anyOf [incompatible, ...] -> ValueError        (Tier 3: fail loudly)

Fields present in the schema's "required" array are marked nullable=False;
all others are nullable=True.
"""

from __future__ import annotations

import warnings
from pyspark.sql.types import (
    ArrayType, BinaryType, BooleanType, DataType, DecimalType, DoubleType,
    LongType, StringType, StructField, StructType, TimestampType,
)

_FORMAT_MAP: dict[str, DataType] = {
    "date-time":  TimestampType(),
    "decimal128": DecimalType(38, 10),
    "objectid":   StringType(),
    "binary":     BinaryType(),
}

# Numeric widening precedence (highest index wins)
_NUMERIC_PRECEDENCE = ["integer", "number"]


def _scalar(typ: str, fmt: str | None) -> DataType:
    if typ == "string":
        return _FORMAT_MAP.get(fmt, StringType())
    if typ == "integer": return LongType()
    if typ == "number":  return DoubleType()
    if typ == "boolean": return BooleanType()
    raise ValueError(f"Unsupported scalar type: {typ!r}")


def _convert(node: dict) -> DataType:
    if "anyOf" in node:
        return _resolve_any_of(node["anyOf"])

    typ = node.get("type")
    if typ == "object":
        return _convert_object(node)
    if typ == "array":
        items = node.get("items", {})
        return ArrayType(_convert(items) if items else StringType(), containsNull=True)
    return _scalar(typ, node.get("format"))


def _convert_object(node: dict) -> StructType:
    properties = node.get("properties", {})
    required   = set(node.get("required", []))
    return StructType([
        StructField(name, _convert(prop), nullable=(name not in required))
        for name, prop in properties.items()
    ])


def _resolve_any_of(schemas: list[dict]) -> DataType:
    non_null = [s for s in schemas if s.get("type") != "null"]

    # Tier 1: single non-null type + null  →  resolved type, nullable via StructField
    if len(non_null) == 1:
        return _convert(non_null[0])

    # Tier 2: all numeric  →  widen to broadest
    types = [s.get("type") for s in non_null]
    if all(t in _NUMERIC_PRECEDENCE for t in types):
        widest = max(types, key=lambda t: _NUMERIC_PRECEDENCE.index(t))
        warnings.warn(f"anyOf {types} widened to {widest!r}", stacklevel=3)
        return _scalar(widest, None)

    # Tier 3: incompatible union  →  fail loudly
    raise ValueError(
        f"Cannot resolve anyOf to a single Spark type: {schemas}\n"
        "Resolve the union in the schema or flatten it in the pipeline."
    )


def to_spark(schema: dict) -> StructType:
    """
    Entry point.  Pass the parsed contents of a .bson.jsch file.
    The top-level schema must be type:object.
    """
    if schema.get("type") != "object":
        raise ValueError("Top-level schema must be type:object")
    return _convert_object(schema)

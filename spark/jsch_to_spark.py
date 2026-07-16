"""
Convert a JSON Schema (draft 2020-12) object schema to a PySpark StructType.

Supported type mappings:
    string                    -> StringType
    string / format:date-time -> TimestampType
    string / format:decimal128-> DecimalType(x-precision, x-scale)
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

Decimal128 precision/scale come from the "x-precision"/"x-scale" annotations
emitted by gen_orders.py and bson2schema.py. Schemas written before those
annotations existed, or by other tools, fall back to DECIMAL_FALLBACK and log
at INFO -- (38, 10) holds most real data but silently rounds anything with more
than 10 fractional digits, so the annotations are always preferable.
"""

from __future__ import annotations

import logging
import warnings
from pyspark.sql.types import (
    ArrayType, BinaryType, BooleanType, DataType, DecimalType, DoubleType,
    LongType, StringType, StructField, StructType, TimestampType,
)

_log = logging.getLogger(__name__)

MAX_DECIMAL_PRECISION = 38          # Spark's DecimalType ceiling
DECIMAL_FALLBACK = (38, 10)         # used only when the schema is unannotated

_FORMAT_MAP: dict[str, DataType] = {
    "date-time":  TimestampType(),
    "objectid":   StringType(),
    "binary":     BinaryType(),
}

# Numeric widening precedence (highest index wins)
_NUMERIC_PRECEDENCE = ["integer", "number"]


def _decimal(node: dict) -> DecimalType:
    precision, scale = node.get("x-precision"), node.get("x-scale")
    if precision is None or scale is None:
        precision, scale = DECIMAL_FALLBACK
        _log.info("decimal128 without x-precision/x-scale; assuming DecimalType%s. "
                  "Regenerate the schema to carry the observed scale.", DECIMAL_FALLBACK)
    elif not (1 <= precision <= MAX_DECIMAL_PRECISION and 0 <= scale <= precision):
        raise ValueError(
            f"decimal128 x-precision={precision}, x-scale={scale} is not a valid "
            f"DecimalType: need 1 <= precision <= {MAX_DECIMAL_PRECISION} and "
            f"0 <= scale <= precision."
        )
    return DecimalType(precision, scale)


def _scalar(typ: str, fmt: str | None, node: dict) -> DataType:
    if typ == "string":
        if fmt == "decimal128":
            return _decimal(node)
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
    return _scalar(typ, node.get("format"), node)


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
        return _scalar(widest, None, {})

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

"""
Compile pinned JSON Schemas into Delta-compatible Arrow schemas and values.

The compiler derives a stable shape from schema declarations, never from input rows.
Use SchemaBundle to validate records before converting them with the compiled shape.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timezone
import itertools
import json
import re
from typing import TYPE_CHECKING, Any

import pyarrow as pa

from lamp_py.utils.schema_tools.json_schema import SchemaBundle

if TYPE_CHECKING:
    from collections.abc import Mapping

    from referencing._core import Resolver
    from referencing.jsonschema import Schema

KINDS = {"null", "boolean", "integer", "number", "string", "array", "object"}
type Fragment = tuple[Mapping[str, Any], Resolver[Schema]]


def parse_utc_timestamp(value: str) -> datetime:
    """Parse an explicitly zoned timestamp and normalize to UTC."""
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError("Timestamps must include a timezone")
    return result.astimezone(timezone.utc)


def literal_kind(value: Any) -> str:
    """
    Classify a JSON literal from a schema's ``const`` or ``enum``.

    Check booleans before integers because Python treats ``bool`` as an ``int``
    subclass. JSON Schema treats floats with no fractional part as integers.
    """
    if value is None:
        return "null"
    elif isinstance(value, bool):
        return "boolean"
    elif isinstance(value, int):
        return "integer"
    elif isinstance(value, float):
        return "integer" if value.is_integer() else "number"
    elif isinstance(value, str):
        return "string"
    elif isinstance(value, dict):
        return "object"
    elif isinstance(value, list):
        return "array"
    else:
        raise ValueError(f"Unsupported JSON literal type: {type(value).__name__}")


def declared_kinds(schema: Mapping[str, Any]) -> set[str]:
    """
    Determine which JSON kinds can satisfy this fragment's type constraints.

    Without ``type``, start with all JSON kinds. ``const`` and ``enum`` can both
    narrow the result; neither takes precedence over the other. The full schema
    validator still checks literal values, not just their kinds.
    """
    if "type" not in schema:
        kinds = KINDS.copy()
    elif isinstance(schema["type"], str):
        kinds = {schema["type"]}
    elif isinstance(schema["type"], list):
        kinds = set(schema["type"])
    else:
        raise ValueError("JSON Schema type must be a string or a list of strings")

    # JSON Schema's number type includes integers.
    if "number" in kinds:
        kinds.add("integer")
    if "const" in schema:
        kinds &= {literal_kind(schema["const"])}
    if "enum" in schema:
        kinds &= {literal_kind(value) for value in schema["enum"]}
    return kinds


def variants(
    schema: Schema, resolver: Resolver[Schema], event_type: str | None = None, depth: int = 0
) -> list[list[Fragment]]:
    """
    Expand a schema into alternative branches of jointly applied fragments.

    Each fragment keeps its own reference resolver so nested references still
    resolve relative to the document that declared them.
    """
    if depth > 32:
        raise ValueError("Recursive schemas are not supported")
    if schema is False:
        return []
    if schema is True:
        schema = {}
    discriminator = schema.get("properties", {}).get("type", {})
    if event_type is not None and isinstance(discriminator, dict):
        if "const" in discriminator and discriminator["const"] != event_type:
            return []
        if "enum" in discriminator and event_type not in discriminator["enum"]:
            return []
    result: list[list[Fragment]] = [[(schema, resolver)]]
    components = list(schema.get("allOf", []))
    if "$ref" in schema:
        resolved = resolver.lookup(schema["$ref"])
        result = variants(resolved.contents, resolved.resolver, event_type, depth + 1)
        # Draft 2020-12 applies sibling constraints alongside the referenced schema.
        result = [parts + [(schema, resolver)] for parts in result]
    for component in components:
        result = combine(result, variants(component, resolver, event_type, depth + 1))
    for keyword in ("oneOf", "anyOf"):
        if keyword in schema:
            choices = [
                parts for option in schema[keyword] for parts in variants(option, resolver, event_type, depth + 1)
            ]
            result = combine(result, choices)
    return result


def combine(left: list[list[Fragment]], right: list[list[Fragment]]) -> list[list[Fragment]]:
    """Bound schema expansion rather than allowing combinatorial resource exhaustion."""
    if len(left) * len(right) > 128:
        raise ValueError("Schema has too many combined union branches")
    return [a + b for a, b in itertools.product(left, right)]


@dataclass
class ValueSchema:
    """
    Describe how to convert one schema-defined value to Arrow.

    Keep the property and item schemas even when the value is stored as a JSON
    string, so conversion can still check for undeclared nested fields.
    """

    dtype: pa.DataType
    fields: dict[str, ValueSchema] = field(default_factory=dict)
    item: ValueSchema | None = None
    json_encoded: bool = False

    def convert(self, value: Any, path: str = "") -> Any:
        """
        Convert an already-validated value into the Python representation Arrow expects.

        Missing declared properties become nulls. Undeclared properties raise
        an error that identifies the containing object by its path.
        """
        if value is None:
            return None
        converted: Any
        if isinstance(value, dict):
            extra = value.keys() - self.fields.keys()
            if extra:
                raise ValueError(f"Undeclared fields at {path or '/'}: {', '.join(sorted(extra))}")
            converted = {name: node.convert(value.get(name), f"{path}/{name}") for name, node in self.fields.items()}
        elif isinstance(value, list):
            if self.item is None:
                raise ValueError(f"Array lacks an item schema at {path}")
            converted = [self.item.convert(item, f"{path}/{index}") for index, item in enumerate(value)]
        else:
            converted = value

        if self.json_encoded:
            # Encode the original value so unions preserve its JSON type and shape.
            return json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False)
        elif pa.types.is_struct(self.dtype) or pa.types.is_list(self.dtype):
            return converted
        elif pa.types.is_timestamp(self.dtype):
            return parse_utc_timestamp(value)
        elif pa.types.is_date(self.dtype):
            return date.fromisoformat(value)
        elif pa.types.is_integer(self.dtype):
            if isinstance(value, float) and value.is_integer():
                value = int(value)
            return pa.scalar(value, type=self.dtype).as_py()
        elif pa.types.is_boolean(self.dtype) or pa.types.is_floating(self.dtype) or pa.types.is_string(self.dtype):
            return pa.scalar(value, type=self.dtype).as_py()
        else:
            raise ValueError(f"Unsupported Arrow type at {path or '/'}: {self.dtype}")


def compile_value(branches: list[list[Fragment]], depth: int = 0) -> ValueSchema:
    """
    Compile all compatible alternatives to one stable Arrow representation.

    Null values stay null in the chosen Arrow type. Alternatives with no single
    concrete representation, and objects without named fields, use a JSON string.
    """
    if depth > 32:
        raise ValueError("Recursive schemas are not supported")
    viable = compatible_branches(branches)
    fields = compile_fields(viable, depth)
    item = compile_items(viable, depth)
    kinds = set().union(*(kinds for _, kinds in viable)) - {"null"}
    if "number" in kinds:
        # One floating-point Arrow type can represent both numeric alternatives.
        kinds.discard("integer")
    encoded = len(kinds) != 1 or ("object" in kinds and not fields)
    dtype = pa.string()
    if not encoded:
        kind = next(iter(kinds))
        if kind == "object":
            dtype = pa.struct([pa.field(name, node.dtype) for name, node in fields.items()])
        elif kind == "array":
            if item is None:
                raise ValueError("Array schema must explicitly declare items")
            dtype = pa.list_(item.dtype)
        else:
            dtype = primitive_type(kind, viable)
    return ValueSchema(dtype, fields, item, encoded)


def compatible_branches(branches: list[list[Fragment]]) -> list[tuple[list[Fragment], set[str]]]:
    """Discard impossible type intersections, such as a base scalar alternative narrowed to an object."""
    viable = []
    for parts in branches:
        kinds = set(KINDS)
        for schema, _ in parts:
            if any(key in schema for key in ("if", "then", "else", "patternProperties", "prefixItems")):
                raise ValueError("Conditional, patterned, and tuple schemas are not supported")
            kinds &= declared_kinds(schema)
        if kinds:
            if not any(any(key in schema for key in ("type", "const", "enum")) for schema, _ in parts):
                raise ValueError("Schema must explicitly declare every field's type")
            viable.append((parts, kinds))
    if not viable:
        raise ValueError("Schema has no compatible type")
    return viable


def compile_fields(viable: list[tuple[list[Fragment], set[str]]], depth: int) -> dict[str, ValueSchema]:
    """Collect declared object properties across alternatives while retaining each property's constraints."""
    fields: dict[str, ValueSchema] = {}
    object_parts = [parts for parts, kinds in viable if "object" in kinds]
    names = sorted({name for parts in object_parts for schema, _ in parts for name in schema.get("properties", {})})
    if len({name.lower() for name in names}) != len(names) or any(re.search(r"[ ,;{}()\n\t=]", name) for name in names):
        raise ValueError("Schema field names are not compatible with Delta")
    for name in names:
        alternatives = []
        for parts in object_parts:
            constraints = [
                variants(schema["properties"][name], resolver)
                for schema, resolver in parts
                if name in schema.get("properties", {})
            ]
            if constraints:
                # Intersect declarations within this branch; keep other branches as alternatives.
                merged: list[list[Fragment]] = [[]]
                for constraint in constraints:
                    merged = combine(merged, constraint)
                alternatives.extend(merged)
        fields[name] = compile_value(alternatives, depth + 1)
    return fields


def compile_items(viable: list[tuple[list[Fragment], set[str]]], depth: int) -> ValueSchema | None:
    """Intersect item constraints within each array alternative."""
    alternatives = []
    for parts, kinds in viable:
        if "array" not in kinds:
            continue
        merged: list[list[Fragment]] = [[]]
        for schema, resolver in parts:
            if "items" in schema:
                merged = combine(merged, variants(schema["items"], resolver))
        if merged == [[]]:
            raise ValueError("Array schema must explicitly declare items")
        alternatives.extend(merged)
    return compile_value(alternatives, depth + 1) if alternatives else None


def primitive_type(kind: str, viable: list[tuple[list[Fragment], set[str]]]) -> pa.DataType:
    """
    Map primitive kinds to Arrow types.

    Use a temporal type only if every viable string branch consistently declares
    the same temporal format. Otherwise keep a string column.
    """
    formats = [
        {schema["format"] for schema, _ in parts if "format" in schema} for parts, kinds in viable if "string" in kinds
    ]
    if kind == "string" and all(value == {"date-time"} for value in formats):
        return pa.timestamp("us", tz="UTC")
    if kind == "string" and all(value == {"date"} for value in formats):
        return pa.date32()
    return {"boolean": pa.bool_(), "integer": pa.int64(), "number": pa.float64(), "string": pa.string()}[kind]


@dataclass(frozen=True)
class CompiledArrowSchema:
    """
    Pair a table's Arrow schema with the converter for a whole input object.

    Use ``schema`` to construct Arrow tables and ``root.convert`` to prepare
    each row after JSON Schema validation.
    """

    schema: pa.Schema
    root: ValueSchema


def compile_arrow_schema(bundle: SchemaBundle, filename: str, *, event_type: str | None = None) -> CompiledArrowSchema:
    """
    Compile an object schema into named Arrow columns without inspecting any data.

    Pass ``event_type`` to narrow top-level alternatives with a ``type`` property
    constrained by ``const`` or ``enum``. This changes only the derived Arrow
    shape; ``bundle.validator(filename)`` still checks the full JSON Schema.
    """
    document, resolver = bundle.schema_context(filename)
    root = compile_value(variants(document, resolver, event_type))
    if not pa.types.is_struct(root.dtype):
        raise ValueError("A table schema must define an object with named fields")
    return CompiledArrowSchema(pa.schema(list(root.dtype)), root)

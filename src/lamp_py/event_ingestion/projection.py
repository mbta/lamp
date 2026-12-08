"""Derive complete Delta rows from repository schemas, never from observed events."""

from dataclasses import dataclass, field
from datetime import date
import hashlib
import itertools
import json
import logging
from pathlib import Path
import re
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker
import pyarrow as pa
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012

from lamp_py.event_ingestion.config import TableConfig, pointer_parts, timestamp

KINDS = {"null", "boolean", "integer", "number", "string", "array", "object"}
Fragment = tuple[dict[str, Any], Any]


def literal_kind(value: Any) -> str:
    """Derive a type from an explicit schema constant, not an event value."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "integer" if value.is_integer() else "number"
    if isinstance(value, str):
        return "string"
    return "object" if isinstance(value, dict) else "array"


def declared_kinds(schema: dict[str, Any]) -> set[str]:
    """Return types allowed by explicit type/const/enum constraints."""
    declared = schema.get("type", list(KINDS))
    kinds = set([declared] if isinstance(declared, str) else declared)
    if "number" in kinds:
        kinds.add("integer")
    if "const" in schema:
        kinds &= {literal_kind(schema["const"])}
    if "enum" in schema:
        kinds &= {literal_kind(value) for value in schema["enum"]}
    return kinds


def variants(schema: Any, resolver: Any, event_type: str | None = None, depth: int = 0) -> list[list[Fragment]]:
    """Expand schema intersections/unions, keeping reference scopes and event discriminators."""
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
    """A statically compiled value, including recursive strict-field checks."""

    dtype: pa.DataType
    fields: dict[str, "ValueSchema"] = field(default_factory=dict)
    item: "ValueSchema | None" = None
    json_encoded: bool = False

    def declared_values(self, value: Any) -> Any:
        """Copy only declared fields for an additive-change compatibility check."""
        if isinstance(value, dict):
            return {
                name: self.fields[name].declared_values(item) for name, item in value.items() if name in self.fields
            }
        if isinstance(value, list) and self.item is not None:
            return [self.item.declared_values(item) for item in value]
        return value

    def convert(self, value: Any, path: str = "") -> Any:
        """Reject undeclared properties before converting or JSON-encoding a value."""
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
            return json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False)
        if pa.types.is_struct(self.dtype) or pa.types.is_list(self.dtype):
            return converted
        if pa.types.is_timestamp(self.dtype):
            return timestamp(value)
        if pa.types.is_date(self.dtype):
            return date.fromisoformat(value)
        if pa.types.is_integer(self.dtype) and isinstance(value, float) and value.is_integer():
            value = int(value)
        return pa.scalar(value, type=self.dtype).as_py()


def compile_value(branches: list[list[Fragment]], depth: int = 0) -> ValueSchema:
    """Compile all schema-defined alternatives into one stable Arrow representation."""
    if depth > 32:
        raise ValueError("Recursive schemas are not supported")
    viable = compatible_branches(branches)
    fields = compile_fields(viable, depth)
    item = compile_items(viable, depth)
    kinds = set().union(*(kinds for _, kinds in viable)) - {"null"}
    if "number" in kinds:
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
        raise ValueError("Schema has no compatible type for this event")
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
    """Map primitive schema types and consistently declared temporal formats to Arrow."""
    formats = [
        {schema["format"] for schema, _ in parts if "format" in schema} for parts, kinds in viable if "string" in kinds
    ]
    if kind == "string" and all(value == {"date-time"} for value in formats):
        return pa.timestamp("us", tz="UTC")
    if kind == "string" and all(value == {"date"} for value in formats):
        return pa.date32()
    return {"boolean": pa.bool_(), "integer": pa.int64(), "number": pa.float64(), "string": pa.string()}[kind]


class SchemaBundle:
    """Resolve the repository's pinned schema files without fetching event-provided URLs."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory.resolve()
        self.documents: dict[Path, dict[str, Any]] = {}
        registry: Registry = Registry()
        for path in sorted(self.directory.rglob("*.json")):
            document = json.loads(path.read_bytes())
            Draft202012Validator.check_schema(document)
            if document.get("$id", "").startswith("https://github.com/mbta/schemas/"):
                normalize_mbta_root_refs(document)
            resource = Resource.from_contents(document, default_specification=DRAFT202012)
            registry = registry.with_resource(path.as_uri(), resource)
            if "$id" in document:
                registry = registry.with_resource(document["$id"], resource)
            self.documents[path] = document
        self.registry = registry

    def root(self, filename: str, event_type: str) -> tuple[ValueSchema, Draft202012Validator]:
        """Compile the complete event schema, specializing umbrella schemas by event type."""
        path = (self.directory / filename).resolve()
        if not path.is_relative_to(self.directory):
            raise ValueError("Schema files must be inside schema_dir")
        document = self.documents[path]
        resolver = self.registry.resolver(document.get("$id", path.as_uri()))
        return compile_value(variants(document, resolver, event_type)), Draft202012Validator(
            document, registry=self.registry, format_checker=FormatChecker()
        )


def normalize_mbta_root_refs(schema: Any) -> None:
    """Accept MBTA's legacy '#/' root references without modifying the upstream files."""
    if not isinstance(schema, dict):
        return
    reference = schema.get("$ref")
    if isinstance(reference, str) and reference.endswith("#/"):
        logging.warning("Normalizing MBTA schema root reference %s to %s", reference, reference[:-1])
        schema["$ref"] = reference[:-1]
    for keyword in ("properties", "$defs", "definitions", "patternProperties", "dependentSchemas"):
        for child in schema.get(keyword, {}).values():
            normalize_mbta_root_refs(child)
    for keyword in ("allOf", "anyOf", "oneOf", "prefixItems"):
        for child in schema.get(keyword, []):
            normalize_mbta_root_refs(child)
    for keyword in ("items", "additionalProperties", "not", "if", "then", "else", "contains"):
        normalize_mbta_root_refs(schema.get(keyword))


class Projection:
    """Validate and retain the complete schema-defined event as one Delta row."""

    def __init__(self, event_type: str, config: TableConfig, bundle: SchemaBundle) -> None:
        self.event_type = event_type
        self.config = config
        self.root, self.validator = bundle.root(config.schema, event_type)
        if not pa.types.is_struct(self.root.dtype):
            raise ValueError("An event schema must define an object with named fields")
        payload = self.root.fields.get("data")
        self.payload_columns: tuple[str, ...] = ()
        fields = list(self.root.dtype)
        if payload is not None and pa.types.is_struct(payload.dtype):
            self.payload_columns = tuple(payload.fields)
            fields = [column for column in fields if column.name != "data"] + [
                pa.field(name, node.dtype) for name, node in payload.fields.items()
            ]
        names = [column.name.lower() for column in fields]
        if len(set(names)) != len(names):
            raise ValueError("Payload columns conflict with CloudEvent envelope columns")
        if any(name.startswith("lamp_") for name in names):
            raise ValueError("Schema uses reserved lamp_ metadata fields")
        self.partition_columns = ["lamp_event_date"]
        if config.partition == "hour":
            self.partition_columns.append("lamp_event_hour")
        self.schema = pa.schema(
            fields
            + [pa.field("lamp_row_id", pa.string(), nullable=False)]
            + [pa.field(name, pa.string(), nullable=False) for name in self.partition_columns]
        )

    def row(self, event: dict[str, Any]) -> dict[str, Any]:
        """Validate before conversion; never discard unknown input fields."""
        if event.get("type") != self.event_type or event.get("specversion") != "1.0":
            raise ValueError("Unexpected CloudEvent type or specversion")
        if any(not isinstance(event.get(key), str) or not event[key] for key in ("id", "source")):
            raise ValueError("CloudEvents require nonempty string id and source")
        error = next(self.validator.iter_errors(event), None)
        if error is not None:
            raise ValueError(
                f"Invalid {self.event_type} event at /{'/'.join(map(str, error.absolute_path))}: {error.validator}"
            )
        event_time: Any = event
        for part in pointer_parts(self.config.event_time):
            event_time = event_time.get(part) if isinstance(event_time, dict) else None
        if not isinstance(event_time, str):
            raise ValueError("Event partition time must be a non-null timestamp string")
        instant = timestamp(event_time)
        row = self.root.convert(event)
        if self.payload_columns:
            payload = row.pop("data")
            row.update(dict.fromkeys(self.payload_columns) if payload is None else payload)
        identity = json.dumps([event["source"], event["id"]], separators=(",", ":"))
        row["lamp_row_id"] = hashlib.sha256(identity.encode()).hexdigest()
        row["lamp_event_date"] = instant.strftime("%Y-%m-%d")
        if self.config.partition == "hour":
            row["lamp_event_hour"] = instant.strftime("%H")
        return row

    def table(self, rows: list[dict[str, Any]]) -> pa.Table:
        """Convert every validated event to a row, including repeat deliveries."""
        return pa.Table.from_pylist(rows, schema=self.schema)

    def has_only_undeclared_fields(self, event: dict[str, Any]) -> bool:
        """Check whether a failed event would pass if its undeclared fields were removed."""
        declared = self.root.declared_values(event)
        if declared == event:
            return False
        try:
            self.row(declared)
        except (ValueError, OverflowError):
            return False
        return True

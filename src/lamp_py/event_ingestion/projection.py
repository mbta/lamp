"""Compile schema-backed projections without inferring types from event values."""

from dataclasses import dataclass
from datetime import date
import hashlib
import json
from pathlib import Path
from typing import Any, Iterator

from jsonschema import Draft202012Validator, FormatChecker
import pyarrow as pa
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012

from lamp_py.event_ingestion.config import TableConfig, pointer_parts, timestamp


@dataclass
class SchemaNode:
    """Schema fragments with their reference scopes preserved across allOf."""

    fragments: list[tuple[dict[str, Any], Any]]

    def pieces(self, depth: int = 0) -> Iterator[tuple[dict[str, Any], Any]]:
        """Resolve references and intersections; refuse ambiguous unions."""
        if depth > 32:
            raise ValueError("Recursive schema requires an explicit output_type")
        for schema, resolver in self.fragments:
            if not isinstance(schema, dict):
                raise ValueError("Unspecified schema requires an explicit output_type")
            if ("anyOf" in schema or "oneOf" in schema) and schema.get("type") not in (
                "string",
                "boolean",
                "integer",
                "number",
            ):
                raise ValueError("Union schema requires an explicit output_type")
            if "$ref" in schema:
                resolved = resolver.lookup(schema["$ref"])
                yield from SchemaNode([(resolved.contents, resolved.resolver)]).pieces(depth + 1)
            for component in schema.get("allOf", []):
                yield from SchemaNode([(component, resolver)]).pieces(depth + 1)
            yield schema, resolver

    def at(self, path: str) -> "SchemaNode":
        """Follow object properties, not runtime array indices."""
        node = self
        for part in pointer_parts(path):
            fragments = [
                (schema["properties"][part], resolver)
                for schema, resolver in node.pieces()
                if part in schema.get("properties", {})
            ]
            if not fragments:
                raise ValueError(f"Undeclared schema path {path}; configure an explicit output_type")
            node = SchemaNode(fragments)
        return node

    def items(self) -> "SchemaNode":
        """Return the schema of homogeneous array elements."""
        fragments = [(schema["items"], resolver) for schema, resolver in self.pieces() if "items" in schema]
        if not fragments:
            raise ValueError("Expansion/list column needs an explicit items schema")
        return SchemaNode(fragments)

    def arrow_type(self, depth: int = 0) -> pa.DataType:
        """Translate explicitly declared JSON Schema types to Delta-compatible Arrow types."""
        if depth > 32:
            raise ValueError("Recursive schema requires an explicit output_type")
        pieces = list(self.pieces())
        types: set[str] = set()
        for schema, _ in pieces:
            declared = schema.get("type", [])
            types.update([declared] if isinstance(declared, str) else declared)
        types.discard("null")
        if len(types) != 1:
            raise ValueError("Missing or ambiguous schema type; configure an explicit output_type")
        kind = types.pop()
        primitives = {"boolean": pa.bool_(), "integer": pa.int64(), "number": pa.float64()}
        if kind in primitives:
            return primitives[kind]
        if kind == "string":
            formats = {schema["format"] for schema, _ in pieces if "format" in schema}
            if formats == {"date-time"}:
                return pa.timestamp("us", tz="UTC")
            if formats == {"date"}:
                return pa.date32()
            return pa.string()
        if kind == "array":
            return pa.list_(self.items().arrow_type(depth + 1))
        if kind == "object":
            names = sorted({name for schema, _ in pieces for name in schema.get("properties", {})})
            if not names:
                raise ValueError("Object without declared properties requires an explicit output_type")
            return pa.struct(
                [
                    pa.field(
                        name,
                        self.at("/" + name.replace("~", "~0").replace("/", "~1")).arrow_type(depth + 1),
                    )
                    for name in names
                ]
            )
        raise ValueError(f"Unsupported schema type: {kind}")


class SchemaBundle:
    """Resolve a pinned, local schema bundle without fetching event-provided URLs."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory.resolve()
        self.documents: dict[Path, dict[str, Any]] = {}
        registry: Registry = Registry()
        digest = hashlib.sha256()
        for path in sorted(self.directory.rglob("*.json")):
            contents = path.read_bytes()
            document = json.loads(contents)
            Draft202012Validator.check_schema(document)
            resource = Resource.from_contents(document, default_specification=DRAFT202012)
            registry = registry.with_resource(path.as_uri(), resource)
            if "$id" in document:
                registry = registry.with_resource(document["$id"], resource)
            self.documents[path] = document
            digest.update(str(path.relative_to(self.directory)).encode())
            digest.update(contents)
        self.registry = registry
        self.digest = digest.hexdigest()

    def root(self, filename: str) -> tuple[SchemaNode, Draft202012Validator]:
        """Compile validation and reference resolution for a configured schema."""
        path = (self.directory / filename).resolve()
        if not path.is_relative_to(self.directory):
            raise ValueError("Schema files must be inside schema_dir")
        document = self.documents[path]
        resolver = self.registry.resolver(document.get("$id", path.as_uri()))
        return SchemaNode([(document, resolver)]), Draft202012Validator(
            document, registry=self.registry, format_checker=FormatChecker()
        )


def override_type(definition: Any) -> pa.DataType:
    """Parse an explicit scalar, list, or struct output type."""
    primitives = {
        "string": pa.string(),
        "bool": pa.bool_(),
        "int16": pa.int16(),
        "int32": pa.int32(),
        "int64": pa.int64(),
        "float32": pa.float32(),
        "float64": pa.float64(),
        "date": pa.date32(),
        "timestamp": pa.timestamp("us", tz="UTC"),
    }
    if isinstance(definition, str) and definition in primitives:
        return primitives[definition]
    if isinstance(definition, dict) and set(definition) == {"list"}:
        return pa.list_(override_type(definition["list"]))
    if isinstance(definition, dict) and set(definition) == {"struct"} and definition["struct"]:
        return pa.struct([pa.field(name, override_type(value)) for name, value in definition["struct"].items()])
    raise ValueError(f"Unsupported output_type: {definition}")


def select(value: Any, path: str) -> Any:
    """Select an object path, returning null for missing optional values."""
    for part in pointer_parts(path):
        if value is None:
            return None
        if not isinstance(value, dict):
            raise ValueError(f"Path {path} traverses a non-object; use an explicit expansion for arrays")
        value = value.get(part)
    return value


def convert(value: Any, dtype: pa.DataType) -> Any:
    """Convert only according to the declared output type, never observed-value inference."""
    if value is None:
        return None
    if pa.types.is_timestamp(dtype):
        return timestamp(value)
    if pa.types.is_date(dtype):
        return date.fromisoformat(value)
    if pa.types.is_struct(dtype):
        if not isinstance(value, dict):
            raise ValueError("Struct output requires an object")
        return {field.name: convert(value.get(field.name), field.type) for field in dtype}
    if pa.types.is_list(dtype):
        if not isinstance(value, list):
            raise ValueError("List output requires an array")
        return [convert(item, dtype.value_type) for item in value]
    # Arrow enforces ranges and rejects incompatible values rather than stringifying
    # objects, truncating floats, or guessing a type from the batch.
    if pa.types.is_integer(dtype):
        if isinstance(value, float) and value.is_integer():
            value = int(value)
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError("Integer output requires an integer")
    return pa.scalar(value, type=dtype).as_py()


class Projection:
    """Validate an event, expand nested lists, and project a fixed Arrow schema."""

    def __init__(self, event_type: str, config: TableConfig, bundle: SchemaBundle) -> None:
        self.event_type = event_type
        self.config = config
        root, self.validator = bundle.root(config.schema)
        contexts = {"event": root}
        for expansion in config.expand:
            contexts[expansion.alias] = contexts[expansion.context].at(expansion.path).items()
        fields = [
            pa.field(
                name,
                (
                    override_type(column.output_type)
                    if column.output_type is not None
                    else contexts[column.context].at(column.path).arrow_type()
                ),
            )
            for name, column in config.columns.items()
        ]
        self.partition_columns = ["lamp_event_date"]
        if config.partition == "hour":
            self.partition_columns.append("lamp_event_hour")
        self.schema = pa.schema(
            fields
            + [pa.field("lamp_row_id", pa.string(), nullable=False)]
            + [pa.field(name, pa.string(), nullable=False) for name in self.partition_columns]
        )

    def rows(self, event: dict[str, Any]) -> list[dict[str, Any]]:
        """Produce all rows for one immutable CloudEvent."""
        if event.get("type") != self.event_type or event.get("specversion") != "1.0":
            raise ValueError("Unexpected CloudEvent type or specversion")
        if any(not isinstance(event.get(key), str) or not event[key] for key in ("id", "source")):
            raise ValueError("CloudEvents require nonempty string id and source")
        error = next(self.validator.iter_errors(event), None)
        if error is not None:
            # Do not include payloads or validation messages that may contain PII.
            raise ValueError(
                f"Invalid {self.event_type} event at /{'/'.join(map(str, error.absolute_path))}: {error.validator}"
            )
        event_time = select(event, self.config.event_time)
        if not isinstance(event_time, str):
            raise ValueError("Event partition time must be a non-null timestamp string")
        instant = timestamp(event_time)
        rows = []
        for context, indices in self.contexts(event):
            row = {
                name: convert(select(context[column.context], column.path), self.schema.field(name).type)
                for name, column in self.config.columns.items()
            }
            identity = json.dumps([event["source"], event["id"], indices], separators=(",", ":"))
            row["lamp_row_id"] = hashlib.sha256(identity.encode()).hexdigest()
            row["lamp_event_date"] = instant.strftime("%Y-%m-%d")
            if self.config.partition == "hour":
                row["lamp_event_hour"] = instant.strftime("%H")
            rows.append(row)
        return rows

    def contexts(self, event: dict[str, Any]) -> list[tuple[dict[str, Any], list[int]]]:
        """Expand one nested chain, retaining parent contexts and stable array indices."""
        contexts: list[tuple[dict[str, Any], list[int]]] = [({"event": event}, [])]
        for expansion in self.config.expand:
            expanded = []
            for context, indices in contexts:
                items = select(context[expansion.context], expansion.path)
                if items is not None and not isinstance(items, list):
                    raise ValueError("Expansion requires an array")
                if not items and expansion.preserve_parent:
                    expanded.append(({**context, expansion.alias: None}, indices + [-1]))
                for index, item in enumerate(items or []):
                    expanded.append(({**context, expansion.alias: item}, indices + [index]))
            contexts = expanded
        return contexts

    def table(self, rows: list[dict[str, Any]]) -> pa.Table:
        """Deduplicate repeated deliveries within a batch before an insert-only merge."""
        unique: dict[str, dict[str, Any]] = {}
        for row in rows:
            identity = row["lamp_row_id"]
            if identity in unique and unique[identity] != row:
                raise ValueError("Repeated event identity has conflicting output values")
            unique[identity] = row
        return pa.Table.from_pylist(list(unique.values()), schema=self.schema)

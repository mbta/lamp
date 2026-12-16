"""Compile and convert rows independently of the CloudEvent ingestion job."""

from datetime import date, datetime, timezone
import json
from pathlib import Path

import pyarrow as pa
import pytest

from lamp_py.utils.schema_tools.json_schema import SchemaBundle
from lamp_py.utils.schema_tools.jsonschema_to_arrow import (
    ValueSchema,
    compile_arrow_schema,
    declared_kinds,
    literal_kind,
)


@pytest.fixture
def bundle(tmp_path: Path) -> SchemaBundle:
    """Register a plain table schema with a referenced object and a scalar union."""
    observation = {
        "type": "object",
        "properties": {
            "count": {"type": "integer"},
            "day": {"type": "string", "format": "date"},
            "value": {"type": ["string", "boolean", "null"]},
        },
    }
    table = {
        "type": "object",
        "properties": {
            "recorded": {"type": "string", "format": "date-time"},
            "observations": {"type": "array", "items": {"$ref": "observation.json"}},
        },
    }
    for filename, schema in (("table.json", table), ("observation.json", observation)):
        (tmp_path / filename).write_text(json.dumps(schema))
    return SchemaBundle(tmp_path)


def test_compiled_schema_builds_arrow_table_from_converted_values(bundle: SchemaBundle) -> None:
    """Reference scopes and Arrow conversions produce a typed table."""
    compiled = compile_arrow_schema(bundle, "table.json")
    assert compiled.schema == pa.schema(
        [
            (
                "observations",
                pa.list_(pa.struct([("count", pa.int64()), ("day", pa.date32()), ("value", pa.string())])),
            ),
            ("recorded", pa.timestamp("us", tz="UTC")),
        ]
    )
    value = {
        "recorded": "2026-11-20T23:00:00.123456-05:00",
        "observations": [
            {"count": 2.0, "day": "2026-11-20", "value": False},
            {"value": None},
        ],
    }
    bundle.validator("table.json").validate(value)
    data = pa.Table.from_pylist([compiled.root.convert(value)], schema=compiled.schema)
    assert data.to_pylist() == [
        {
            "observations": [
                {"count": 2, "day": date(2026, 11, 20), "value": "false"},
                {"count": None, "day": None, "value": None},
            ],
            "recorded": datetime(2026, 11, 21, 4, 0, 0, 123456, tzinfo=timezone.utc),
        }
    ]


def test_conversion_rejects_undeclared_nested_values(bundle: SchemaBundle) -> None:
    """Conversion never silently drops values even when JSON Schema allows them."""
    value = {"observations": [{"extra": 1}]}
    bundle.validator("table.json").validate(value)
    compiled = compile_arrow_schema(bundle, "table.json")
    with pytest.raises(ValueError, match="Undeclared fields at /observations/0: extra"):
        compiled.root.convert(value)


def test_conversion_rejects_unhandled_arrow_type() -> None:
    """Do not fall back to Arrow's scalar converter for an unhandled type."""
    with pytest.raises(ValueError, match="Unsupported Arrow type at /payload: binary"):
        ValueSchema(pa.binary()).convert(b"data", path="/payload")


def test_literal_kind_requires_an_actual_json_array() -> None:
    """Distinguish JSON arrays and objects from unsupported Python values."""
    assert literal_kind([]) == "array"
    assert literal_kind({}) == "object"
    with pytest.raises(ValueError, match="Unsupported JSON literal type: tuple"):
        literal_kind(())


def test_declared_kinds_intersects_type_const_and_enum() -> None:
    """Overlapping keywords constrain the same value rather than acting as alternatives."""
    schema = {"type": ["number", "boolean"], "const": 2.0, "enum": [2, False]}
    assert declared_kinds(schema) == {"integer"}
    assert declared_kinds({**schema, "enum": [False]}) == set()


def test_event_type_narrows_the_schema_without_replacing_its_validator(tmp_path: Path) -> None:
    """Specialization selects the shape, while the full bundle still validates both variants."""
    schema = {
        "type": "object",
        "oneOf": [
            {"properties": {"type": {"const": "first"}, "a": {"type": "integer"}}, "required": ["type", "a"]},
            {"properties": {"type": {"enum": ["second"]}, "b": {"type": "boolean"}}, "required": ["type", "b"]},
        ],
    }
    filename = "umbrella.json"
    (tmp_path / filename).write_text(json.dumps(schema))
    bundle = SchemaBundle(tmp_path)
    assert compile_arrow_schema(bundle, filename).schema.names == ["a", "b", "type"]
    assert compile_arrow_schema(bundle, filename, event_type="first").schema == pa.schema(
        [("a", pa.int64()), ("type", pa.string())]
    )
    second = compile_arrow_schema(bundle, filename, event_type="second")
    assert second.schema == pa.schema([("b", pa.bool_()), ("type", pa.string())])
    value = {"type": "second", "b": False}
    bundle.validator(filename).validate(value)
    assert second.root.convert(value) == value
    with pytest.raises(ValueError, match="no compatible type"):
        compile_arrow_schema(bundle, filename, event_type="missing")

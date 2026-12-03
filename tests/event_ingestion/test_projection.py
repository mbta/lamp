"""Complete schema-derived rows, strict fields, and schema-defined union encoding."""

import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from lamp_py.event_ingestion.projection import Projection, SchemaBundle
from .conftest import Setup


def projection(setup: Setup) -> Projection:
    """Compile the configured test event from the repository-style schema bundle."""
    return Projection("test.event", setup.config.tables["test.event"], SchemaBundle(Path(setup.config.schema_dir)))


def add_property(setup: Setup, definition: dict[str, Any]) -> None:
    """Extend the fixture's schema, not a separate ingestion specification."""
    path = Path(setup.config.schema_dir) / "event.json"
    schema = json.loads(path.read_text())
    schema["properties"]["data"]["properties"]["value"] = definition
    path.write_text(json.dumps(schema))


def test_full_event_schema_types(setup: Setup) -> None:
    """Retain the envelope and nested lists/structs without a column mapping."""
    compiled = projection(setup)
    row = compiled.row(setup.event)
    assert row["id"] == setup.event["id"]
    assert row["source"] == setup.event["source"]
    assert [trip["id"] for trip in row["data"]["trips"]] == ["trip-1", "trip-2"]
    assert [stop["delay"] for trip in row["data"]["trips"] for stop in trip["stops"]] == [12, None, None]
    assert row["lamp_event_date"] == "2026-11-20"
    assert row["lamp_event_hour"] == "04"
    assert compiled.schema.field("time").type == pa.timestamp("us", tz="UTC")
    assert compiled.schema.field("specversion").type == pa.string()
    assert compiled.table([row, row]).num_rows == 1


@pytest.mark.parametrize("level", ["envelope", "payload", "array_item"])
def test_unknown_fields_rejected_recursively(setup: Setup, level: str) -> None:
    """Permissive upstream additionalProperties must not silently drop new event fields."""
    containers = {
        "envelope": setup.event,
        "payload": setup.event["data"],
        "array_item": setup.event["data"]["trips"][0]["stops"][0],
    }
    containers[level]["unexpected"] = "private-value"
    with pytest.raises(ValueError, match="Undeclared fields") as error:
        projection(setup).row(setup.event)
    assert "private-value" not in str(error.value)


def test_no_inferred_types(setup: Setup) -> None:
    """An untyped field fails even when no incoming event includes it."""
    add_property(setup, {})
    with pytest.raises(ValueError, match="explicitly declare"):
        projection(setup)


def test_schema_validation_still_applies(setup: Setup) -> None:
    """A correct field name does not bypass the schema's value validation."""
    setup.event["data"]["trips"][0]["stops"][0]["delay"] = "private-invalid-value"
    with pytest.raises(ValueError, match="Invalid test.event") as error:
        projection(setup).row(setup.event)
    assert "private-invalid-value" not in str(error.value)


def test_empty_list_preserves_event(setup: Setup) -> None:
    """An event with empty arrays still produces exactly one row."""
    setup.event["data"]["trips"] = []
    compiled = projection(setup)
    table = compiled.table([compiled.row(setup.event)])
    assert table.num_rows == 1
    assert table["data"].to_pylist()[0]["trips"] == []


@pytest.mark.parametrize("value", [None, "2026-11-20T12:00:00", "not-a-time"])
def test_invalid_partition_time(setup: Setup, value: str | None) -> None:
    """Partition times never fall back to arrival time."""
    setup.event["time"] = value
    with pytest.raises(ValueError):
        projection(setup).row(setup.event)


@pytest.mark.parametrize("value", [False, True, 1, 1.25, "1", "false", 'a"b', None])
def test_union_encodes_only_ambiguous_fields(setup: Setup, value: Any) -> None:
    """JSON preserves the original type of a mixed-type field, while other fields stay typed."""
    add_property(setup, {"anyOf": [{"type": kind} for kind in ("number", "string", "boolean", "null")]})
    setup.event["data"]["value"] = value
    compiled = projection(setup)
    row = compiled.row(setup.event)
    encoded = row["data"]["value"]
    if value is None:
        assert encoded is None
    else:
        assert json.loads(encoded) == value
        assert type(json.loads(encoded)) is type(value)
    assert row["id"] == "event-1"
    assert compiled.schema.field("data").type.field("value").type == pa.string()
    assert (
        compiled.schema.field("data")
        .type.field("trips")
        .type.value_type.field("stops")
        .type.value_type.field("delay")
        .type
        == pa.int64()
    )


def test_unknown_fields_inside_json_union_are_rejected(setup: Setup) -> None:
    """JSON encoding must not provide an escape hatch for undeclared object properties."""
    add_property(
        setup,
        {
            "anyOf": [
                {"type": "string"},
                {"type": "object", "properties": {"declared": {"type": "string"}}},
            ]
        },
    )
    setup.event["data"]["value"] = {"declared": "ok"}
    assert json.loads(projection(setup).row(setup.event)["data"]["value"]) == {"declared": "ok"}
    setup.event["data"]["value"]["extra"] = 1
    with pytest.raises(ValueError, match="Undeclared fields"):
        projection(setup).row(setup.event)


def test_umbrella_schema_selects_payload_by_type(setup: Setup, caplog: pytest.LogCaptureFixture) -> None:
    """RailDS-style envelope refs and discriminated payloads compile without a parallel ingestion schema."""
    base = {
        "$id": "https://github.com/mbta/schemas/blob/main/schemas/base.json",
        "type": "object",
        "properties": {
            "id": {"type": "string"},
            "source": {"type": "string"},
            "type": {"type": "string"},
            "specversion": {"type": "string"},
            "time": {"type": "string", "format": "date-time"},
            "data": {"anyOf": [{"type": "object"}, {"type": "array"}, {"type": "string"}]},
        },
    }
    payload = {
        "$id": "https://github.com/mbta/schemas/blob/main/schemas/payload.json",
        "type": "object",
        "properties": {"value": {"anyOf": [{"type": "number"}, {"type": "boolean"}, {"type": "string"}]}},
        "required": ["value"],
    }
    umbrella = {
        "$id": "https://github.com/mbta/schemas/blob/main/schemas/umbrella.json",
        "$ref": "base.json",
        "properties": {"specversion": {"const": "1.0"}},
        "oneOf": [
            {"properties": {"type": {"const": "test.event"}, "data": {"$ref": "payload.json#/"}}},
            {
                "properties": {
                    "type": {"const": "other.event"},
                    "data": {"type": "object", "properties": {"other_only": {"type": "integer"}}},
                }
            },
        ],
    }
    for name, schema in [("base.json", base), ("payload.json", payload), ("umbrella.json", umbrella)]:
        (Path(setup.config.schema_dir) / name).write_text(json.dumps(schema))
    setup.config.tables["test.event"] = replace(setup.config.tables["test.event"], schema="umbrella.json")
    setup.event["data"] = {"value": True}
    compiled = projection(setup)
    assert compiled.schema.field("data").type.names == ["value"]
    assert compiled.row(setup.event)["data"]["value"] == "true"
    assert "Normalizing MBTA schema root reference" in caplog.text
    assert json.loads((Path(setup.config.schema_dir) / "umbrella.json").read_text()) == umbrella
    setup.event["data"]["other_only"] = 1
    with pytest.raises(ValueError, match="Undeclared fields"):
        compiled.row(setup.event)


def test_union_of_typed_objects_preserves_all_declared_fields(setup: Setup) -> None:
    """Object alternatives stay structs; shape does not depend on which event arrives first."""
    add_property(
        setup,
        {
            "oneOf": [
                {"type": "object", "properties": {"left": {"type": "string"}}, "required": ["left"]},
                {"type": "object", "properties": {"right": {"type": "integer"}}, "required": ["right"]},
            ]
        },
    )
    compiled = projection(setup)
    setup.event["data"]["value"] = {"right": 2}
    assert compiled.row(setup.event)["data"]["value"] == {"left": None, "right": 2}
    setup.event["data"]["value"] = {"left": "a"}
    assert compiled.row(setup.event)["data"]["value"] == {"left": "a", "right": None}


def test_string_union_does_not_apply_optional_date_format(setup: Setup) -> None:
    """A format applying to only one alternative must not constrain all string values."""
    add_property(setup, {"anyOf": [{"type": "string", "format": "date"}, {"type": "string"}]})
    setup.event["data"]["value"] = "not a date"
    assert projection(setup).row(setup.event)["data"]["value"] == "not a date"

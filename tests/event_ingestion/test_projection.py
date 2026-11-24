"""Schema compilation, explicit expansion, and fail-closed projection behavior."""

from dataclasses import replace
import json

import pyarrow as pa
import pytest

from lamp_py.event_ingestion.config import Column, Expansion
from lamp_py.event_ingestion.projection import Projection, SchemaBundle
from .conftest import Setup


def projection(setup: Setup) -> Projection:
    """Compile the configured test event."""
    return Projection("test.event", setup.config.tables["test.event"], SchemaBundle(setup.config.schema_dir))


def test_nested_expansion_and_schema_types(setup: Setup) -> None:
    """Repeat parent fields, resolve refs/allOf, preserve nulls and normalize event partitions."""
    compiled = projection(setup)
    rows = compiled.rows(setup.event)
    assert [row["trip_id"] for row in rows] == ["trip-1", "trip-1", "trip-2"]
    assert [row["delay"] for row in rows] == [12, None, None]
    assert {row["lamp_event_date"] for row in rows} == {"2026-11-20"}
    assert {row["lamp_event_hour"] for row in rows} == {"04"}
    assert len({row["lamp_row_id"] for row in rows}) == 3
    assert compiled.schema.field("delay").type == pa.int64()
    assert compiled.schema.field("event_time").type == pa.timestamp("us", tz="UTC")
    assert compiled.table(rows + rows).num_rows == 3


@pytest.mark.parametrize("path", ["/not_declared", "/data"])
def test_no_inferred_output_type(setup: Setup, path: str) -> None:
    """An undeclared path or nested untyped field fails before reading any events."""
    config = setup.config.tables["test.event"]
    if path == "/data":
        schema_path = setup.config.schema_dir / "event.json"
        schema = json.loads(schema_path.read_text())
        schema["properties"]["data"]["properties"]["unknown"] = {}
        schema_path.write_text(json.dumps(schema))
    setup.config.tables["test.event"] = replace(config, columns={"value": Column(path)})
    with pytest.raises(ValueError, match="explicit output_type"):
        projection(setup)
    setup.config.tables["test.event"] = replace(config, columns={"value": Column("/not_declared", output_type="int64")})
    assert projection(setup).rows(setup.event)[0]["value"] is None


def test_validation_is_not_projection_or_override(setup: Setup) -> None:
    """Permitted unmapped additions are ignored, but invalid mapped data still fails validation."""
    setup.event["data"]["extra"] = {"unexpected": "permitted"}
    assert len(projection(setup).rows(setup.event)) == 3
    setup.event["data"]["trips"][0]["stops"][0]["delay"] = "private-invalid-value"
    with pytest.raises(ValueError, match="Invalid test.event") as error:
        projection(setup).rows(setup.event)
    assert "private-invalid-value" not in str(error.value)


@pytest.mark.parametrize("preserve, expected", [(False, 0), (True, 1)])
def test_empty_expansion(setup: Setup, preserve: bool, expected: int) -> None:
    """Empty and missing lists have explicit inner/outer expansion semantics."""
    config = setup.config.tables["test.event"]
    setup.config.tables["test.event"] = replace(
        config,
        expand=[
            Expansion("/data/trips", "trip", preserve_parent=preserve),
            Expansion("/stops", "stop", context="trip", preserve_parent=preserve),
        ],
    )
    setup.event["data"]["trips"] = []
    rows = projection(setup).rows(setup.event)
    assert len(rows) == expected
    if preserve:
        assert rows[0]["trip_id"] is None
        assert rows[0]["stop_id"] is None


def test_no_implicit_cartesian_product(setup: Setup) -> None:
    """Independent list expansions must not silently multiply rows."""
    with pytest.raises(ValueError, match="nested chain"):
        replace(
            setup.config.tables["test.event"],
            expand=[Expansion("/data/trips", "trip"), Expansion("/data/other", "other")],
        )


def test_typed_list_and_override_range(setup: Setup) -> None:
    """Unexpanded arrays keep declared element types; overrides do not bypass range checks."""
    config = setup.config.tables["test.event"]
    setup.config.tables["test.event"] = replace(
        config,
        expand=[Expansion("/data/trips", "trip")],
        columns={"stops": Column("/stops", context="trip")},
    )
    compiled = projection(setup)
    assert pa.types.is_list(compiled.schema.field("stops").type)
    assert compiled.table(compiled.rows(setup.event)).num_rows == 2
    setup.config.tables["test.event"] = replace(
        config, columns={"delay": Column("/delay", context="stop", output_type="int16")}
    )
    setup.event["data"]["trips"][0]["stops"][0]["delay"] = 32768
    with pytest.raises(pa.ArrowInvalid):
        projection(setup).rows(setup.event)


@pytest.mark.parametrize("value", [None, "2026-11-20T12:00:00", "not-a-time"])
def test_invalid_partition_time(setup: Setup, value: str | None) -> None:
    """Neither missing nor unzoned timestamps silently fall back to ingestion time."""
    setup.event["time"] = value
    with pytest.raises(ValueError):
        projection(setup).rows(setup.event)


def test_explicit_union_override_and_json_pointer_escaping(setup: Setup) -> None:
    """Ambiguous union columns require overrides; escaped property names select the right value."""
    schema_path = setup.config.schema_dir / "event.json"
    schema = json.loads(schema_path.read_text())
    schema["properties"]["data"]["properties"]["a/b~c"] = {"oneOf": [{"type": "string"}, {"type": "integer"}]}
    schema_path.write_text(json.dumps(schema))
    config = replace(
        setup.config.tables["test.event"],
        expand=[],
        columns={"value": Column("/data/a~1b~0c")},
    )
    setup.config.tables["test.event"] = config
    with pytest.raises(ValueError, match="Union schema"):
        projection(setup)
    setup.config.tables["test.event"] = replace(config, columns={"value": Column("/data/a~1b~0c", output_type="int64")})
    setup.event["data"]["a/b~c"] = 5
    assert projection(setup).rows(setup.event)[0]["value"] == 5
    setup.event["data"]["a/b~c"] = "five"
    with pytest.raises(ValueError, match="Integer output"):
        projection(setup).rows(setup.event)

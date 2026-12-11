"""Project JSON records and CloudEvents using pinned local schemas."""

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from lamp_py.utils.schema_tools.cloudevent_projection import CloudEventProjection
from lamp_py.utils.schema_tools.json_schema import SchemaBundle
from lamp_py.utils.schema_tools.projection import Projection


@pytest.fixture
def record_bundle(tmp_path: Path) -> SchemaBundle:
    """Use a non-event schema with a nullable struct and a field named lamp_label."""
    schema = {
        "type": "object",
        "properties": {
            "lamp_label": {"type": "string"},
            "measurements": {
                "type": ["object", "null"],
                "properties": {"count": {"type": "integer", "minimum": 1}},
                "required": ["count"],
            },
        },
        "required": ["lamp_label"],
    }
    (tmp_path / "record.json").write_text(json.dumps(schema))
    return SchemaBundle(tmp_path)


def test_project_records_without_event_metadata(record_bundle: SchemaBundle) -> None:
    """Keep structs nested by default and require neither identity nor a timestamp."""
    projection = Projection("record.json", record_bundle)
    record = {"lamp_label": "counter", "measurements": {"count": 3}}
    assert projection.schema == pa.schema(
        [("lamp_label", pa.string()), ("measurements", pa.struct([("count", pa.int64())]))]
    )
    assert projection.table([projection.row(record)]).to_pylist() == [record]

    flattened = Projection("record.json", record_bundle, flatten="measurements")
    assert flattened.schema == pa.schema([("lamp_label", pa.string()), ("count", pa.int64())])
    assert flattened.row(record) == {"lamp_label": "counter", "count": 3}
    assert flattened.row({"lamp_label": "counter"}) == {"lamp_label": "counter", "count": None}


def test_record_validation_and_additive_probe(record_bundle: SchemaBundle) -> None:
    """Full-schema constraints and undeclared-field checks apply without CloudEvents."""
    projection = Projection("record.json", record_bundle)
    record = {"lamp_label": "counter", "measurements": {"count": 3, "unit": "observations"}}
    with pytest.raises(ValueError, match="Undeclared fields at /measurements: unit"):
        projection.row(record)
    assert projection.has_only_undeclared_fields(record)
    assert record["measurements"] == {"count": 3, "unit": "observations"}
    record["measurements"] = {"count": 0, "unit": "observations"}
    with pytest.raises(ValueError, match=r"Invalid record for record\.json at /measurements/count: minimum"):
        projection.row(record)
    assert not projection.has_only_undeclared_fields(record)


def _bundle(directory: Path, payload: dict[str, Any]) -> SchemaBundle:
    schema = {
        "type": "object",
        "properties": {
            "id": {"type": "string"},
            "source": {"type": "string"},
            "specversion": {"type": "string"},
            "time": {"type": "string", "format": "date-time"},
        },
        "oneOf": [
            {
                "properties": {"type": {"const": "sample"}, "data": {"$ref": "payload.json"}},
                "required": ["type"],
            },
            {
                "properties": {"type": {"const": "other"}, "other": {"type": "string"}},
                "required": ["type", "other"],
            },
        ],
    }
    (directory / "event.json").write_text(json.dumps(schema))
    (directory / "payload.json").write_text(json.dumps(payload))
    return SchemaBundle(directory)


@pytest.fixture
def bundle(tmp_path: Path) -> SchemaBundle:
    """Use a nullable struct with a nested list and schema-only validation rules."""
    return _bundle(
        tmp_path,
        {
            "type": ["object", "null"],
            "properties": {
                "observed/at~": {"type": "string", "format": "date-time"},
                "samples": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {"count": {"type": "integer", "minimum": 1}},
                        "required": ["count"],
                        "additionalProperties": False,
                    },
                },
            },
        },
    )


@pytest.fixture
def event() -> dict[str, Any]:
    """Return a fresh event whose two timestamps cross different UTC day boundaries."""
    return {
        "type": "sample",
        "specversion": "1.0",
        "id": "event-1",
        "source": "urn:sample",
        "time": "2026-11-20T00:30:00+02:00",
        "data": {"observed/at~": "2026-11-20T23:00:00-05:00", "samples": [{"count": 2}]},
    }


def test_project_hourly_arrow_table(bundle: SchemaBundle, event: dict[str, Any]) -> None:
    """Promote a struct, normalize a custom timestamp, and preserve duplicate deliveries."""
    projection = CloudEventProjection(
        "sample", "event.json", bundle, event_time="/data/observed~1at~0", partition="hour"
    )
    assert projection.partition_columns == ["lamp_event_date", "lamp_event_hour"]
    assert projection.schema == pa.schema(
        [
            ("id", pa.string()),
            ("source", pa.string()),
            ("specversion", pa.string()),
            ("time", pa.timestamp("us", tz="UTC")),
            ("type", pa.string()),
            ("observed/at~", pa.timestamp("us", tz="UTC")),
            ("samples", pa.list_(pa.struct([("count", pa.int64())]))),
            pa.field("lamp_row_id", pa.string(), nullable=False),
            pa.field("lamp_event_date", pa.string(), nullable=False),
            pa.field("lamp_event_hour", pa.string(), nullable=False),
        ]
    )
    assert projection.table([]).schema == projection.schema
    row = projection.row(event)
    assert row == {
        "id": "event-1",
        "source": "urn:sample",
        "specversion": "1.0",
        "time": datetime(2026, 11, 19, 22, 30, tzinfo=timezone.utc),
        "type": "sample",
        "observed/at~": datetime(2026, 11, 21, 4, tzinfo=timezone.utc),
        "samples": [{"count": 2}],
        "lamp_row_id": hashlib.sha256(b'["urn:sample","event-1"]').hexdigest(),
        "lamp_event_date": "2026-11-21",
        "lamp_event_hour": "04",
    }
    table = projection.table([row, projection.row(event)])
    assert table.schema == projection.schema
    assert table.to_pylist() == [row, row]


@pytest.mark.parametrize("data_present", [False, True])
def test_absent_or_null_struct_has_null_columns(
    bundle: SchemaBundle, event: dict[str, Any], data_present: bool
) -> None:
    """An absent or explicit null struct still yields all promoted columns."""
    del event["data"]
    if data_present:
        event["data"] = None
    projection = CloudEventProjection("sample", "event.json", bundle)
    row = projection.row(event)
    assert projection.partition_columns == ["lamp_event_date"]
    assert row.keys() == set(projection.schema.names)
    assert row["observed/at~"] is None
    assert row["samples"] is None
    assert row["lamp_event_date"] == "2026-11-19"


def test_nonstruct_payload_stays_in_data(tmp_path: Path, event: dict[str, Any]) -> None:
    """Do not flatten a union just because one alternative is an object."""
    bundle = _bundle(tmp_path, {"type": ["object", "string"], "properties": {"count": {"type": "integer"}}})
    projection = CloudEventProjection("sample", "event.json", bundle)
    event["data"] = {"count": 2}
    assert projection.schema.field("data").type == pa.string()
    assert projection.row(event)["data"] == '{"count":2}'


@pytest.mark.parametrize(("name", "message"), [("ID", "conflict"), ("LAMP_custom", "reserved lamp_")])
def test_rejects_promoted_column_conflicts(tmp_path: Path, name: str, message: str) -> None:
    """Promoted columns cannot shadow envelope or reserved metadata names."""
    bundle = _bundle(tmp_path, {"type": "object", "properties": {name: {"type": "string"}}})
    with pytest.raises(ValueError, match=message):
        CloudEventProjection("sample", "event.json", bundle)


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("type", "other", "type or specversion"),
        ("specversion", "0.3", "type or specversion"),
        ("source", "", "nonempty string id and source"),
        ("id", None, "nonempty string id and source"),
        ("time", None, r"Invalid record for event\.json at /time: type"),
        ("time", "2026-11-20T00:30:00", r"Invalid record for event\.json at /time: format"),
    ],
)
def test_rejects_invalid_envelope_or_full_schema(
    bundle: SchemaBundle, event: dict[str, Any], field: str, value: Any, message: str
) -> None:
    """Validate envelope rules and pinned schema constraints before converting."""
    event[field] = value
    with pytest.raises(ValueError, match=message):
        CloudEventProjection("sample", "event.json", bundle).row(event)


def test_missing_partition_timestamp(bundle: SchemaBundle, event: dict[str, Any]) -> None:
    """A valid schema document still needs an event timestamp at the configured path."""
    projection = CloudEventProjection("sample", "event.json", bundle, event_time="/data/missing")
    with pytest.raises(ValueError, match="non-null timestamp string"):
        projection.row(event)
    event["extra"] = True
    assert not projection.has_only_undeclared_fields(event)


def test_undeclared_fields_probe(bundle: SchemaBundle, event: dict[str, Any]) -> None:
    """Only pruning unknown fields can make a deferred event projectable."""
    projection = CloudEventProjection("sample", "event.json", bundle)
    assert not projection.has_only_undeclared_fields(event)
    event["extra"] = True
    with pytest.raises(ValueError, match="Undeclared fields at /: extra"):
        projection.row(event)
    sample = event["data"]["samples"][0]
    sample["extra"] = True
    with pytest.raises(ValueError, match=r"Invalid record for event\.json at /: oneOf"):
        projection.row(event)
    assert projection.has_only_undeclared_fields(event)
    assert event["extra"] is True and sample["extra"] is True
    sample["count"] = 0
    assert not projection.has_only_undeclared_fields(event)

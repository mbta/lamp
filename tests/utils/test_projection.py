"""Project JSON records using pinned local schemas."""

import json
from pathlib import Path

import pyarrow as pa
import pytest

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

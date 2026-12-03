"""Configuration loading and source ordering contracts."""

import json
from pathlib import Path
from typing import Any

import pytest

from lamp_py.event_ingestion.config import load_config
from .conftest import Setup


@pytest.mark.parametrize("schema_source", ["schemas", "s3://schemas-bucket/releases/v1/schemas/"])
def test_declarative_json_config(setup: Setup, schema_source: str) -> None:
    """Load a schema reference without any separate ingestion column specification."""
    path = Path(setup.config.schema_dir).parent / "config.json"
    definition: dict[str, Any] = {
        "schema_dir": schema_source,
        "checkpoint_bucket": "state",
        "checkpoint_prefix": "events",
        "sources": [
            {
                "name": "test",
                "bucket": "incoming",
                "prefix": "events/",
                "types": ["test.event"],
            }
        ],
        "tables": {
            "test.event": {
                "schema": "event.json",
                "destination": "s3://example/events",
            }
        },
    }
    path.write_text(json.dumps(definition))
    config = load_config(path)
    expected = schema_source if schema_source.startswith("s3://") else setup.config.schema_dir
    assert config.schema_dir == expected
    assert config.tables["test.event"].schema == "event.json"
    definition["tables"]["test.event"]["columns"] = {"event_id": {"path": "/id"}}
    path.write_text(json.dumps(definition))
    with pytest.raises(TypeError, match="columns"):
        load_config(path)

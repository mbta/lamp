"""Configuration loading and source ordering contracts."""

from dataclasses import replace
import json
from typing import Any

import pytest

from lamp_py.event_ingestion.config import load_config
from .conftest import Setup


def test_declarative_json_config(setup: Setup) -> None:
    """Load aliases, relative schema bundles and explicit types from the public config shape."""
    path = setup.config.schema_dir.parent / "config.json"
    definition: dict[str, Any] = {
        "schema_dir": "schemas",
        "checkpoint_bucket": "state",
        "checkpoint_prefix": "events",
        "sources": [
            {
                "name": "test",
                "bucket": "incoming",
                "prefix": "events/",
                "key_pattern": "(?P<cursor>.+)",
                "types": ["test.event"],
            }
        ],
        "tables": {
            "test.event": {
                "schema": "event.json",
                "destination": "s3://example/events",
                "expand": [{"from": "event", "path": "/data/trips", "as": "trip"}],
                "columns": {"trip_id": {"from": "trip", "path": "/id", "output_type": "string"}},
            }
        },
    }
    path.write_text(json.dumps(definition))
    config = load_config(path)
    assert config.schema_dir == setup.config.schema_dir
    assert config.tables["test.event"].columns["trip_id"].context == "trip"
    definition["tables"]["test.event"]["typo"] = True
    path.write_text(json.dumps(definition))
    with pytest.raises(TypeError, match="typo"):
        load_config(path)


def test_timestamp_cursor_ordering(setup: Setup) -> None:
    """Equivalent instants share a boundary even with different timezone offsets."""
    source = replace(setup.config.sources[0], cursor_type="timestamp")
    assert source.order("2026-11-20T12:00:00-05:00") == source.order("2026-11-20T17:00:00Z")
    assert source.order("2026-11-20T12:00:00-05:00") > source.order("2026-11-20T13:00:00Z")
    with pytest.raises(ValueError, match="timezone"):
        source.order("2026-11-20T12:00:00")

"""Configuration loading and isolation of S3 prefixes."""

from dataclasses import replace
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
        "sources": [
            {
                "name": "test",
                "bucket": "incoming",
                "prefix": "events/",
                "archive": "s3://archive/events/",
                "error": "s3://errors/events/",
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
    assert config.sources[0].error == "s3://errors/events/"
    definition["tables"]["test.event"]["columns"] = {"event_id": {"path": "/id"}}
    path.write_text(json.dumps(definition))
    with pytest.raises(TypeError, match="columns"):
        load_config(path)


@pytest.mark.parametrize("archive", ["s3://incoming/events/stored/", "s3://output/delta", "./archive"])
def test_unsafe_archive_rejected(setup: Setup, archive: str) -> None:
    """Reject local storage or an archive that can overlap input or output."""
    with pytest.raises(ValueError, match="Overlapping ingestion prefixes|Expected an S3 bucket and prefix"):
        replace(setup.config, sources=[replace(setup.config.sources[0], archive=archive)])


@pytest.mark.parametrize("error_path", ["s3://archive/events/rejected/", "s3://incoming/events/", "./errors"])
def test_unsafe_error_path_rejected(setup: Setup, error_path: str) -> None:
    """Reject error destinations that overlap other prefixes or are not on S3."""
    with pytest.raises(ValueError, match="Overlapping ingestion prefixes|Expected an S3 bucket and prefix"):
        replace(setup.config, sources=[replace(setup.config.sources[0], error=error_path)])


def test_local_event_destination_rejected(setup: Setup) -> None:
    """A local schema directory does not enable local event I/O."""
    with pytest.raises(ValueError, match="Expected an S3 bucket and prefix"):
        replace(setup.config.tables["test.event"], destination="./delta")

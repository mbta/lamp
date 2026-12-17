"""Tests for CloudEvent ingestion schema configuration."""

import json
from pathlib import Path
from typing import Any

import pytest

from lamp_py.cloudevents.config import load_config

EXAMPLE_CONFIG = Path(__file__).resolve().parents[2] / "src/lamp_py/cloudevents/example.json"


@pytest.fixture(name="config_data")
def fixture_config_data() -> dict[str, Any]:
    """Start with the deployment example and override only the field under test."""
    return dict(json.loads(EXAMPLE_CONFIG.read_text()))


def test_schema_dir_defaults_to_packaged_schemas(tmp_path: Path, config_data: dict[str, Any]) -> None:
    """A config outside the image's working directory can omit schema_dir."""
    config_path = tmp_path / "config.json"
    config_path.write_text(json.dumps(config_data))
    assert load_config(config_path).schema_dir == Path("/lamp/schemas")


@pytest.mark.parametrize("absolute", [False, True])
def test_schema_dir_accepts_local_override(tmp_path: Path, config_data: dict[str, Any], absolute: bool) -> None:
    """Preserve absolute paths and resolve relative paths against the config file."""
    config_path = tmp_path / "config.json"
    schema_dir = tmp_path / "local-schemas"
    config_data["schema_dir"] = str(schema_dir) if absolute else schema_dir.name
    config_path.write_text(json.dumps(config_data))
    assert load_config(config_path).schema_dir == schema_dir.resolve()


def test_schema_dir_rejects_s3_uri(tmp_path: Path, config_data: dict[str, Any]) -> None:
    """An old S3 schema config fails at parsing instead of being treated as a local path."""
    config_path = tmp_path / "config.json"
    config_data["schema_dir"] = "s3://schema-bucket/releases/schemas/"
    config_path.write_text(json.dumps(config_data))
    with pytest.raises(ValueError, match="schema_dir must be a local directory path"):
        load_config(config_path)

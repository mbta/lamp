"""Verify startup schema staging with a paginated S3 source."""

from dataclasses import replace
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from lamp_py.event_ingestion import pipeline, schema_staging
from .conftest import Setup


def test_s3_schemas_match_local_bundle(setup: Setup, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Resolve nested references the same way regardless of schema origin."""
    staging_root = tmp_path / "staging"
    monkeypatch.setattr(schema_staging, "SCHEMA_STAGING_ROOT", staging_root)
    directory = Path(setup.config.schema_dir)
    event_path = directory / "event.json"
    doc = json.loads(event_path.read_bytes())
    items = doc["properties"]["data"]["properties"]["trips"]["items"]["allOf"][1]["properties"]["stops"]["items"]
    items["$ref"] = "nested/common.json#/$defs/stop"
    event_path.write_text(json.dumps(doc), encoding="utf-8")
    nested = directory / "nested"
    nested.mkdir()
    common = json.loads((directory / "common.json").read_bytes())
    common["$id"] = "https://example.test/nested/common.json"
    (directory / "common.json").unlink()
    (nested / "common.json").write_text(json.dumps(common), encoding="utf-8")
    for path in directory.rglob("*.json"):
        setup.s3.data["schemas", f"releases/pinned/{path.relative_to(directory).as_posix()}"] = path.read_bytes()
    setup.s3.data["schemas", "releases/pinned/README.md"] = b"not a schema"
    setup.s3.data["schemas", "releases/pinned-other/invalid.json"] = b"not JSON"

    local_job = pipeline.Ingestion(setup.config, setup.s3)
    assert not setup.s3.reads
    config = replace(setup.config, schema_dir="s3://schemas/releases/pinned")
    client_factory = Mock(return_value=setup.s3)
    monkeypatch.setattr(pipeline.boto3, "client", client_factory)
    monkeypatch.setattr(pipeline, "READ_WORKERS", 12)
    monkeypatch.setattr(pipeline, "ARCHIVE_WORKERS", 30)
    remote_job = pipeline.Ingestion(config)
    assert client_factory.call_count == 1
    assert client_factory.call_args.args == ("s3",)
    assert client_factory.call_args.kwargs["config"].max_pool_connections == 30
    assert set(setup.s3.reads) == {"releases/pinned/event.json", "releases/pinned/nested/common.json"}
    assert remote_job.projections["test.event"].row(setup.event) == local_job.projections["test.event"].row(setup.event)
    assert not list(staging_root.iterdir())


@pytest.mark.parametrize(
    ("key", "message"),
    [("bundle/../event.json", "Invalid relative schema object key"), ("bundle/README.md", "No JSON schemas found")],
)
def test_invalid_s3_bundle_is_not_retained(
    setup: Setup, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, key: str, message: str
) -> None:
    """Startup fails on invalid sources and cleans up any staging directory."""
    staging_root = tmp_path / "staging"
    monkeypatch.setattr(schema_staging, "SCHEMA_STAGING_ROOT", staging_root)
    setup.s3.data["schemas", key] = b"{}"
    config = replace(setup.config, schema_dir="s3://schemas/bundle/")
    with pytest.raises(ValueError, match=message):
        pipeline.Ingestion(config, setup.s3)
    assert not list(staging_root.iterdir())

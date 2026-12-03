"""Local ingestion and Delta writes without S3 clients or AWS credentials."""

from dataclasses import replace
import gzip
import json
from pathlib import Path
import sys
from typing import Any

from deltalake import DeltaTable
import pytest

from lamp_py.event_ingestion import local, pipeline
from lamp_py.event_ingestion.config import Config
from .conftest import Setup


def local_config(setup: Setup, input_path: Path) -> Config:
    """Use local input and checkpoints, retaining the same projection and cursor semantics."""
    source = replace(setup.config.sources[0], bucket=None, prefix="", path=str(input_path))
    return replace(
        setup.config,
        sources=[source],
        checkpoint_bucket=None,
        checkpoint_prefix="",
        checkpoint_dir=str(input_path.parent / "checkpoints"),
    )


@pytest.mark.parametrize("single_file, compressed", [(False, False), (False, True), (True, False), (True, True)])
def test_local_cli_round_trip(
    setup: Setup, monkeypatch: pytest.MonkeyPatch, single_file: bool, compressed: bool
) -> None:
    """The actual entry point resolves relative local paths, writes Delta and resumes without AWS."""
    root = Path(setup.config.schema_dir).parent
    directory = root / "input" / "sequence=1"
    directory.mkdir(parents=True)
    filename = directory / ("1.ndjson.gz" if compressed else "1.ndjson")
    contents = json.dumps([setup.event, setup.event]).encode()
    original = gzip.compress(contents) if compressed else contents
    filename.write_bytes(original)
    source_path = filename if single_file else root / "input"
    definition = {
        "schema_dir": "schemas",
        "checkpoint_dir": "checkpoints",
        "sources": [
            {
                "name": "test",
                "path": str(source_path.relative_to(root)),
                "types": ["test.event"],
            }
        ],
        "tables": {
            "test.event": {
                "schema": "event.json",
                "destination": "output",
            }
        },
    }
    config_path = root / "config.json"
    config_path.write_text(json.dumps(definition))

    def no_aws() -> None:
        pytest.fail("Local ingestion must not initialize an S3 client")

    monkeypatch.setattr(pipeline, "get_s3_client", no_aws)
    monkeypatch.setattr(sys, "argv", ["event_ingestion", "--config", str(config_path), "--once"])
    pipeline.start()
    pipeline.start()
    table = DeltaTable(str(root / "output"))
    assert table.to_pyarrow_table().num_rows == 1
    assert table.to_pyarrow_table()["data"].to_pylist()[0]["trips"][0]["stops"][1]["delay"] is None
    assert all("lamp_event_date=2026-11-20/" in uri for uri in table.file_uris())
    expected_key = filename.name if single_file else f"sequence=1/{filename.name}"
    assert json.loads((root / "checkpoints" / "test.json").read_text())["last_key"] == expected_key
    assert filename.read_bytes() == original


def test_local_retry_after_checkpoint_failure(setup: Setup, monkeypatch: pytest.MonkeyPatch) -> None:
    """Real local Delta commits can safely replay after an atomic checkpoint replacement fails."""
    root = Path(setup.config.schema_dir).parent
    directory = root / "input" / "sequence=1"
    directory.mkdir(parents=True)
    filename = directory / "a.ndjson"
    filename.write_text(json.dumps(setup.event))
    config = local_config(setup, root / "input")

    def fail_replace(*_: Any) -> None:
        raise OSError("Checkpoint disk error")

    with monkeypatch.context() as patch:
        patch.setattr(local.os, "replace", fail_replace)
        with pytest.raises(OSError, match="Checkpoint disk error"):
            pipeline.Ingestion(config).run_once()
    checkpoint = root / "checkpoints" / "test.json"
    assert not checkpoint.exists()
    assert not list(checkpoint.parent.iterdir())
    pipeline.Ingestion(config).run_once()
    assert DeltaTable(config.tables["test.event"].destination).to_pyarrow_table().num_rows == 1
    assert checkpoint.exists()
    filename.write_text(json.dumps({**setup.event, "id": "changed"}))
    with pytest.raises(ValueError, match="object changed"):
        pipeline.Ingestion(config).run_once()


def test_local_input_errors_do_not_checkpoint(setup: Setup) -> None:
    """Missing paths and malformed files must fail, not report successful empty ingestion."""
    root = Path(setup.config.schema_dir).parent
    config = local_config(setup, root / "input")
    with pytest.raises(FileNotFoundError, match="Local input path"):
        pipeline.Ingestion(config).run_once()
    directory = root / "input" / "sequence=1"
    directory.mkdir(parents=True)
    filename = directory / "a.ndjson"
    filename.write_text(json.dumps(setup.event) + "\nnot-json")
    with pytest.raises(ValueError, match="Invalid NDJSON"):
        pipeline.Ingestion(config).run_once()
    assert not (root / "checkpoints" / "test.json").exists()
    assert not Path(config.tables["test.event"].destination).exists()
    version = local.digest(filename.read_bytes())
    filename.write_text(json.dumps(setup.event))
    with pytest.raises(ValueError, match="changed since discovery"):
        list(pipeline.read_events(None, None, str(filename), version))


def test_local_checkpoint_stale_and_corrupt_state(setup: Setup) -> None:
    """Local state checks reject stale updates and malformed persisted checkpoints."""
    root = Path(setup.config.schema_dir).parent
    config = local_config(setup, root / "input")
    service = pipeline.Ingestion(config)
    source = config.sources[0]
    state, etag = service.read_checkpoint(source)
    service.save_checkpoint(source, state, etag)
    with pytest.raises(ValueError, match="checkpoint changed"):
        service.save_checkpoint(source, state, etag)
    Path(service.checkpoint_key(source)).write_text("invalid json", encoding="utf-8")
    with pytest.raises(ValueError):
        service.read_checkpoint(source)

"""Exercise real Delta commits with mocked S3 delivery and archive failures."""

from copy import deepcopy
from dataclasses import replace
import gzip
import json
from pathlib import Path
from typing import Any

from botocore.exceptions import ClientError
from deltalake import DeltaTable
import pytest

from lamp_py.event_ingestion.pipeline import Ingestion
from lamp_py.event_ingestion import pipeline, profiling
from lamp_py.event_ingestion.projection import Projection
from .conftest import Setup


def delta_path(root: Path, destination: str) -> Path:
    """Translate a configured S3 URI to test-local Delta storage."""
    return root / destination.removeprefix("s3://")


@pytest.fixture(autouse=True)
def local_delta(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Redirect Delta I/O without adding a local mode to the service."""
    writer = pipeline.write_deltalake

    def write_local(destination: str | DeltaTable, *args: Any, **kwargs: Any) -> None:
        writer(delta_path(tmp_path, destination) if isinstance(destination, str) else destination, *args, **kwargs)

    monkeypatch.setattr(pipeline, "DeltaTable", lambda destination: DeltaTable(delta_path(tmp_path, destination)))
    monkeypatch.setattr(pipeline, "write_deltalake", write_local)


@pytest.fixture(name="primary_path")
def primary_delta_path(setup: Setup, tmp_path: Path) -> Path:
    """Return the on-disk Delta destination for the primary event type."""
    return delta_path(tmp_path, setup.config.tables["test.event"].destination)


def target(path: Path) -> DeltaTable:
    """Open the output created by the ingestion service."""
    return DeltaTable(path)


def test_unordered_arrivals_are_archived(setup: Setup, primary_path: Path) -> None:
    """Append repeat deliveries across files and accept later arrivals with earlier keys."""
    setup.add("events/z/b.ndjson", setup.event)
    setup.add("events/y/a.ndjson", setup.event)
    setup.s3.data["incoming", "events/"] = b""
    originals = {key: setup.s3.data["incoming", key] for key in ("events/z/b.ndjson", "events/y/a.ndjson")}
    service = Ingestion(setup.config, setup.s3)
    service.run_once()
    for key, body in originals.items():
        assert setup.s3.data["archive", key] == body
        assert ("incoming", key) not in setup.s3.data
    assert target(primary_path).to_pyarrow_table()["id"].to_pylist() == ["event-1", "event-1"]
    setup.add("events/a/b.json", {**setup.event, "id": "event-2"})
    setup.s3.reads.clear()
    service.run_once()
    service.run_once()
    assert setup.s3.reads == ["events/a/b.json"]
    assert target(primary_path).to_pyarrow_table().num_rows == 3
    assert all("lamp_event_date=2026-11-20/lamp_event_hour=04/" in uri for uri in target(primary_path).file_uris())


@pytest.mark.parametrize("operation", ["copy", "delete"])
def test_archive_failure_retry_appends_again(setup: Setup, primary_path: Path, operation: str) -> None:
    """If archiving failed after a commit, retry appends again before archiving."""
    key = "events/sequence=1/a.ndjson"
    setup.add(key, setup.event)
    original = setup.s3.data["incoming", key]
    setup.s3.fail = operation
    with pytest.raises(RuntimeError, match=f"{operation.capitalize()} unavailable"):
        Ingestion(setup.config, setup.s3).run_once()
    assert target(primary_path).to_pyarrow_table().num_rows == 1
    assert setup.s3.data["incoming", key] == original
    assert (("archive", key) in setup.s3.data) == (operation == "delete")
    setup.s3.fail = None
    Ingestion(setup.config, setup.s3).run_once()
    assert target(primary_path).to_pyarrow_table()["id"].to_pylist() == ["event-1", "event-1"]
    assert setup.s3.data["archive", key] == original
    assert ("incoming", key) not in setup.s3.data


def test_gzip_arrays_and_unknown_types(setup: Setup, primary_path: Path) -> None:
    """RFC-19 batches remain supported; empty payload arrays do not remove events."""
    key = "events/sequence=1/a.ndjson.gz"
    setup.s3.data["incoming", key] = gzip.compress(json.dumps([setup.event, setup.event]).encode())
    service = Ingestion(setup.config, setup.s3)
    service.run_once()
    assert target(primary_path).to_pyarrow_table()["id"].to_pylist() == ["event-1", "event-1"]
    empty = {**setup.event, "id": "empty", "data": {"trips": []}}
    setup.add("events/sequence=2/b.ndjson", empty, {"type": "unconfigured"})
    service.run_once()
    assert ("archive", "events/sequence=2/b.ndjson") in setup.s3.data
    assert target(primary_path).to_pyarrow_table().num_rows == 3
    setup.add("events/sequence=3/c.ndjson", {"type": "unconfigured"})
    service.run_once()
    assert ("archive", "events/sequence=3/c.ndjson") in setup.s3.data
    assert target(primary_path).to_pyarrow_table().num_rows == 3


@pytest.mark.parametrize("malformed", [False, True])
def test_invalid_object_does_not_commit_or_archive(setup: Setup, primary_path: Path, malformed: bool) -> None:
    """One bad record prevents writes and archiving for the entire object."""
    invalid = deepcopy(setup.event)
    invalid["data"]["trips"][0]["stops"][0]["delay"] = "bad"
    key = "events/sequence=1/a.txt" if malformed else "events/sequence=1/a.ndjson"
    setup.add(key, setup.event, invalid)
    if malformed:
        # A syntactically bad record after valid events must also block the whole object.
        setup.s3.data["incoming", key] = json.dumps(setup.event).encode() + b"\nnot-json"
    with pytest.raises(ValueError):
        Ingestion(setup.config, setup.s3).run_once()
    assert not primary_path.exists()
    assert ("incoming", key) in setup.s3.data
    assert ("archive", key) not in setup.s3.data


def test_archive_collision_preserves_both_objects(setup: Setup) -> None:
    """A distinct object at the archive key is never overwritten or acknowledged."""
    key = "events/sequence=1/a.ndjson"
    setup.add(key, setup.event)
    setup.s3.data["archive", key] = b"unrelated archive data"
    original = setup.s3.data["incoming", key]
    with pytest.raises(ValueError, match="Archive collision"):
        Ingestion(setup.config, setup.s3).run_once()
    assert setup.s3.data["archive", key] == b"unrelated archive data"
    assert setup.s3.data["incoming", key] == original


def test_shared_type_routes_to_one_table(setup: Setup, primary_path: Path) -> None:
    """Sources share the type's destination, not their archive prefix."""
    config = replace(
        setup.config,
        sources=[
            setup.config.sources[0],
            replace(setup.config.sources[0], name="second", prefix="second/", archive="s3://archive/second/"),
        ],
    )
    setup.add("events/sequence=1/new.ndjson", setup.event)
    setup.add("second/sequence=1/new.ndjson", {**setup.event, "id": "second"})
    Ingestion(config, setup.s3).run_once()
    assert set(target(primary_path).to_pyarrow_table()["id"].to_pylist()) == {"event-1", "second"}
    assert set(setup.s3.data) == {
        ("archive", "events/sequence=1/new.ndjson"),
        ("archive", "second/sequence=1/new.ndjson"),
    }


def test_partial_multitable_write_retry_appends_to_both_tables(
    setup: Setup, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, primary_path: Path
) -> None:
    """A failure in the second table leaves the object pending; retry appends to both."""
    second = replace(
        setup.config.tables["test.event"],
        destination=setup.config.tables["test.event"].destination + "-second",
    )
    setup.config.tables["second.event"] = second
    setup.config.sources[0].types.append("second.event")
    setup.add(
        "events/sequence=1/a.ndjson",
        setup.event,
        {**setup.event, "type": "second.event"},
    )
    writer = pipeline.write_rows

    def fail_second(
        projection: Projection, rows: list[dict[str, Any]], profile: profiling.SourceProfile | None = None
    ) -> None:
        if projection.event_type == "second.event":
            raise RuntimeError("Second table unavailable")
        writer(projection, rows, profile)

    monkeypatch.setattr(pipeline, "write_rows", fail_second)
    with pytest.raises(RuntimeError, match="Second table unavailable"):
        Ingestion(setup.config, setup.s3).run_once()
    assert target(primary_path).to_pyarrow_table().num_rows == 1
    assert ("incoming", "events/sequence=1/a.ndjson") in setup.s3.data
    assert ("archive", "events/sequence=1/a.ndjson") not in setup.s3.data
    monkeypatch.setattr(pipeline, "write_rows", writer)
    Ingestion(setup.config, setup.s3).run_once()
    assert target(primary_path).to_pyarrow_table().num_rows == 2
    assert DeltaTable(delta_path(tmp_path, second.destination)).to_pyarrow_table().num_rows == 1
    assert set(setup.s3.data) == {("archive", "events/sequence=1/a.ndjson")}


def test_schema_change_cannot_silently_evolve_delta(setup: Setup) -> None:
    """Archive-based ingestion still enforces the existing Delta schema contract."""
    setup.add("events/sequence=1/a.ndjson", setup.event)
    Ingestion(setup.config, setup.s3).run_once()
    key = "events/b.ndjson"
    setup.add(key, {**setup.event, "id": "new"})
    setup.config.tables["test.event"] = replace(setup.config.tables["test.event"], partition="day")
    with pytest.raises(ValueError, match="Delta schema differs"):
        Ingestion(setup.config, setup.s3).run_once()
    assert ("incoming", key) in setup.s3.data
    assert ("archive", key) not in setup.s3.data


def test_s3_read_precondition_blocks_replaced_object(setup: Setup) -> None:
    """Object replacement between listing and reading fails instead of ingesting a different revision."""
    key = "events/sequence=1/a.ndjson"
    setup.add(key, setup.event)
    old_etag = setup.s3.etag(setup.s3.data["incoming", key])
    setup.add(key, {**setup.event, "id": "replacement"})
    with pytest.raises(ClientError, match="PreconditionFailed"):
        list(pipeline.read_events(setup.s3, "incoming", key, old_etag))


def test_replacement_after_copy_is_not_deleted(setup: Setup, monkeypatch: pytest.MonkeyPatch) -> None:
    """An object replaced between copy and delete remains in the incoming prefix."""
    key = "events/a.ndjson"
    setup.add(key, setup.event)
    original = setup.s3.data["incoming", key]
    copy = setup.s3.copy_object

    def copy_and_replace(**kwargs: Any) -> None:
        copy(**kwargs)
        setup.add(key, {**setup.event, "id": "replacement"})

    monkeypatch.setattr(setup.s3, "copy_object", copy_and_replace)
    with pytest.raises(ClientError, match="PreconditionFailed"):
        Ingestion(setup.config, setup.s3).run_once()
    assert setup.s3.data["archive", key] == original
    assert json.loads(setup.s3.data["incoming", key])["id"] == "replacement"


def test_new_fields_block_writes_and_archive(setup: Setup, primary_path: Path) -> None:
    """Even a schema-valid extra field must block the object before any Delta write."""
    changed = deepcopy(setup.event)
    changed["data"]["trips"][0]["unexpected"] = 3
    setup.add("events/sequence=1/a.ndjson", setup.event, changed)
    with pytest.raises(ValueError, match="Undeclared fields"):
        Ingestion(setup.config, setup.s3).run_once()
    assert not primary_path.exists()
    assert set(setup.s3.data) == {("incoming", "events/sequence=1/a.ndjson")}


def test_profile_summarizes_source_work(setup: Setup, caplog: pytest.LogCaptureFixture) -> None:
    """Report separate create/append timings and reset counters for the next poll."""
    setup.add("events/a.ndjson", setup.event, {"type": "unconfigured"})
    setup.add("events/b.ndjson", {**setup.event, "id": "second"})
    input_bytes = sum(len(data) for data in setup.s3.data.values())
    service = Ingestion(setup.config, setup.s3)
    service.run_once(profile=True)
    service.run_once(profile=True)
    service.run_once()

    reports = [
        json.loads(message.removeprefix("event_ingestion_profile "))
        for message in caplog.messages
        if message.startswith("event_ingestion_profile ")
    ]
    report, empty = reports
    assert report["source"] == "test"
    assert report["status"] == "complete"
    assert report["objects_attempted"] == report["objects_archived"] == 2
    assert report["input_bytes"] == input_bytes
    assert report["events_read"] == 3
    assert report["events_routed"] == 2
    assert {stage: timing["calls"] for stage, timing in report["stages"].items()} == {
        "s3_list": 3,
        "read_decode_validate": 2,
        "arrow_conversion": 2,
        "delta_open": 2,
        "delta_create": 1,
        "delta_append": 1,
        "s3_archive_copy": 2,
        "s3_input_delete": 2,
    }
    assert report["elapsed_ms"] >= sum(timing["total_ms"] for timing in report["stages"].values())
    assert 0 < report["stages"]["delta_open"]["max_ms"] <= report["stages"]["delta_open"]["total_ms"]
    assert empty["objects_attempted"] == empty["objects_archived"] == 0
    assert set(empty["stages"]) == {"s3_list"}


def test_profile_logs_partial_work_without_masking_error(setup: Setup, caplog: pytest.LogCaptureFixture) -> None:
    """An archive failure still emits the timings collected so far."""
    setup.add("events/a.ndjson", setup.event)
    setup.s3.fail = "copy"
    with pytest.raises(RuntimeError, match="Copy unavailable"):
        Ingestion(setup.config, setup.s3).run_once(profile=True)
    (report,) = [
        json.loads(message.removeprefix("event_ingestion_profile "))
        for message in caplog.messages
        if message.startswith("event_ingestion_profile ")
    ]
    assert report["status"] == "incomplete"
    assert report["objects_attempted"] == 1
    assert report["objects_archived"] == 0
    assert report["stages"]["s3_archive_copy"]["calls"] == 1
    assert "s3_input_delete" not in report["stages"]

"""Exercise actual local Delta commits with mocked S3 delivery and checkpoint failures."""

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
from lamp_py.event_ingestion import pipeline
from lamp_py.event_ingestion.projection import Projection
from .conftest import Setup


def target(setup: Setup) -> DeltaTable:
    """Open the output created by the ingestion service."""
    return DeltaTable(setup.config.tables["test.event"].destination)


def test_numeric_cursor_order_and_boundary_arrivals(setup: Setup) -> None:
    """Equal cursors remain open across polls; numeric keys do not sort lexicographically."""
    setup.add("events/sequence=10/b.ndjson", setup.event)
    setup.add("events/sequence=2/a.ndjson", setup.event)
    service = Ingestion(setup.config, setup.s3)
    service.run_once()
    assert [key for key in setup.s3.reads if key.startswith("events/sequence")] == [
        "events/sequence=2/a.ndjson",
        "events/sequence=10/b.ndjson",
    ]
    assert target(setup).to_pyarrow_table().num_rows == 3
    event = {**setup.event, "id": "event-2"}
    setup.add("events/sequence=10/a.ndjson", event)
    service.run_once()
    assert target(setup).to_pyarrow_table().num_rows == 6
    state = json.loads(setup.s3.data["state", "events/test.json"])
    assert state["cursor"] == "10"
    assert len(state["objects"]) == 2
    assert all("lamp_event_date=2026-11-20/lamp_event_hour=04/" in uri for uri in target(setup).file_uris())


def test_crash_after_delta_commit_is_retry_safe(setup: Setup) -> None:
    """A new process retries a committed object without duplicating expanded rows."""
    setup.add("events/sequence=1/a.ndjson", setup.event)
    setup.s3.checkpoint_failure = True
    with pytest.raises(RuntimeError, match="Checkpoint unavailable"):
        Ingestion(setup.config, setup.s3).run_once()
    assert target(setup).to_pyarrow_table().num_rows == 3
    assert ("state", "events/test.json") not in setup.s3.data
    setup.s3.checkpoint_failure = False
    Ingestion(setup.config, setup.s3).run_once()
    assert target(setup).to_pyarrow_table().num_rows == 3
    assert ("state", "events/test.json") in setup.s3.data


def test_gzip_arrays_zero_rows_and_unknown_types(setup: Setup) -> None:
    """All RFC-19 delivery shapes work; ignored/empty events still advance progress."""
    key = "events/sequence=1/a.ndjson.gz"
    setup.s3.data["incoming", key] = gzip.compress(json.dumps([setup.event, setup.event]).encode())
    service = Ingestion(setup.config, setup.s3)
    service.run_once()
    assert target(setup).to_pyarrow_table().num_rows == 3
    empty = {**setup.event, "id": "empty", "data": {"trips": []}}
    setup.add("events/sequence=2/b.ndjson", empty, {"type": "unconfigured"})
    service.run_once()
    assert json.loads(setup.s3.data["state", "events/test.json"])["cursor"] == "2"
    assert target(setup).to_pyarrow_table().num_rows == 3


@pytest.mark.parametrize("malformed", [False, True])
def test_invalid_object_does_not_commit_or_checkpoint(setup: Setup, malformed: bool) -> None:
    """One bad record prevents writes from the entire object and blocks later input."""
    invalid = deepcopy(setup.event)
    invalid["data"]["trips"][0]["stops"][0]["delay"] = "bad"
    key = "events/sequence=1/a.ndjson"
    setup.add(key, setup.event, invalid)
    if malformed:
        setup.s3.data["incoming", key] += b"\nnot-json"
        # A syntactically bad record after valid events must also block the whole object.
        setup.s3.data["incoming", key] = json.dumps(setup.event).encode() + b"\nnot-json"
    setup.add("events/sequence=2/b.ndjson", setup.event)
    with pytest.raises(ValueError):
        Ingestion(setup.config, setup.s3).run_once()
    assert not Path(setup.config.tables["test.event"].destination).exists()
    assert ("state", "events/test.json") not in setup.s3.data


def test_config_drift_and_changed_input_stop_ingestion(setup: Setup) -> None:
    """Neither schema drift nor replacement of a processed boundary object is silently accepted."""
    key = "events/sequence=1/a.ndjson"
    setup.add(key, setup.event)
    service = Ingestion(setup.config, setup.s3)
    service.run_once()
    setup.add(key, {**setup.event, "id": "replacement"})
    with pytest.raises(ValueError, match="object changed"):
        service.run_once()
    setup.config.tables["test.event"] = replace(setup.config.tables["test.event"], partition="day")
    with pytest.raises(ValueError, match="explicit replay/reset"):
        Ingestion(setup.config, setup.s3).run_once()


def test_checkpoint_compare_and_swap(setup: Setup) -> None:
    """A stale process must not overwrite another worker's progress."""
    service = Ingestion(setup.config, setup.s3)
    source = setup.config.sources[0]
    state, etag = service.read_checkpoint(source)
    service.save_checkpoint(source, state, etag)
    with pytest.raises(ClientError, match="PreconditionFailed"):
        service.save_checkpoint(source, state, etag)


def test_shared_type_routes_to_one_table_and_replay(setup: Setup) -> None:
    """Sources share the type's destination; an inclusive fresh cursor supports explicit rebuilds."""
    config = replace(
        setup.config,
        sources=[
            replace(setup.config.sources[0], start_at="2"),
            replace(setup.config.sources[0], name="second", prefix="second/"),
        ],
    )
    setup.add("events/sequence=1/old.ndjson", {**setup.event, "id": "old"})
    setup.add("events/sequence=2/new.ndjson", setup.event)
    setup.add("second/sequence=1/new.ndjson", {**setup.event, "id": "second"})
    Ingestion(config, setup.s3).run_once()
    assert set(target(setup).to_pyarrow_table()["event_id"].to_pylist()) == {"event-1", "second"}


def test_partial_multitable_write_retries_without_duplicates(setup: Setup, monkeypatch: pytest.MonkeyPatch) -> None:
    """A failure in the second table cannot acknowledge the object or duplicate its first table."""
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

    def fail_second(projection: Projection, rows: list[dict[str, Any]]) -> None:
        if projection.event_type == "second.event":
            raise RuntimeError("Second table unavailable")
        writer(projection, rows)

    monkeypatch.setattr(pipeline, "write_rows", fail_second)
    with pytest.raises(RuntimeError, match="Second table unavailable"):
        Ingestion(setup.config, setup.s3).run_once()
    assert target(setup).to_pyarrow_table().num_rows == 3
    assert ("state", "events/test.json") not in setup.s3.data
    monkeypatch.setattr(pipeline, "write_rows", writer)
    Ingestion(setup.config, setup.s3).run_once()
    assert target(setup).to_pyarrow_table().num_rows == 3
    assert DeltaTable(second.destination).to_pyarrow_table().num_rows == 3


def test_schema_change_cannot_silently_evolve_delta(setup: Setup) -> None:
    """Resetting a checkpoint does not bypass the existing Delta table's schema contract."""
    setup.add("events/sequence=1/a.ndjson", setup.event)
    Ingestion(setup.config, setup.s3).run_once()
    del setup.s3.data["state", "events/test.json"]
    setup.config.tables["test.event"] = replace(setup.config.tables["test.event"], partition="day")
    with pytest.raises(ValueError, match="Delta schema differs"):
        Ingestion(setup.config, setup.s3).run_once()
    assert ("state", "events/test.json") not in setup.s3.data


def test_s3_read_precondition_blocks_replaced_object(setup: Setup) -> None:
    """Object replacement between listing and reading fails instead of ingesting a different revision."""
    key = "events/sequence=1/a.ndjson"
    setup.add(key, setup.event)
    old_etag = setup.s3.etag(setup.s3.data["incoming", key])
    setup.add(key, {**setup.event, "id": "replacement"})
    with pytest.raises(ClientError, match="PreconditionFailed"):
        list(pipeline.read_events(setup.s3, "incoming", key, old_etag))


def test_paginated_listing_race_does_not_skip_lower_cursor(setup: Setup, monkeypatch: pytest.MonkeyPatch) -> None:
    """The second pass recovers earlier keys missed during pagination and defers later cursors."""
    setup.add("events/sequence=2/a.ndjson", {**setup.event, "id": "early"})
    setup.add("events/sequence=10/b.ndjson", setup.event)
    setup.add("events/sequence=11/c.ndjson", {**setup.event, "id": "later"})
    service = Ingestion(setup.config, setup.s3)
    all_objects = service.objects(setup.config.sources[0])
    # An early page was read before cursor 2 arrived; a later page observed 10.
    # By the second pass, 2 is closed by 10, while the newly visible 11 must wait.
    listings = iter([[all_objects[1]], all_objects])
    monkeypatch.setattr(service, "objects", lambda _: next(listings))
    service.run_once()
    assert set(target(setup).to_pyarrow_table()["event_id"].to_pylist()) == {"early", "event-1"}
    assert json.loads(setup.s3.data["state", "events/test.json"])["cursor"] == "10"

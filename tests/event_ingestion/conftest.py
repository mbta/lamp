"""Small referenced schemas and a conditional-write S3 fake for ingestion tests."""

from dataclasses import dataclass
import hashlib
from io import BytesIO
import json
from pathlib import Path
from typing import Any, Iterator

from botocore.exceptions import ClientError
import pytest

from lamp_py.event_ingestion.config import Column, Config, Expansion, SourceConfig, TableConfig


class Body(BytesIO):
    """StreamingBody-compatible in-memory response."""

    def iter_lines(self) -> Iterator[bytes]:
        """Iterate NDJSON lines."""
        yield from self


class MemoryS3:
    """Model ETags, conditional reads/writes and paginated listings."""

    def __init__(self) -> None:
        self.data: dict[tuple[str, str], bytes] = {}
        self.checkpoint_failure = False
        self.reads: list[str] = []

    @staticmethod
    def etag(data: bytes) -> str:
        """Generate deterministic object identities."""
        return f'"{hashlib.sha256(data).hexdigest()}"'

    def get_object(self, Bucket: str, Key: str, **kwargs: Any) -> dict[str, Any]:  # pylint: disable=invalid-name
        """Return an immutable body or the relevant S3 error."""
        if (Bucket, Key) not in self.data:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        data = self.data[Bucket, Key]
        if "IfMatch" in kwargs and kwargs["IfMatch"] != self.etag(data):
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "GetObject")
        self.reads.append(Key)
        return {"Body": Body(data), "ETag": self.etag(data)}

    def put_object(self, **kwargs: Any) -> dict[str, str]:
        """Use compare-and-swap to persist checkpoints."""
        if self.checkpoint_failure:
            raise RuntimeError("Checkpoint unavailable")
        location = kwargs["Bucket"], kwargs["Key"]
        body = kwargs["Body"]
        current = self.data.get(location)
        if kwargs.get("IfNoneMatch") == "*" and current is not None:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        if "IfMatch" in kwargs and (current is None or kwargs["IfMatch"] != self.etag(current)):
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        self.data[location] = body
        return {"ETag": self.etag(body)}

    def get_paginator(self, _: str) -> "MemoryS3":
        """Use this fake as its own paginator."""
        return self

    def paginate(self, Bucket: str, Prefix: str) -> Iterator[dict[str, Any]]:  # pylint: disable=invalid-name
        """One entry per page, in deliberately non-sorted order."""
        for (bucket, key), value in reversed(list(self.data.items())):
            if bucket == Bucket and key.startswith(Prefix):
                yield {"Contents": [{"Key": key, "ETag": self.etag(value)}]}


@dataclass
class Setup:
    """Local destinations with an S3-only input boundary."""

    config: Config
    s3: MemoryS3
    event: dict[str, Any]

    def add(self, key: str, *events: dict[str, Any]) -> None:
        """Add an NDJSON input object."""
        self.s3.data["incoming", key] = b"\n".join(json.dumps(event).encode() for event in events)


@pytest.fixture
def setup(tmp_path: Path) -> Setup:
    """A nested event with a nullable optional value and an external schema reference."""
    schema_dir = tmp_path / "schemas"
    schema_dir.mkdir()
    common = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://example.test/common.json",
        "$defs": {
            "stop": {
                "type": "object",
                "properties": {
                    "id": {"type": "string"},
                    "delay": {"type": ["integer", "null"]},
                },
                "required": ["id"],
            }
        },
    }
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://example.test/event.json",
        "type": "object",
        "properties": {
            "id": {"type": "string"},
            "type": {"type": "string"},
            "time": {"type": "string", "format": "date-time"},
            "data": {
                "type": "object",
                "properties": {
                    "trips": {
                        "type": "array",
                        "items": {
                            "allOf": [
                                {"type": "object", "properties": {"id": {"type": "string"}}},
                                {
                                    "properties": {
                                        "stops": {
                                            "type": "array",
                                            "items": {"$ref": "common.json#/$defs/stop"},
                                        }
                                    }
                                },
                            ]
                        },
                    }
                },
                "required": ["trips"],
            },
        },
        "required": ["id", "time", "data"],
    }
    (schema_dir / "common.json").write_text(json.dumps(common))
    (schema_dir / "event.json").write_text(json.dumps(schema))
    table = TableConfig(
        schema="event.json",
        destination=str(tmp_path / "delta"),
        columns={
            "event_id": Column("/id"),
            "event_time": Column("/time"),
            "trip_id": Column("/id", context="trip"),
            "stop_id": Column("/id", context="stop"),
            "delay": Column("/delay", context="stop"),
        },
        expand=[Expansion("/data/trips", "trip"), Expansion("/stops", "stop", context="trip")],
        partition="hour",
    )
    source = SourceConfig(
        name="test",
        bucket="incoming",
        prefix="events/",
        key_pattern=r"sequence=(?P<cursor>\d+)/[^/]+\.ndjson(?:\.gz)?",
        cursor_type="integer",
        types=["test.event"],
    )
    config = Config(
        schema_dir=schema_dir,
        checkpoint_bucket="state",
        checkpoint_prefix="events",
        sources=[source],
        tables={"test.event": table},
    )
    event = {
        "specversion": "1.0",
        "id": "event-1",
        "source": "producer",
        "type": "test.event",
        "time": "2026-11-19T23:30:00-05:00",
        "data": {
            "trips": [
                {"id": "trip-1", "stops": [{"id": "a", "delay": 12}, {"id": "b"}]},
                {"id": "trip-2", "stops": [{"id": "c", "delay": None}]},
            ]
        },
    }
    return Setup(config, MemoryS3(), event)

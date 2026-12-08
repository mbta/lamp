"""Small referenced schemas and a conditional-write S3 fake for ingestion tests."""

from dataclasses import dataclass
import hashlib
from io import BytesIO
import json
from pathlib import Path
from typing import Any, Iterator

from botocore.exceptions import ClientError
import pytest

from lamp_py.event_ingestion.config import Config, SourceConfig, TableConfig


class Body(BytesIO):
    """StreamingBody-compatible in-memory response."""

    def iter_lines(self) -> Iterator[bytes]:
        """Iterate NDJSON lines."""
        yield from self


class MemoryS3:
    """Model ETags, conditional reads/writes and paginated listings."""

    def __init__(self) -> None:
        self.data: dict[tuple[str, str], bytes] = {}
        self.fail: str | None = None
        self.reads: list[str] = []
        self.metadata: dict[tuple[str, str], dict[str, str]] = {}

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

    def copy_object(self, **kwargs: Any) -> None:
        """Check the input revision and create the archive without overwriting."""
        if self.fail == "copy":
            raise RuntimeError("Copy unavailable")
        location = kwargs["Bucket"], kwargs["Key"]
        original = kwargs["CopySource"]
        data = self.data[original["Bucket"], original["Key"]]
        if kwargs["CopySourceIfMatch"] != self.etag(data) or (
            kwargs.get("IfNoneMatch") == "*" and location in self.data
        ):
            raise ClientError(
                {"Error": {"Code": "PreconditionFailed"}, "ResponseMetadata": {"HTTPStatusCode": 412}}, "CopyObject"
            )
        self.data[location] = data
        self.metadata[location] = kwargs["Metadata"]

    def head_object(self, Bucket: str, Key: str) -> dict[str, Any]:  # pylint: disable=invalid-name
        """Read metadata for an archive object."""
        if (Bucket, Key) not in self.data:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {"Metadata": self.metadata.get((Bucket, Key), {})}

    def delete_object(self, Bucket: str, Key: str, IfMatch: str) -> None:  # pylint: disable=invalid-name
        """Delete only the same revision that was read and copied."""
        if self.fail == "delete":
            raise RuntimeError("Delete unavailable")
        if IfMatch != self.etag(self.data[Bucket, Key]):
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "DeleteObject")
        del self.data[Bucket, Key]

    def get_paginator(self, _: str) -> "MemoryS3":
        """Use this fake as its own paginator."""
        return self

    def paginate(self, Bucket: str, Prefix: str) -> Iterator[dict[str, Any]]:  # pylint: disable=invalid-name
        """One entry per page, in deliberately non-sorted order."""
        for (bucket, key), value in reversed(list(self.data.items())):
            if bucket == Bucket and key.startswith(Prefix):
                yield {"Contents": [{"Key": key, "ETag": self.etag(value), "Size": len(value)}]}


@dataclass
class Setup:
    """Declarative S3 configuration and in-memory input/archive buckets."""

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
            "source": {"type": "string"},
            "specversion": {"const": "1.0"},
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
        destination="s3://output/delta",
        partition="hour",
    )
    source = SourceConfig(
        name="test",
        bucket="incoming",
        prefix="events/",
        archive="s3://archive/events/",
        error="s3://errors/events/",
        types=["test.event"],
    )
    config = Config(
        schema_dir=schema_dir,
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

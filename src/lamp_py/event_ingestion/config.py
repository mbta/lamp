"""Declarative source, projection, and destination configuration."""

from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
import re
from typing import Literal


def s3_location(uri: str) -> tuple[str, str]:
    """Split an S3 URI that names a dedicated prefix, not an entire bucket."""
    bucket, _, prefix = uri.removeprefix("s3://").partition("/")
    if not uri.startswith("s3://") or not bucket or not prefix.strip("/"):
        raise ValueError(f"Expected an S3 bucket and prefix: {uri}")
    return bucket, prefix.rstrip("/") + "/"


def timestamp(value: str) -> datetime:
    """Parse an explicitly zoned timestamp and normalize to UTC."""
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError("Timestamps must include a timezone")
    return result.astimezone(timezone.utc)


def pointer_parts(path: str) -> list[str]:
    """Decode an RFC 6901 JSON Pointer (not JSONPath)."""
    if path == "":
        return []
    if not path.startswith("/") or re.search(r"~(?![01])", path):
        raise ValueError(f"Invalid JSON Pointer: {path}")
    return [part.replace("~1", "/").replace("~0", "~") for part in path[1:].split("/")]


@dataclass(frozen=True)
class TableConfig:
    """One destination per complete CloudEvent type, across all sources."""

    schema: str
    destination: str
    event_time: str = "/time"
    partition: Literal["day", "hour"] = "day"

    def __post_init__(self) -> None:
        if not self.schema:
            raise ValueError("A table needs a schema file")
        s3_location(self.destination)
        if self.partition not in ("day", "hour"):
            raise ValueError("A table needs day/hour partitioning")
        pointer_parts(self.event_time)


@dataclass(frozen=True)
class SourceConfig:
    """An incoming S3 prefix with separate archive and error destinations."""

    name: str
    types: list[str]
    bucket: str
    prefix: str
    archive: str
    error: str

    def __post_init__(self) -> None:
        if not self.bucket or "/" in self.bucket or not self.prefix.strip("/") or not self.prefix.endswith("/"):
            raise ValueError("An input needs an S3 bucket and a dedicated prefix ending in '/'")
        s3_location(self.archive)
        s3_location(self.error)
        if not re.fullmatch(r"[A-Za-z0-9_-]+", self.name):
            raise ValueError("Source names must be nonempty letters, digits, underscores or hyphens")
        if not self.types:
            raise ValueError("A source needs event types")


@dataclass(frozen=True)
class Config:
    """Service configuration with a pinned schema bundle in S3 or on disk."""

    schema_dir: Path | str
    sources: list[SourceConfig]
    tables: dict[str, TableConfig]
    poll_seconds: int = 60

    def __post_init__(self) -> None:
        if self.poll_seconds <= 0 or not self.sources or not self.tables:
            raise ValueError("Configure sources, tables and a positive poll interval")
        if len({source.name for source in self.sources}) != len(self.sources):
            raise ValueError("Source names must be unique")
        locations = [s3_location(table.destination) for table in self.tables.values()]
        for source in self.sources:
            if set(source.types) - self.tables.keys():
                raise ValueError(f"Source {source.name} references an unconfigured event type")
            locations.extend([(source.bucket, source.prefix), s3_location(source.archive), s3_location(source.error)])
        if str(self.schema_dir).startswith("s3://"):
            locations.append(s3_location(str(self.schema_dir)))
        # Reject nested prefixes too: an archive or table must never become input.
        ordered = sorted(locations)
        for (bucket, prefix), (next_bucket, next_prefix) in zip(ordered, ordered[1:]):
            if bucket == next_bucket and next_prefix.startswith(prefix):
                raise ValueError(f"Overlapping ingestion prefixes: s3://{bucket}/{prefix} and {next_prefix}")


def load_config(path: Path) -> Config:
    """Load JSON configuration, rejecting unknown configuration keys."""
    raw = json.loads(path.read_text())
    tables = {}
    for event_type, definition in raw.pop("tables").items():
        tables[event_type] = TableConfig(**definition)
    sources = [SourceConfig(**source) for source in raw.pop("sources")]
    schema_source = raw.pop("schema_dir")
    schema_dir = schema_source if schema_source.startswith("s3://") else (path.parent / schema_source).resolve()
    return Config(schema_dir=schema_dir, tables=tables, sources=sources, **raw)

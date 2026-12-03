"""Declarative source, projection, and destination configuration."""

from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
import re
from typing import Literal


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
        if not self.schema or not self.destination:
            raise ValueError("A table needs a schema file and a nonempty destination")
        if self.partition not in ("day", "hour"):
            raise ValueError("A table needs day/hour partitioning")
        pointer_parts(self.event_time)


@dataclass(frozen=True)
class SourceConfig:
    """Immutable S3 objects or local files ordered by their source-relative paths."""

    name: str
    types: list[str]
    bucket: str | None = None
    prefix: str = ""
    path: str | None = None
    start_at: str | None = None

    def __post_init__(self) -> None:
        if (bool(self.bucket) == bool(self.path)) or (self.path and self.prefix):
            raise ValueError(
                f"Specify either bucket/prefix or a local path ({self.bucket}, {self.path}, {self.prefix})"
            )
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
    checkpoint_bucket: str | None = None
    checkpoint_prefix: str = ""
    checkpoint_dir: str | None = None
    poll_seconds: int = 60

    def __post_init__(self) -> None:
        if bool(self.checkpoint_bucket) == bool(self.checkpoint_dir) or (
            self.checkpoint_dir and self.checkpoint_prefix
        ):
            raise ValueError("Specify either checkpoint_bucket/prefix or checkpoint_dir")
        if self.poll_seconds <= 0 or not self.sources or not self.tables:
            raise ValueError("Configure sources, tables and a positive poll interval")
        if len({source.name for source in self.sources}) != len(self.sources):
            raise ValueError("Source names must be unique")
        destinations = [table.destination.rstrip("/") for table in self.tables.values()]
        if len(set(destinations)) != len(destinations):
            raise ValueError("Different event types must have different Delta destinations")
        for source in self.sources:
            if set(source.types) - self.tables.keys():
                raise ValueError(f"Source {source.name} references an unconfigured event type")


def load_config(path: Path) -> Config:
    """Load JSON configuration, rejecting unknown configuration keys."""
    raw = json.loads(path.read_text())
    tables = {}
    for event_type, definition in raw.pop("tables").items():
        if not definition["destination"].startswith("s3://"):
            definition["destination"] = str((path.parent / definition["destination"]).resolve())
        tables[event_type] = TableConfig(**definition)
    sources = []
    for source in raw.pop("sources"):
        if source.get("path"):
            source["path"] = str((path.parent / source["path"]).resolve())
        sources.append(SourceConfig(**source))
    if raw.get("checkpoint_dir"):
        raw["checkpoint_dir"] = str((path.parent / raw["checkpoint_dir"]).resolve())
    schema_source = raw.pop("schema_dir")
    schema_dir = schema_source if schema_source.startswith("s3://") else (path.parent / schema_source).resolve()
    return Config(schema_dir=schema_dir, tables=tables, sources=sources, **raw)

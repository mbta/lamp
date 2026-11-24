"""Declarative source, projection, and destination configuration."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
from pathlib import Path
import re
from typing import Any, Literal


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
class Column:
    """An output column selected from an event or expansion context."""

    path: str
    context: str = "event"
    output_type: Any = None


@dataclass(frozen=True)
class Expansion:
    """Expand a list into rows, optionally preserving empty parents."""

    path: str
    alias: str
    context: str = "event"
    preserve_parent: bool = False


@dataclass(frozen=True)
class TableConfig:
    """One destination per complete CloudEvent type, across all sources."""

    schema: str
    destination: str
    columns: dict[str, Column]
    expand: list[Expansion] = field(default_factory=list)
    event_time: str = "/time"
    partition: Literal["day", "hour"] = "day"

    def __post_init__(self) -> None:
        if not self.schema or not self.destination:
            raise ValueError("A table needs a schema file and a nonempty destination")
        if not self.columns or self.partition not in ("day", "hour"):
            raise ValueError("A table needs columns and day/hour partitioning")
        for name, column in self.columns.items():
            if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", name) or name.lower().startswith("lamp_"):
                raise ValueError(f"Invalid or reserved output column: {name}")
            pointer_parts(column.path)
        if len({name.lower() for name in self.columns}) != len(self.columns):
            raise ValueError("Output columns must be unique ignoring case")
        contexts = {"event"}
        parent = "event"
        for expansion in self.expand:
            if expansion.context != parent or expansion.alias in contexts:
                raise ValueError("Expansions must form one nested chain with unique aliases")
            if not isinstance(expansion.preserve_parent, bool):
                raise ValueError("preserve_parent must be a boolean")
            pointer_parts(expansion.path)
            contexts.add(expansion.alias)
            parent = expansion.alias
        if any(column.context not in contexts for column in self.columns.values()):
            raise ValueError("Column references an undefined expansion context")
        pointer_parts(self.event_time)


@dataclass(frozen=True)
class SourceConfig:
    """An immutable S3 source ordered by a cursor captured from its keys."""

    name: str
    bucket: str
    prefix: str
    key_pattern: str
    types: list[str]
    cursor_type: Literal["integer", "timestamp", "string"] = "string"
    start_at: str | None = None

    def __post_init__(self) -> None:
        if not re.fullmatch(r"[A-Za-z0-9_-]+", self.name):
            raise ValueError("Source names must be nonempty letters, digits, underscores or hyphens")
        if "cursor" not in re.compile(self.key_pattern).groupindex:
            raise ValueError("key_pattern must contain a named 'cursor' group")
        if not self.types or self.cursor_type not in ("integer", "timestamp", "string"):
            raise ValueError("A source needs event types and a supported cursor_type")
        if self.start_at is not None:
            self.order(self.start_at)

    def order(self, value: str) -> tuple[int, str]:
        """Compare cursors numerically, chronologically, or lexicographically."""
        if self.cursor_type == "integer":
            return int(value), ""
        if self.cursor_type == "timestamp":
            return 0, timestamp(value).isoformat()
        return 0, value


@dataclass(frozen=True)
class Config:
    """Service configuration; schema files are a locally provisioned pinned bundle."""

    schema_dir: Path
    checkpoint_bucket: str
    checkpoint_prefix: str
    sources: list[SourceConfig]
    tables: dict[str, TableConfig]
    poll_seconds: int = 60

    def __post_init__(self) -> None:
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
        columns = {
            name: Column(**{("context" if key == "from" else key): value for key, value in column.items()})
            for name, column in definition.pop("columns").items()
        }
        expansions = [
            Expansion(**{({"from": "context", "as": "alias"}.get(key, key)): value for key, value in expansion.items()})
            for expansion in definition.pop("expand", [])
        ]
        tables[event_type] = TableConfig(columns=columns, expand=expansions, **definition)
    sources = [SourceConfig(**source) for source in raw.pop("sources")]
    schema_dir = (path.parent / raw.pop("schema_dir")).resolve()
    return Config(schema_dir=schema_dir, tables=tables, sources=sources, **raw)

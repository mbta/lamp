"""Validate CloudEvents and project them into schema-defined Arrow tables."""

import hashlib
import json
import re
from typing import Any, Literal

import pyarrow as pa

from lamp_py.utils.schema_tools.json_schema import SchemaBundle
from lamp_py.utils.schema_tools.jsonschema_to_arrow import ValueSchema, compile_arrow_schema, parse_utc_timestamp


def _pointer_parts(path: str) -> list[str]:
    if path == "":
        return []
    if not path.startswith("/") or re.search(r"~(?![01])", path):
        raise ValueError(f"Invalid JSON Pointer: {path}")
    return [part.replace("~1", "/").replace("~0", "~") for part in path[1:].split("/")]


def _declared_values(schema: ValueSchema, value: Any) -> Any:
    if isinstance(value, dict):
        return {
            name: _declared_values(schema.fields[name], item) for name, item in value.items() if name in schema.fields
        }
    if isinstance(value, list) and schema.item is not None:
        return [_declared_values(schema.item, item) for item in value]
    return value


class Projection:
    """
    Validate one CloudEvent type against its full schema and derive its Arrow rows.

    Use ``row(event)`` for each event and pass the resulting rows to ``table(rows)``.
    ``schema`` and ``partition_columns`` describe the destination layout; the caller
    handles writing and routing.
    """

    def __init__(
        self,
        event_type: str,
        schema_filename: str,
        bundle: SchemaBundle,
        *,
        event_time: str = "/time",
        partition: Literal["day", "hour"] = "day",
    ) -> None:
        """
        Compile the named schema from a loaded bundle for the selected event type.

        ``event_time`` is a JSON Pointer through object fields to a zoned timestamp.
        Partition by UTC date, or by UTC date and hour when ``partition="hour"``.
        """
        if not schema_filename:
            raise ValueError("A projection needs a schema file")
        if partition not in ("day", "hour"):
            raise ValueError("A projection needs day/hour partitioning")
        self._time_parts = _pointer_parts(event_time)
        self._event_type = event_type
        self._partition = partition
        compiled = compile_arrow_schema(bundle, schema_filename, event_type=event_type)
        self._root = compiled.root
        self._validator = bundle.validator(schema_filename)
        payload = self._root.fields.get("data")
        self._payload_columns: tuple[str, ...] = ()
        fields = list(compiled.schema)
        if payload is not None and pa.types.is_struct(payload.dtype):
            self._payload_columns = tuple(payload.fields)
            fields = [column for column in fields if column.name != "data"] + list(payload.dtype)
        names = [column.name.lower() for column in fields]
        if len(set(names)) != len(names):
            raise ValueError("Payload columns conflict with CloudEvent envelope columns")
        if any(name.startswith("lamp_") for name in names):
            raise ValueError("Schema uses reserved lamp_ metadata fields")
        self.partition_columns = ["lamp_event_date"]
        if partition == "hour":
            self.partition_columns.append("lamp_event_hour")
        self.schema = pa.schema(
            fields
            + [pa.field("lamp_row_id", pa.string(), nullable=False)]
            + [pa.field(name, pa.string(), nullable=False) for name in self.partition_columns]
        )

    def row(self, event: dict[str, Any]) -> dict[str, Any]:
        """Validate the envelope and full event, then convert it without dropping unknown fields."""
        if event.get("type") != self._event_type or event.get("specversion") != "1.0":
            raise ValueError("Unexpected CloudEvent type or specversion")
        if any(not isinstance(event.get(key), str) or not event[key] for key in ("id", "source")):
            raise ValueError("CloudEvents require nonempty string id and source")
        error = next(self._validator.iter_errors(event), None)
        if error is not None:
            raise ValueError(
                f"Invalid {self._event_type} event at /{'/'.join(map(str, error.absolute_path))}: {error.validator}"
            )
        event_time: Any = event
        for part in self._time_parts:
            event_time = event_time.get(part) if isinstance(event_time, dict) else None
        if not isinstance(event_time, str):
            raise ValueError("Event partition time must be a non-null timestamp string")
        instant = parse_utc_timestamp(event_time)
        row: dict[str, Any] = self._root.convert(event)
        if self._payload_columns:
            payload = row.pop("data")
            row.update(dict.fromkeys(self._payload_columns) if payload is None else payload)
        identity = json.dumps([event["source"], event["id"]], separators=(",", ":"))
        row["lamp_row_id"] = hashlib.sha256(identity.encode()).hexdigest()
        row["lamp_event_date"] = instant.date().isoformat()
        if self._partition == "hour":
            row["lamp_event_hour"] = instant.strftime("%H")
        return row

    def table(self, rows: list[dict[str, Any]]) -> pa.Table:
        """Build a typed Arrow table from projected rows, preserving repeat deliveries."""
        return pa.Table.from_pylist(rows, schema=self.schema)

    def has_only_undeclared_fields(self, event: dict[str, Any]) -> bool:
        """Return whether removing undeclared fields makes an event projectable, without modifying it."""
        declared = _declared_values(self._root, event)
        if declared == event:
            return False
        try:
            self.row(declared)
        except (ValueError, OverflowError):
            return False
        return True

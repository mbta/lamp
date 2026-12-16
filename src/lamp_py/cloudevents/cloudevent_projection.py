"""Apply the LAMP CloudEvent table layout to a schema projection."""

import hashlib
import json
import re
from typing import Any, Literal

import pyarrow as pa

from lamp_py.utils.schema_tools.json_schema import SchemaBundle
from lamp_py.utils.schema_tools.jsonschema_to_arrow import (
    CompiledArrowSchema,
    compile_arrow_schema,
    parse_utc_timestamp,
)
from lamp_py.utils.schema_tools.projection import Projection


def _pointer_parts(path: str) -> list[str]:
    if path == "":
        return []
    if not path.startswith("/") or re.search(r"~(?![01])", path):
        raise ValueError(f"Invalid JSON Pointer: {path}")
    return [part.replace("~1", "/").replace("~0", "~") for part in path[1:].split("/")]


class CloudEventProjection(Projection):
    """Project one CloudEvent type with a stable row ID and UTC partition columns."""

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
        Compile the selected event type and promote ``data`` only when it is a struct.

        ``event_time`` is a JSON Pointer through object fields to a zoned timestamp.
        ``partition_columns`` lists the UTC date column and, for hourly partitioning,
        the UTC hour column.
        """
        if partition not in ("day", "hour"):
            raise ValueError("A projection needs day/hour partitioning")
        self._time_parts = _pointer_parts(event_time)
        self._event_type = event_type
        self._partition = partition
        super().__init__(schema_filename, bundle, flatten="data")
        if any(name.lower().startswith("lamp_") for name in self.schema.names):
            raise ValueError("Schema uses reserved lamp_ metadata fields")
        self.partition_columns = ["lamp_event_date"]
        if partition == "hour":
            self.partition_columns.append("lamp_event_hour")
        self.schema = pa.schema(
            list(self.schema)
            + [pa.field("lamp_row_id", pa.string(), nullable=False)]
            + [pa.field(name, pa.string(), nullable=False) for name in self.partition_columns]
        )

    def _compile(self, bundle: SchemaBundle, filename: str) -> CompiledArrowSchema:
        return compile_arrow_schema(bundle, filename, event_type=self._event_type)

    def row(self, record: dict[str, Any]) -> dict[str, Any]:
        """Validate the CloudEvent envelope, then project the event and add LAMP metadata."""
        if record.get("type") != self._event_type or record.get("specversion") != "1.0":
            raise ValueError("Unexpected CloudEvent type or specversion")
        if any(not isinstance(record.get(key), str) or not record[key] for key in ("id", "source")):
            raise ValueError("CloudEvents require nonempty string id and source")
        row = super().row(record)
        event_time: Any = record
        for part in self._time_parts:
            event_time = event_time.get(part) if isinstance(event_time, dict) else None
        if not isinstance(event_time, str):
            raise ValueError("Event partition time must be a non-null timestamp string")
        instant = parse_utc_timestamp(event_time)
        identity = json.dumps([record["source"], record["id"]], separators=(",", ":"))
        row["lamp_row_id"] = hashlib.sha256(identity.encode()).hexdigest()
        row["lamp_event_date"] = instant.date().isoformat()
        if self._partition == "hour":
            row["lamp_event_hour"] = instant.strftime("%H")
        return row

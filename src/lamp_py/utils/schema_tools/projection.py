"""Validate JSON objects and project them into schema-defined Arrow tables."""

from typing import Any

import pyarrow as pa

from lamp_py.utils.schema_tools.json_schema import SchemaBundle
from lamp_py.utils.schema_tools.jsonschema_to_arrow import CompiledArrowSchema, ValueSchema, compile_arrow_schema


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
    Validate JSON records against a pinned schema and derive their Arrow rows.

    Use ``row(record)`` for each record and pass the resulting rows to ``table(rows)``.
    ``schema`` describes the table layout independently of which records are present.
    """

    def __init__(
        self,
        schema_filename: str,
        bundle: SchemaBundle,
        *,
        flatten: str | None = None,
    ) -> None:
        """
        Compile the named schema from a loaded bundle.

        By default, structs stay nested. Set ``flatten`` to a top-level field name
        to promote its children if its Arrow type is a struct. Missing and non-struct
        fields are not promoted; a null struct produces null child columns.
        """
        if not schema_filename:
            raise ValueError("A projection needs a schema file")
        self._schema_filename = schema_filename
        compiled = self._compile(bundle, schema_filename)
        self._root = compiled.root
        self._validator = bundle.validator(schema_filename)
        self._flatten = None
        self._flattened_columns: tuple[str, ...] = ()
        fields = list(compiled.schema)
        if flatten is not None:
            field = self._root.fields.get(flatten)
            if field is not None and pa.types.is_struct(field.dtype):
                self._flatten = flatten
                self._flattened_columns = tuple(field.fields)
                fields = [column for column in fields if column.name != flatten] + list(field.dtype)
                names = [column.name.lower() for column in fields]
                if len(set(names)) != len(names):
                    raise ValueError(f"Flattened columns for {flatten!r} conflict with top-level columns")
        self.schema = pa.schema(fields)

    def _compile(self, bundle: SchemaBundle, filename: str) -> CompiledArrowSchema:
        return compile_arrow_schema(bundle, filename)

    def row(self, record: dict[str, Any]) -> dict[str, Any]:
        """Validate against the full schema, then convert without dropping unknown fields."""
        error = next(self._validator.iter_errors(record), None)
        if error is not None:
            raise ValueError(
                f"Invalid record for {self._schema_filename} at /{'/'.join(map(str, error.absolute_path))}: "
                f"{error.validator}"
            )
        row: dict[str, Any] = self._root.convert(record)
        if self._flatten is not None:
            value = row.pop(self._flatten)
            row.update(dict.fromkeys(self._flattened_columns) if value is None else value)
        return row

    def table(self, rows: list[dict[str, Any]]) -> pa.Table:
        """Build a typed Arrow table from projected rows without deduplicating them."""
        return pa.Table.from_pylist(rows, schema=self.schema)

    def has_only_undeclared_fields(self, record: dict[str, Any]) -> bool:
        """Return whether removing undeclared fields makes a record projectable, without modifying it."""
        declared = _declared_values(self._root, record)
        if declared == record:
            return False
        try:
            self.row(declared)
        except (ValueError, OverflowError):
            return False
        return True

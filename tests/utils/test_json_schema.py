"""Tests for pinned JSON Schema lookup and validation."""

import json
from pathlib import Path

import pytest
from jsonschema.exceptions import SchemaError
from referencing.exceptions import Unresolvable

from lamp_py.utils.json_schema import SchemaBundle


def test_full_validator_resolves_local_schemas(tmp_path: Path) -> None:
    """Keep all mutually exclusive schema alternatives and enforce formats in referenced schemas."""
    base_uri = "https://example.com/schemas/"
    date_schema = {"$id": base_uri + "date.json", "type": "string", "format": "date"}
    (tmp_path / "date.json").write_text(json.dumps(date_schema))
    (tmp_path / "count.json").write_text(json.dumps({"$id": base_uri + "count.json", "type": "integer"}))
    top_level_schema = tmp_path / "top_level_schema.json"
    top_level_schema.write_text(
        json.dumps({"$id": base_uri + top_level_schema.name, "oneOf": [{"$ref": "date.json#"}, {"$ref": "count.json"}]})
    )

    bundle = SchemaBundle(tmp_path)
    validator = bundle.validator(top_level_schema.name)
    assert validator.is_valid("2026-11-20")
    assert validator.is_valid(123)
    assert not validator.is_valid("2026-02-30")
    assert not validator.is_valid(False)
    document, resolver = bundle.schema_context(top_level_schema.name)
    assert document == validator.schema
    assert resolver.lookup("date.json#").contents == date_schema


def test_empty_name_pointer_is_not_a_root_reference(tmp_path: Path) -> None:
    """Resolve '#/' to the empty-name member, including for MBTA schema identifiers."""
    event = {"$id": "https://github.com/mbta/schemas/event.json", "$ref": "value.json#/"}
    (tmp_path / "event.json").write_text(json.dumps(event))
    (tmp_path / "value.json").write_text(
        json.dumps({"$id": "https://github.com/mbta/schemas/value.json", "type": "integer", "": {"type": "string"}})
    )
    bundle = SchemaBundle(tmp_path)

    document, resolver = bundle.schema_context("event.json")
    assert document == event
    assert resolver.lookup("value.json#/").contents == {"type": "string"}
    validator = bundle.validator("event.json")
    assert validator.is_valid("value")
    assert not validator.is_valid(123)


@pytest.mark.parametrize(
    ("identifier", "reference"),
    [(None, "../shared.json"), ("virtual/event.json", "../../shared.json")],
    ids=["no-id", "relative-id"],
)
def test_relative_reference_from_nested_root(tmp_path: Path, identifier: str | None, reference: str) -> None:
    """Use the root file URI for relative references when the root lacks an absolute identifier."""
    nested = tmp_path / "nested"
    nested.mkdir()
    (tmp_path / "shared.json").write_text(json.dumps({"$defs": {"value": {"type": "string", "minLength": 2}}}))
    root = {"$ref": f"{reference}#/$defs/value"}
    if identifier is not None:
        root["$id"] = identifier
    (nested / "event.json").write_text(json.dumps(root))
    bundle = SchemaBundle(tmp_path)

    document, resolver = bundle.schema_context("nested/event.json")
    assert isinstance(document, dict)
    assert resolver.lookup(document["$ref"]).contents == {"type": "string", "minLength": 2}
    validator = bundle.validator("nested/event.json")
    assert validator.is_valid("ab")
    assert not validator.is_valid("a")


def test_rejects_unpinned_references(tmp_path: Path) -> None:
    """A referenced file outside the bundle is not loaded even if it exists."""
    bundle_dir = tmp_path / "bundle"
    bundle_dir.mkdir()
    outside = tmp_path / "outside.json"
    outside.write_text("{}")
    (bundle_dir / "event.json").write_text(json.dumps({"$ref": outside.as_uri()}))
    bundle = SchemaBundle(bundle_dir)

    with pytest.raises(Unresolvable):
        bundle.validator("event.json").validate("value")
    with pytest.raises(ValueError, match="inside schema_dir"):
        bundle.validator("../outside.json")
    (bundle_dir / "linked.json").symlink_to(outside)
    with pytest.raises(ValueError, match="inside schema_dir"):
        SchemaBundle(bundle_dir)


def test_checks_every_schema_at_load_time(tmp_path: Path) -> None:
    """Reject malformed schemas even if no caller selects the document."""
    (tmp_path / "invalid.json").write_text(json.dumps({"type": "unknown"}))
    with pytest.raises(SchemaError):
        SchemaBundle(tmp_path)


def test_boolean_document_is_a_full_schema(tmp_path: Path) -> None:
    """Valid boolean schemas need neither an object wrapper nor an event type."""
    (tmp_path / "never.json").write_text("false")
    bundle = SchemaBundle(tmp_path)
    assert not bundle.validator("never.json").is_valid(None)

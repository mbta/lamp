"""Load pinned JSON Schema documents and validate without fetching remote references."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urljoin, urlsplit

from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012, Schema, SchemaRegistry

if TYPE_CHECKING:
    from referencing._core import Resolver


class SchemaBundle:
    """Load Draft 2020-12 schemas from one local directory."""

    def __init__(self, directory: Path) -> None:
        """Check and register the directory's JSON documents before serving requests."""
        self._directory = directory.resolve()
        self._documents: dict[Path, Resource[Schema]] = {}
        registry: SchemaRegistry = Registry()
        for path in sorted(self._directory.rglob("*.json")):
            resolved_path = self._local_path(path)
            document = json.loads(path.read_bytes())
            Draft202012Validator.check_schema(document)
            if isinstance(document, dict) and document.get("$id", "").startswith("https://github.com/mbta/schemas/"):
                _normalize_mbta_root_refs(document)
            resource = Resource.from_contents(document, default_specification=DRAFT202012)
            registry = registry.with_resource(path.as_uri(), resource)
            if (identifier := resource.id()) and urlsplit(identifier).scheme:
                registry = registry.with_resource(identifier, resource)
            self._documents[resolved_path] = resource
        self._registry = registry

    def _local_path(self, path: Path) -> Path:
        path = path.resolve()
        if not path.is_relative_to(self._directory):
            raise ValueError("Schema files must be inside schema_dir")
        return path

    def _root(self, filename: str) -> tuple[Path, Resource[Schema]]:
        path = self._local_path(self._directory / filename)
        return path, self._documents[path]

    def schema_context(self, filename: str) -> tuple[Schema, Resolver[Schema]]:
        """Return the requested document and its local reference resolver."""
        path, resource = self._root(filename)
        base_uri = urljoin(path.as_uri(), resource.id() or "")
        return resource.contents, self._registry.resolver(base_uri)

    def validator(self, filename: str) -> Draft202012Validator:
        """Build a format-checking validator for the entire requested schema."""
        path, resource = self._root(filename)
        identifier = resource.id() or ""
        if urlsplit(identifier).scheme:
            return Draft202012Validator(resource.contents, registry=self._registry, format_checker=FormatChecker())
        # jsonschema otherwise bases relative references on $id alone, not the document URI.
        return Draft202012Validator(
            resource.contents,
            registry=self._registry,
            format_checker=FormatChecker(),
            _resolver=self._registry.resolver(urljoin(path.as_uri(), identifier)),
        )


def _normalize_mbta_root_refs(schema: object) -> None:
    """Accept MBTA's legacy '#/' root references without modifying the upstream files."""
    if not isinstance(schema, dict):
        return
    reference = schema.get("$ref")
    if isinstance(reference, str) and reference.endswith("#/"):
        logging.warning("Normalizing MBTA schema root reference %s to %s", reference, reference[:-1])
        schema["$ref"] = reference[:-1]
    for keyword in ("properties", "$defs", "definitions", "patternProperties", "dependentSchemas"):
        for child in schema.get(keyword, {}).values():
            _normalize_mbta_root_refs(child)
    for keyword in ("allOf", "anyOf", "oneOf", "prefixItems"):
        for child in schema.get(keyword, []):
            _normalize_mbta_root_refs(child)
    for keyword in (
        "items",
        "additionalProperties",
        "propertyNames",
        "unevaluatedItems",
        "unevaluatedProperties",
        "not",
        "if",
        "then",
        "else",
        "contains",
    ):
        _normalize_mbta_root_refs(schema.get(keyword))
